package batchinst

import (
	"bytes"
	"encoding/json"
	"sort"
	"strconv"
	"strings"

	"github.com/PHPCraftdream/rush/internal/session/jobbatch/logic"
)

// batch_external_logic.go is the CLI-LOGIC lane gate over the shared
// external parser. The whole-batch and Add-fragment CLI intakes call
// ParseBatchExternalSpecJSONWithLogic, which enables the P1 structural
// members `id`, `needs`, `if`, `continue_on_error` and `timeout` on task leaves; every other entry point
// (the served REST intake, legacy callers) keeps the plain parser, whose
// walker rejects those members with a typed not_yet_available diagnostic.
// Sharing the translator therefore never implicitly enables the new fields
// on a not-yet-ready ingress (lane 12 gates served admission itself).
//
// `env` follows the logic gate on every entry, the typed one included: on the
// batch root or a task leaf, never a nested batch. logic validates its members.
//
// `matrix` and `matrix_bind` follow the logic gate on the external schema (CLI
// and served REST), never the typed entry. Only the CLI entries accept
// `exports_answer`, `outputs` on a task leaf and `inputs` on the root; the
// served and typed entries reject them as not yet available.
//
// Later-lane spellings (answers, answer_id) are rejected on BOTH entries with the
// same typed diagnostic, so a future lane cannot silently start accepting its
// wire shape through this parser. Duplicate P1 logic members are rejected by a
// bounded byte-level key scan; opaque legacy structural keys keep legacy
// duplicate semantics. Wrong-case aliases of known members are rejected.
// `input` payloads stay opaque: only the check that a declared `timeout` has
// no rival in the tool input reads one.

// laterExternalLogicFields maps the later-lane wire spellings to the typed
// feature label carried by their not_yet_available diagnostic. The labels
// mirror logic.Bind exactly (matrix_bind labels itself; exports shares the
// outputs feature).
var laterExternalLogicFields = map[string]string{
	"matrix":         "matrix",
	"matrix_bind":    "matrix_bind",
	"outputs":        "outputs",
	"inputs":         "inputs",
	"answers":        "answers",
	"exports_answer": "exports_answer",
	"answer_id":      "answer_id",
}

// logicExternalFields are the leaf-only logic members.
var logicExternalFields = map[string]bool{"id": true, "needs": true, "if": true, "continue_on_error": true, "timeout": true}

// logicFeature labels one leaf member's diagnostics.
func logicFeature(key string) string {
	if key == "timeout" || key == "env" {
		return key
	}
	return "logic"
}

// canonicalExternalKeys is every schema member name this walker knows:
// structural fields, P1 logic members and later-lane spellings. A raw key
// that differs from one of these only in case is a wrong-case alias the
// case-insensitive struct decoder would otherwise silently accept (e.g.
// "ID" decoding into the id field).
var canonicalExternalKeys = func() map[string]bool {
	m := map[string]bool{
		"mode": true, "notify": true, "on_fail": true, "max_parallel": true,
		"max_agent_depth": true, "items": true, "tool": true, "input": true,
		"resumable": true, "env": true,
	}
	for k := range logicExternalFields {
		m[k] = true
	}
	for k := range laterExternalLogicFields {
		m[k] = true
	}
	return m
}()

// legacyCaseInsensitiveKeys are presentation members the walker never acts
// on and the struct decoder has always matched case-insensitively; their
// spellings stay as lenient as before the logic gate, so a legacy batch
// without logic keeps today's behavior. Every member the walker reads
// (items, tool, input, the leaf logic members and later-lane names) stays
// exact-case, because an alias would bypass the walk.
var legacyCaseInsensitiveKeys = map[string]bool{
	"mode": true, "notify": true, "on_fail": true, "max_parallel": true, "max_agent_depth": true,
}

// ValidateTypedLogicRaw validates P1 field spellings, shape, and parser inputs
// in one complete typed task object before a typed transport decodes structs.
func ValidateTypedLogicRaw(raw []byte) error {
	_, err := walkTypedTaskLogicNode(raw)
	return err
}

func walkTypedTaskLogicNode(raw []byte) (bool, error) {
	return walkExternalLogicNodeMode(raw, "", true, true, false)
}

// rejectUnavailableExternalFields returns a typed *logic.Diagnostic for the
// first later-lane field, or for P1 fields while logic is disabled. Offsets are
// byte offsets of the key; input values are not inspected.
func rejectUnavailableExternalFields(raw []byte, allowLogic, local bool) error {
	_, err := walkExternalLogicNodeMode(raw, "", allowLogic, false, local)
	return err
}

// walkExternalLogicNode inspects one external schema object. It decodes only
// map[string]json.RawMessage / []json.RawMessage, so it never allocates for
// opaque values beyond their raw slices.
func walkExternalLogicNode(raw []byte, path string, allowLogic bool) (bool, error) {
	return walkExternalLogicNodeMode(raw, path, allowLogic, false, false)
}

func walkExternalLogicNodeMode(raw []byte, path string, allowLogic, typedTask, local bool) (bool, error) {
	var node map[string]json.RawMessage
	if err := json.Unmarshal(raw, &node); err != nil {
		return false, nil // not a schema object; the strict decoder reports it
	}
	// Raw scanner offsets per decoded key name. Typed field diagnostics must
	// use these, not a literal needle search: an escaped key spelling
	// (`"i\u0064"`) never matches a literal needle and would report offset 0.
	offsets := make(map[string]int, len(node))
	for _, k := range schemaKeys(raw) {
		offsets[k.name] = k.off
	}
	keyOff := func(key string) int {
		if off, ok := offsets[key]; ok {
			return off
		}
		return keyOffset(raw, key)
	}
	leaf := false
	if _, ok := node["tool"]; ok {
		leaf = true
	}
	if typedTask {
		// jobbatch.TaskSpec.Payload is omitempty: a typed task with `kind`
		// but no payload is still a leaf. Presence of `kind` alone is a
		// leaf in typed mode; P1 id/needs/if stay valid there with payload
		// optional.
		if _, ok := node["kind"]; ok {
			leaf = true
		}
	}
	// The typed task's original timeout is a number of nanoseconds; it stays
	// as it was and is not a leaf declaration.
	typedNanos := typedTask && isJSONNumber(node["timeout"])
	// Duplicate structural members and wrong-case aliases are invisible to
	// the map decode (the map keeps the last duplicate; the struct decoder
	// matches keys case-insensitively), so they are caught by a bounded
	// byte-level key scan of this object's raw bytes before struct decode.
	if err := checkExternalKeySpellings(raw, path); err != nil {
		return false, err
	}
	for _, key := range sortedExternalKeys(node) {
		value := node[key]
		fieldPath := key
		if path != "" {
			fieldPath = path + "." + key
		}
		if key == "input" {
			continue // opaque tool payload: never interpreted
		}
		if key == "items" {
			var children []json.RawMessage
			if err := json.Unmarshal(value, &children); err != nil {
				return false, nil // shape error belongs to the strict decoder
			}
			for i, child := range children {
				childPath := "items[" + strconv.Itoa(i) + "]"
				if path != "" {
					childPath = path + "." + childPath
				}
				if _, err := walkExternalLogicNodeMode(child, childPath, allowLogic, false, local); err != nil {
					return false, err
				}
			}
			continue
		}
		if key == "resumable" {
			// Root-only dormant declaration: accepted only at the top-level
			// batch root (never on a task leaf, nested batch or Add fragment).
			if path != "" || leaf {
				return true, &logic.Diagnostic{Code: "invalid_placement", Path: fieldPath, Feature: "mode", Offset: keyOff(key)}
			}
			switch string(bytes.TrimSpace(value)) {
			case "null":
				return true, &logic.Diagnostic{Code: "invalid_null", Path: fieldPath, Feature: "mode", Offset: keyOff(key)}
			case "true", "false":
			default:
				return true, &logic.Diagnostic{Code: "invalid_type", Path: fieldPath, Feature: "mode", Offset: keyOff(key)}
			}
			continue
		}
		if (key == "matrix" || key == "matrix_bind") && allowLogic && !typedTask {
			code := ""
			switch trimmed := bytes.TrimSpace(value); {
			case string(trimmed) == "null":
				code = "invalid_null"
			case !leaf:
				code = "invalid_placement"
			case trimmed[0] != '{':
				code = "invalid_type"
			}
			if code != "" {
				return true, &logic.Diagnostic{Code: code, Path: fieldPath, Feature: key, Offset: keyOff(key)}
			}
			continue // logic.Expand validates the members.
		}
		if key == "env" && allowLogic {
			code := ""
			switch trimmed := bytes.TrimSpace(value); {
			case string(trimmed) == "null":
				code = "invalid_null"
			case !leaf && path != "":
				code = "invalid_placement"
			case trimmed[0] != '{':
				code = "invalid_type"
			}
			if code != "" {
				return true, &logic.Diagnostic{Code: code, Path: fieldPath, Feature: key, Offset: keyOff(key)}
			}
			continue // logic.ParseEnv validates the members.
		}
		if key == "env" {
			return true, &logic.Diagnostic{Code: "not_yet_available", Path: fieldPath, Feature: key, Offset: keyOff(key)}
		}
		if (key == "inputs" || key == "outputs") && local {
			code := ""
			switch trimmed := bytes.TrimSpace(value); {
			case string(trimmed) == "null":
				code = "invalid_null"
			case key == "outputs" && !leaf, key == "inputs" && (leaf || path != ""):
				code = "invalid_placement"
			case trimmed[0] != '{':
				code = "invalid_type"
			}
			if code != "" {
				return true, &logic.Diagnostic{Code: code, Path: fieldPath, Feature: key, Offset: keyOff(key)}
			}
			continue // logic.ParseInputs/ParseOutputs validate the members.
		}
		if key == "exports_answer" && local && leaf {
			code := ""
			switch string(bytes.TrimSpace(value)) {
			case "true", "false":
			case "null":
				code = "invalid_null"
			default:
				code = "invalid_type"
			}
			if code != "" {
				return true, &logic.Diagnostic{Code: code, Path: fieldPath, Feature: key, Offset: keyOff(key)}
			}
			continue
		}
		if feature, later := laterExternalLogicFields[key]; later {
			return true, &logic.Diagnostic{Code: "not_yet_available", Path: fieldPath, Feature: feature, Offset: keyOff(key)}
		}
		if logicExternalFields[key] {
			if key == "timeout" && typedNanos {
				continue
			}
			refuse := func(code, at string) error {
				return &logic.Diagnostic{Code: code, Path: at, Feature: logicFeature(key), Offset: keyOff(key)}
			}
			if string(bytes.TrimSpace(value)) == "null" {
				return true, refuse("invalid_null", fieldPath)
			}
			if !allowLogic {
				return true, refuse("not_yet_available", fieldPath)
			}
			if !leaf {
				return true, refuse("invalid_placement", fieldPath)
			}
			// Explicitly present members must be nonempty: a present `needs`
			// is a nonempty array (an empty one would normalize away into
			// true absence), an explicit empty `id` or `if` string is not an
			// identity or a predicate. Rejected here at the raw boundary,
			// before struct decode, so absence and emptiness stay distinct.
			if code := emptyLogicValueCode(key, value); code != "" {
				return true, refuse(code, fieldPath)
			}
			// Explicit wrong JSON types (`id:1`, `needs:"x"`, `needs:[1]`,
			// `if:false`, `if:{}`) are rejected here at the raw boundary too,
			// so they surface as typed diagnostics instead of ordinary decoder
			// type errors. null stays invalid_null; empties keep their codes.
			if ok, member := logicMemberTypeOK(key, value); !ok {
				memberPath := fieldPath
				if member >= 0 {
					memberPath += "[" + strconv.Itoa(member) + "]"
				}
				return true, refuse("invalid_type", memberPath)
			}
			if key == "timeout" {
				if code := leafTimeoutCode(raw, node, value, typedTask); code != "" {
					return true, refuse(code, fieldPath)
				}
			}
		}
	}
	return leaf, nil
}

func isJSONNumber(value []byte) bool {
	v := bytes.TrimSpace(value)
	return len(v) > 0 && (v[0] == '-' || v[0] >= '0' && v[0] <= '9')
}

// leafTimeoutCode rejects a declared timeout string that is not a positive
// duration, or one beside a timeout intent of the tool input.
func leafTimeoutCode(raw []byte, node map[string]json.RawMessage, value []byte, typedTask bool) string {
	var text string
	if err := json.Unmarshal(value, &text); err != nil {
		return "invalid_type"
	}
	if _, code := parseLeafTimeout(text); code != "" {
		return code
	}
	if typedTask {
		raw = node["payload"]
	}
	// Decoded as the translator reads the leaf.
	var call struct {
		Tool  string          `json:"tool"`
		Input json.RawMessage `json:"input"`
	}
	if err := json.Unmarshal(raw, &call); err != nil {
		return ""
	}
	if intent, err := ParseTimeoutParam(call.Tool, string(call.Input)); intent != nil || err != nil {
		return "conflicting_timeout"
	}
	return ""
}

// emptyLogicValueCode maps an explicitly present but empty P1 member to
// its typed rejection code; "" means the value is acceptable at this
// boundary (type errors belong to the strict struct decoder). An empty
// needs array is detected by its decoded shape — the value is decoded as
// a JSON array and its length checked — never by textual equality, so
// spaced spellings like `[ ]` are caught too. A value that does not decode
// as an array is left to the type check below.
func emptyLogicValueCode(key string, value []byte) string {
	trimmed := string(bytes.TrimSpace(value))
	switch key {
	case "id":
		if trimmed == `""` {
			return "empty_id"
		}
	case "needs":
		var members []json.RawMessage
		if err := json.Unmarshal([]byte(trimmed), &members); err == nil && len(members) == 0 {
			return "empty_needs"
		}
	case "if":
		if trimmed == `""` {
			return "empty_if"
		}
	case "timeout":
		if trimmed == `""` {
			return "empty_timeout"
		}
	}
	return ""
}

// logicMemberTypeOK reports whether an explicitly present, nonempty P1
// member has the right raw JSON type: id and if must be strings, needs must
// be an array of strings, continue_on_error a boolean and timeout a string.
// For needs it returns the index of the first
// non-string member (so the diagnostic can name needs[i]); -1 means the
// offending value is the member itself. Decoding is bounded to the value's
// own raw bytes; `input` payloads are never inspected.
func logicMemberTypeOK(key string, value []byte) (ok bool, badMember int) {
	var probe any
	if err := json.Unmarshal(bytes.TrimSpace(value), &probe); err != nil {
		return true, -1 // shape errors belong to the strict decoder
	}
	switch key {
	case "id", "if", "timeout":
		_, ok = probe.(string)
		return ok, -1
	case "continue_on_error":
		_, ok = probe.(bool)
		return ok, -1
	case "needs":
		members, isArray := probe.([]any)
		if !isArray {
			return false, -1
		}
		for i, member := range members {
			if _, isString := member.(string); !isString {
				return false, i
			}
		}
		return true, -1
	}
	return false, -1
}

// checkExternalKeySpellings scans one schema object's raw top-level keys
// and rejects (a) a P1 logic member (`id`, `needs`, `if`) appearing more
// than once — the plan's duplicate *structural logic key* rule — plus a
// duplicated `items` array, and (b) a raw key that case-insensitively
// matches a known member but is not spelled exactly like it. Duplicate
// occurrences of opaque legacy structural keys (`mode`, `tool`, `input`,
// ...) are left to legacy semantics (JSON map decode keeps the last one)
// and are not policed here.
// Both rejections return as typed *logic.Diagnostic with the byte offset
// of the offending key. Values — including opaque `input` payloads — are
// skipped without ever being interpreted.
func checkExternalKeySpellings(raw []byte, path string) error {
	seenLogic := make(map[string]bool)
	seenItems := false
	seenResumable := false
	for _, k := range schemaKeys(raw) {
		fieldPath := k.name
		if path != "" {
			fieldPath = path + "." + k.name
		}
		if logicExternalFields[k.name] || k.name == "exports_answer" || k.name == "matrix" || k.name == "matrix_bind" ||
			k.name == "inputs" || k.name == "outputs" || k.name == "env" {
			if seenLogic[k.name] {
				return &logic.Diagnostic{Code: "duplicate_field", Path: fieldPath, Feature: logicFeature(k.name), Offset: k.off}
			}
			seenLogic[k.name] = true
			continue
		}
		if k.name == "items" {
			// A duplicate `items` array is rejected on every entry (plain
			// and logic-enabled alike): the map decode keeps only the last
			// array and the struct decoder reuses slice elements across
			// duplicate arrays, so an earlier array could hide members the
			// walker never visits (logic keys under the plain served gate,
			// later-lane spellings under both). Legacy opaque keys
			// (`mode`, `tool`, `input`, ...) keep last-wins semantics.
			if seenItems {
				return &logic.Diagnostic{Code: "duplicate_field", Path: fieldPath, Feature: "logic", Offset: k.off}
			}
			seenItems = true
			continue
		}
		if k.name == "resumable" {
			// The struct decoder keeps only the last duplicate, so an earlier
			// spelling could hide from the walk; reject duplicates explicitly.
			if seenResumable {
				return &logic.Diagnostic{Code: "duplicate_field", Path: fieldPath, Feature: "mode", Offset: k.off}
			}
			seenResumable = true
			continue
		}
		for canonical := range canonicalExternalKeys {
			if legacyCaseInsensitiveKeys[canonical] {
				continue
			}
			// An exact canonical spelling is fine; only a case-insensitive
			// match with a different spelling is a wrong-case alias the
			// struct decoder would silently accept.
			if k.name != canonical && strings.EqualFold(k.name, canonical) {
				return &logic.Diagnostic{Code: "wrong_case_field", Path: fieldPath, Feature: logicFeature(canonical), Offset: k.off}
			}
		}
	}
	return nil
}

// schemaKey is one raw top-level key of an object: its exact spelling and
// the byte offset of its opening quote relative to the object bytes.
type schemaKey struct {
	name string
	off  int
}

// schemaKeys performs the bounded byte-level key scan. It walks only the
// top level of the object: every value (string, literal, object, array —
// including opaque `input` payloads) is skipped structurally, never
// decoded or inspected. Key tokens are unescaped with a bounded JSON
// string decode so escaped spellings (`"i\u0064"`) compare equal to their
// decoded form (`"id"`). Any structural anomaly yields the keys found so
// far; the strict decoder owns shape errors.
func schemaKeys(raw []byte) []schemaKey {
	i := 0
	skipWS := func() {
		for i < len(raw) {
			switch raw[i] {
			case ' ', '\t', '\n', '\r':
				i++
			default:
				return
			}
		}
	}
	skipString := func() bool {
		if i >= len(raw) || raw[i] != '"' {
			return false
		}
		i++
		for i < len(raw) {
			if raw[i] == '\\' {
				i += 2
				continue
			}
			if raw[i] == '"' {
				i++
				return true
			}
			i++
		}
		return false
	}
	skipValue := func() bool {
		skipWS()
		if i >= len(raw) {
			return false
		}
		switch raw[i] {
		case '"':
			return skipString()
		case '{', '[':
			depth := 0
			for i < len(raw) {
				switch raw[i] {
				case '"':
					if !skipString() {
						return false
					}
					continue
				case '{', '[':
					depth++
				case '}', ']':
					depth--
					if depth == 0 {
						i++
						return true
					}
				}
				i++
			}
			return false
		default:
			for i < len(raw) && raw[i] != ',' && raw[i] != '}' && raw[i] != ']' {
				i++
			}
			return true
		}
	}
	skipWS()
	if i >= len(raw) || raw[i] != '{' {
		return nil
	}
	i++
	var keys []schemaKey
	for {
		skipWS()
		if i < len(raw) && raw[i] == '}' {
			break
		}
		start := i
		if !skipString() {
			return keys
		}
		name := unescapeJSONKey(raw[start:i])
		keys = append(keys, schemaKey{name, start})
		skipWS()
		if i >= len(raw) || raw[i] != ':' {
			return keys
		}
		i++
		if !skipValue() {
			return keys
		}
		skipWS()
		if i < len(raw) && raw[i] == ',' {
			i++
			continue
		}
		break
	}
	return keys
}

// unescapeJSONKey decodes one quoted raw JSON key token (quotes included) so escaped spellings
// (`"i\u0064"`) compare equal to their decoded form (`"id"`) in the
// duplicate/wrong-case scan. An invalid token keeps its raw bytes without the quotes; shape
// errors belong to the strict decoder.
func unescapeJSONKey(token []byte) string {
	var s string
	if err := json.Unmarshal(token, &s); err != nil {
		return string(token[1 : len(token)-1])
	}
	return s
}

// keyOffset finds the byte offset of `"key"` inside the enclosing object's
// raw bytes; 0 means not found (the strict decoder will report the shape).
func keyOffset(raw []byte, key string) int {
	needle := `"` + key + `"`
	if off := bytes.Index(raw, []byte(needle)); off >= 0 {
		return off
	}
	return 0
}

func sortedExternalKeys(node map[string]json.RawMessage) []string {
	keys := make([]string, 0, len(node))
	for k := range node {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// The typed WebSocket control-item gate (the batch_add items lane) lives in
// this file too, below the external gate. It shares the bounded raw-key
// scanner and the typed Diagnostic shape with the external logic gate but
// walks the wrapper structure: each control item is exactly one of `task` or
// `batch`, a batch container carries only its structural members, and P1
// logic members are valid only on task leaves (invalid_placement anywhere
// else). Every recursion level rejects unknown members, wrong-case aliases
// and duplicate structural keys before any struct decode, so a member the
// decoder would silently drop (an unknown sibling of `batch`, a duplicated
// `task`, a nested `batch` losing its logic to a plain BatchSpec decode) can
// no longer vanish between validation and decode.
//
// Explicit node modes keep the two lanes apart:
//   - typedControlWrapper: one control item; allows exactly `task` or
//     `batch` (exactly one of them), recurses into the matching child.
//   - typedControlBatch: a batch container; allows only the BatchSpec
//     structural members and recurses into `items` wrappers.
// Task leaves keep their dedicated typed validation (ValidateTypedLogicRaw /
// ParseTypedLogicTask), which already polices P1 spellings and reads
// `timeout` as a duration string or the original nanosecond number.

type typedControlMode int

const (
	typedControlWrapper typedControlMode = iota
	typedControlBatch
)

var typedWrapperKeys = map[string]bool{"task": true, "batch": true}

var typedBatchContainerKeys = map[string]bool{
	"mode": true, "on_fail": true, "notify": true, "max_parallel": true, "items": true,
}

// ValidateTypedControlItem validates one raw control-item wrapper before the
// served decoder compiles it: exactly one of `task` or `batch`, no unknown,
// wrong-case or duplicate members at the wrapper or on nested batch
// containers, and P1 logic keys only where a task leaf can carry them.
func ValidateTypedControlItem(raw []byte) error {
	_, err := walkTypedControlNode(raw, "", typedControlWrapper)
	return err
}

func walkTypedControlNode(raw []byte, path string, mode typedControlMode) (bool, error) {
	var node map[string]json.RawMessage
	if err := json.Unmarshal(raw, &node); err != nil {
		return false, nil // not a schema object; the struct decoder reports it
	}
	// Raw scanner offsets per decoded key name, mirroring the external gate:
	// escaped key spellings must still yield their true byte offset.
	offsets := make(map[string]int, len(node))
	for _, k := range schemaKeys(raw) {
		offsets[k.name] = k.off
	}
	keyOff := func(key string) int {
		if off, ok := offsets[key]; ok {
			return off
		}
		return keyOffset(raw, key)
	}
	if err := checkTypedControlSpellings(raw, path, mode); err != nil {
		return false, err
	}
	allowed := typedWrapperKeys
	if mode == typedControlBatch {
		allowed = typedBatchContainerKeys
	}
	taskSeen, batchSeen := false, false
	for _, key := range sortedExternalKeys(node) {
		fieldPath := joinTypedControlPath(path, key)
		if logicExternalFields[key] || key == "env" {
			// P1 members and env live only on task leaves: on a wrapper they sit
			// beside the leaf (the leaf's own validation never sees them)
			// and on a batch container they have no meaning at all.
			return true, &logic.Diagnostic{Code: "invalid_placement", Path: fieldPath, Feature: logicFeature(key), Offset: keyOff(key)}
		}
		if feature, later := laterExternalLogicFields[key]; later {
			if mode == typedControlBatch {
				return true, &logic.Diagnostic{Code: "not_yet_available", Path: fieldPath, Feature: feature, Offset: keyOff(key)}
			}
			return true, &logic.Diagnostic{Code: "unknown_field", Path: fieldPath, Feature: feature, Offset: keyOff(key)}
		}
		if !allowed[key] {
			return true, &logic.Diagnostic{Code: "unknown_field", Path: fieldPath, Feature: "logic", Offset: keyOff(key)}
		}
		switch key {
		case "task":
			taskSeen = true
			if mode == typedControlWrapper {
				if _, err := walkTypedTaskLogicNode(node[key]); err != nil {
					return true, err
				}
			}
		case "batch":
			batchSeen = true
			if mode == typedControlWrapper {
				if _, err := walkTypedControlNode(node[key], joinTypedControlPath(path, key), typedControlBatch); err != nil {
					return true, err
				}
			}
		case "items":
			var children []json.RawMessage
			if err := json.Unmarshal(node[key], &children); err != nil {
				return false, nil // shape error belongs to the struct decoder
			}
			for i, child := range children {
				childPath := joinTypedControlPath(joinTypedControlPath(path, key), "items["+strconv.Itoa(i)+"]")
				if _, err := walkTypedControlNode(child, childPath, typedControlWrapper); err != nil {
					return false, err
				}
			}
		}
	}
	if mode == typedControlWrapper && (taskSeen == batchSeen) {
		// Exactly one of task or batch. Neither (or both — each spelled once,
		// so the duplicate scan above cannot catch the mixed singleton) is a
		// structural rejection before decode.
		if taskSeen && batchSeen {
			return false, &logic.Diagnostic{Code: "duplicate_field", Path: joinTypedControlPath(path, "batch"), Feature: "logic", Offset: keyOff("batch")}
		}
		return false, &logic.Diagnostic{Code: "missing_field", Path: path, Feature: "logic", Offset: 0}
	}
	return mode == typedControlBatch, nil
}

// checkTypedControlSpellings scans one typed node's raw top-level keys and
// rejects (a) any duplicated member the node schema knows — on this strict
// served lane every structural key is policed, not only the P1 members —
// and (b) a raw key that case-insensitively matches a known member (schema,
// P1 or later-lane) without its exact spelling. Values are skipped without
// being interpreted; offsets are byte offsets of the offending key.
func checkTypedControlSpellings(raw []byte, path string, mode typedControlMode) error {
	allowed := typedWrapperKeys
	if mode == typedControlBatch {
		allowed = typedBatchContainerKeys
	}
	seen := make(map[string]bool, len(allowed))
	for _, k := range schemaKeys(raw) {
		fieldPath := joinTypedControlPath(path, k.name)
		if allowed[k.name] {
			if seen[k.name] {
				return &logic.Diagnostic{Code: "duplicate_field", Path: fieldPath, Feature: "logic", Offset: k.off}
			}
			seen[k.name] = true
			continue
		}
		for canonical := range canonicalExternalKeys {
			if k.name != canonical && strings.EqualFold(k.name, canonical) {
				return &logic.Diagnostic{Code: "wrong_case_field", Path: fieldPath, Feature: "logic", Offset: k.off}
			}
		}
		for canonical := range allowed {
			if k.name != canonical && strings.EqualFold(k.name, canonical) {
				return &logic.Diagnostic{Code: "wrong_case_field", Path: fieldPath, Feature: "logic", Offset: k.off}
			}
		}
	}
	return nil
}

func joinTypedControlPath(path, key string) string {
	if path == "" {
		return key
	}
	return path + "." + key
}
