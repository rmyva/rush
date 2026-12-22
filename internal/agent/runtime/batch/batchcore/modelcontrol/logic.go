package modelcontrol

import (
	"bytes"
	"encoding/json"
	"sort"
	"strconv"
	"strings"

	"github.com/PHPCraftdream/rush/internal/session/jobbatch/logic"
)

// logic.go is the MODEL-LOGIC lane gate over the raw batch_run/batch_add
// tool-call arguments. The typed Params decode is lenient: unknown members
// are dropped, duplicate keys keep the last value and the struct decoder
// matches keys case-insensitively — so a later-lane spelling, a wrong-case
// alias of a member the walker reads, or a duplicated logic key could
// otherwise vanish before BuildSpec ever sees it. This file walks the RAW
// JSON of the tool call and rejects those shapes with the same typed
// *logic.Diagnostic (code, path, byte offset) the external CLI walker
// produces, at the model boundary, before any spec is built or admitted.
//
// `input` payloads stay opaque: the walker never descends into one. Opaque
// legacy structural keys (mode, notify, on_fail, max_parallel,
// max_agent_depth, timeout — including their case-insensitive legacy
// aliases) keep today's lenient decode semantics, so a legacy call without
// logic members behaves byte-identically to before this gate (G1).
//
// Paths are relative to the spec document exactly like the CLI diagnostics:
// batch_run reports items[2].if, batch_add reports its fragment's
// items[0].needs; nested containers extend the path (items[0].batch.items[1].id).

// laterModelLogicFields maps the later-lane wire spellings to the typed
// feature label carried by their not_yet_available diagnostic. The model
// item's legacy `timeout` member is NOT later-lane: it predates the logic
// lanes and keeps its existing semantics (E8). The labels mirror
// logic.Bind exactly (exports shares the outputs
// feature).
var laterModelLogicFields = map[string]string{
	"answers":        "answers",
	"exports_answer": "exports_answer",
	"answer_id":      "answer_id",
}

// matrixModelFields are the leaf-only matrix members; logic.Expand validates
// what they hold.
var matrixModelFields = map[string]bool{"matrix": true, "matrix_bind": true}

// valueModelFields declare frozen values: outputs on a leaf, inputs on the
// batch_run spec root, env on either; the logic parsers validate the members.
var valueModelFields = map[string]bool{"inputs": true, "outputs": true, "env": true}

// logicModelFields are the leaf-only logic members.
var logicModelFields = map[string]bool{"id": true, "needs": true, "if": true, "continue_on_error": true}

// canonicalModelKeys is every schema member name this walker knows:
// structural fields the walker reads, the batch_run envelope member
// `spec` (exact-case: a "Spec" alias decodes into Params.Spec through the
// lenient decoder while the raw gate would look only for "spec"), P1
// logic members and later-lane spellings. A raw key that differs from one
// of these only in case is a wrong-case alias the lenient struct decoder
// would otherwise silently accept (e.g. "NEEDS" decoding into the needs
// field).
var canonicalModelKeys = func() map[string]bool {
	m := map[string]bool{"items": true, "tool": true, "input": true, "batch": true, "spec": true, "resumable": true}
	for k := range logicModelFields {
		m[k] = true
	}
	for k := range laterModelLogicFields {
		m[k] = true
	}
	for k := range matrixModelFields {
		m[k] = true
	}
	for k := range valueModelFields {
		m[k] = true
	}
	return m
}()

// legacyCaseInsensitiveModelKeys are presentation members the walker never
// acts on and the struct decoder has always matched case-insensitively;
// their spellings stay as lenient as before the logic gate. Every member
// the walker reads (items, tool, input, batch, the P1 logic members and
// later-lane names) stays exact-case, because an alias would bypass the
// walk.
var legacyCaseInsensitiveModelKeys = map[string]bool{
	"mode": true, "notify": true, "on_fail": true, "max_parallel": true,
	"max_agent_depth": true, "timeout": true,
}

// CheckModelCallLogic gates one model control tool call's raw arguments.
// tool is "batch_run" (walks the spec object under "spec") or "batch_add"
// (walks each fragment item under "items"). Anything else is a no-op: the
// status/output/stop calls carry no spec. A malformed arguments document is
// left to the Params decoder.
func CheckModelCallLogic(tool, raw string) error {
	var args map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &args); err != nil {
		return nil
	}
	// The args envelope itself can hide a duplicated member: {"spec":{legacy},"spec":{logic}}
	// or {"items":[...],"items":[...]} would let the lenient decode keep only
	// the last value, so the earlier array's members are policed here too.
	if err := checkModelKeySpellings([]byte(raw), ""); err != nil {
		return err
	}
	switch tool {
	case "batch_run":
		spec, ok := args["spec"]
		if !ok {
			return nil
		}
		return walkModelLogicNode(spec, "")
	case "batch_add":
		items, ok := args["items"]
		if !ok {
			return nil
		}
		var children []json.RawMessage
		if err := json.Unmarshal(items, &children); err != nil {
			return nil // shape error belongs to the Params decoder
		}
		for i, child := range children {
			if err := walkModelLogicNode(child, "items["+strconv.Itoa(i)+"]"); err != nil {
				return err
			}
		}
	}
	return nil
}

// walkModelLogicNode inspects one model spec/item object. It decodes only
// map[string]json.RawMessage, so it never allocates for opaque values
// beyond their raw slices. Offsets are byte offsets of the key relative to
// the enclosing object's raw bytes.
func walkModelLogicNode(raw []byte, path string) error {
	var node map[string]json.RawMessage
	if err := json.Unmarshal(raw, &node); err != nil {
		return nil // not a schema object; the Params decoder reports it
	}
	offsets := make(map[string]int, len(node))
	for _, k := range modelSchemaKeys(raw) {
		offsets[k.name] = k.off
	}
	keyOff := func(key string) int {
		if off, ok := offsets[key]; ok {
			return off
		}
		return 0
	}
	leaf := false
	if _, hasTool := node["tool"]; hasTool {
		if _, hasBatch := node["batch"]; hasBatch {
			return &logic.Diagnostic{Code: "invalid_placement", Path: path, Feature: "logic", Offset: keyOff("batch")}
		}
		leaf = true
	}
	// Duplicate structural members and wrong-case aliases are invisible to
	// the map decode, so they are caught by a bounded byte-level key scan
	// of this object's raw bytes before any value is interpreted.
	if err := checkModelKeySpellings(raw, path); err != nil {
		return err
	}
	for _, key := range sortedModelKeys(node) {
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
				return nil // shape error belongs to the Params decoder
			}
			for i, child := range children {
				childPath := "items[" + strconv.Itoa(i) + "]"
				if path != "" {
					childPath = path + "." + childPath
				}
				if err := walkModelLogicNode(child, childPath); err != nil {
					return err
				}
			}
			continue
		}
		if key == "batch" {
			if err := walkModelLogicNode(value, fieldPath); err != nil {
				return err
			}
			continue
		}
		if key == "resumable" {
			// Root-only dormant declaration: accepted only at the batch_run
			// spec root (never on a leaf, nested batch or Add fragment).
			if path != "" || leaf {
				return &logic.Diagnostic{Code: "invalid_placement", Path: fieldPath, Feature: "mode", Offset: keyOff(key)}
			}
			switch string(jsonTrimSpace(value)) {
			case "null":
				return &logic.Diagnostic{Code: "invalid_null", Path: fieldPath, Feature: "mode", Offset: keyOff(key)}
			case "true", "false":
			default:
				return &logic.Diagnostic{Code: "invalid_type", Path: fieldPath, Feature: "mode", Offset: keyOff(key)}
			}
			continue
		}
		if matrixModelFields[key] || valueModelFields[key] {
			code := ""
			switch trimmed := jsonTrimSpace(value); {
			case string(trimmed) == "null":
				code = "invalid_null"
			case key == "inputs" && (leaf || path != ""), key == "env" && !leaf && path != "",
				key != "inputs" && key != "env" && !leaf:
				code = "invalid_placement"
			case trimmed[0] != '{':
				code = "invalid_type"
			}
			if code != "" {
				return &logic.Diagnostic{Code: code, Path: fieldPath, Feature: key, Offset: keyOff(key)}
			}
			continue
		}
		if feature, later := laterModelLogicFields[key]; later {
			return &logic.Diagnostic{Code: "not_yet_available", Path: fieldPath, Feature: feature, Offset: keyOff(key)}
		}
		if logicModelFields[key] {
			if string(jsonTrimSpace(value)) == "null" {
				return &logic.Diagnostic{Code: "invalid_null", Path: fieldPath, Feature: "logic", Offset: keyOff(key)}
			}
			if !leaf {
				return &logic.Diagnostic{Code: "invalid_placement", Path: fieldPath, Feature: "logic", Offset: keyOff(key)}
			}
			// Explicitly present members must be nonempty: a present
			// `needs` is a nonempty array, an explicit empty `id` or `if`
			// string is not an identity or a predicate. Absence and
			// emptiness stay distinct at this raw boundary.
			if code := emptyModelLogicValueCode(key, value); code != "" {
				return &logic.Diagnostic{Code: code, Path: fieldPath, Feature: "logic", Offset: keyOff(key)}
			}
			if ok, member := modelLogicMemberTypeOK(key, value); !ok {
				memberPath := fieldPath
				if member >= 0 {
					memberPath += "[" + strconv.Itoa(member) + "]"
				}
				return &logic.Diagnostic{Code: "invalid_type", Path: memberPath, Feature: "logic", Offset: keyOff(key)}
			}
		}
	}
	return nil
}

// emptyModelLogicValueCode maps an explicitly present but empty P1 member
// to its typed rejection code; "" means the value is acceptable at this
// boundary. An empty needs array is detected by its decoded shape, never by
// textual equality, so spaced spellings like `[ ]` are caught too.
func emptyModelLogicValueCode(key string, value []byte) string {
	trimmed := string(jsonTrimSpace(value))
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
	}
	return ""
}

// modelLogicMemberTypeOK reports whether an explicitly present, nonempty P1
// member has the right raw JSON type: id and if must be strings, needs must
// be an array of strings, continue_on_error a boolean. For needs it returns the index of the first
// non-string member; -1 means the offending value is the member itself.
// `input` payloads are never inspected.
func modelLogicMemberTypeOK(key string, value []byte) (ok bool, badMember int) {
	var probe any
	if err := json.Unmarshal(jsonTrimSpace(value), &probe); err != nil {
		return true, -1 // shape errors belong to the Params decoder
	}
	switch key {
	case "id", "if":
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

// checkModelKeySpellings scans one schema object's raw top-level keys and
// rejects (a) a P1 logic member (`id`, `needs`, `if`) appearing more than
// once — the duplicate structural logic key rule — plus duplicated `items`
// arrays and duplicated `batch` objects, and (b) a raw key that
// case-insensitively matches a known member but is not spelled exactly like
// it. Duplicate occurrences of opaque legacy structural keys keep last-wins
// semantics and are not policed here.
func checkModelKeySpellings(raw []byte, path string) error {
	seenLogic := make(map[string]bool)
	seenItems := false
	seenBatch := false
	seenSpec := false
	seenResumable := false
	for _, k := range modelSchemaKeys(raw) {
		fieldPath := k.name
		if path != "" {
			fieldPath = path + "." + k.name
		}
		if k.name == "spec" {
			// The batch_run envelope member: a duplicated "spec" object
			// keeps only the last value in the lenient decode, so an
			// earlier spec's forbidden members could hide from the walk.
			if seenSpec {
				return &logic.Diagnostic{Code: "duplicate_field", Path: fieldPath, Feature: "logic", Offset: k.off}
			}
			seenSpec = true
			continue
		}
		if logicModelFields[k.name] || matrixModelFields[k.name] || valueModelFields[k.name] {
			if seenLogic[k.name] {
				return &logic.Diagnostic{Code: "duplicate_field", Path: fieldPath, Feature: "logic", Offset: k.off}
			}
			seenLogic[k.name] = true
			continue
		}
		if k.name == "items" {
			// A duplicate `items` array is rejected on every entry: the map
			// decode keeps only the last array and the struct decoder
			// reuses slice elements across duplicate arrays, so an earlier
			// array could hide members the walker never visits. Legacy
			// opaque keys keep last-wins semantics.
			if seenItems {
				return &logic.Diagnostic{Code: "duplicate_field", Path: fieldPath, Feature: "logic", Offset: k.off}
			}
			seenItems = true
			continue
		}
		if k.name == "batch" {
			// A duplicate `batch` object is rejected the same way, before any
			// value is walked: the map decode keeps only the last object, so
			// a forbidden member (`id:null`, a later-lane spelling) inside the
			// EARLIER batch would never be visited by the walk. The typed
			// diagnostic follows the CLI scanner convention: same code, the
			// path of the duplicated key and its byte offset within the
			// enclosing object.
			if seenBatch {
				return &logic.Diagnostic{Code: "duplicate_field", Path: fieldPath, Feature: "logic", Offset: k.off}
			}
			seenBatch = true
			continue
		}
		if k.name == "resumable" {
			// The lenient decode keeps only the last duplicate, so an earlier
			// spelling could hide from the walk; reject duplicates explicitly.
			if seenResumable {
				return &logic.Diagnostic{Code: "duplicate_field", Path: fieldPath, Feature: "mode", Offset: k.off}
			}
			seenResumable = true
			continue
		}
		for canonical := range canonicalModelKeys {
			if legacyCaseInsensitiveModelKeys[canonical] {
				continue
			}
			if k.name != canonical && strings.EqualFold(k.name, canonical) {
				return &logic.Diagnostic{Code: "wrong_case_field", Path: fieldPath, Feature: "logic", Offset: k.off}
			}
		}
	}
	return nil
}

func jsonTrimSpace(value []byte) []byte { return bytes.TrimSpace(value) }

// modelSchemaKey is one raw top-level key of an object: its exact spelling
// and the byte offset of its opening quote relative to the object bytes.
type modelSchemaKey struct {
	name string
	off  int
}

// modelSchemaKeys performs the bounded byte-level key scan. It walks only
// the top level of the object: every value (string, literal, object, array
// — including opaque `input` payloads) is skipped structurally, never
// decoded or inspected. Key tokens are unescaped with a bounded JSON string
// decode so escaped spellings (`"i\u0064"`) compare equal to their decoded
// form (`"id"`). Any structural anomaly yields the keys found so far; the
// Params decoder owns shape errors.
func modelSchemaKeys(raw []byte) []modelSchemaKey {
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
	var keys []modelSchemaKey
	for {
		skipWS()
		if i < len(raw) && raw[i] == '}' {
			break
		}
		start := i
		if !skipString() {
			return keys
		}
		name := unescapeModelJSONKey(raw[start:i])
		keys = append(keys, modelSchemaKey{name, start})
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

// unescapeModelJSONKey decodes one quoted raw JSON key token (quotes
// included) so escaped spellings compare equal to their decoded form in the
// duplicate/wrong-case scan. An invalid token keeps its raw bytes without
// the quotes; shape errors belong to the Params decoder.
func unescapeModelJSONKey(token []byte) string {
	var s string
	if err := json.Unmarshal(token, &s); err != nil {
		return string(token[1 : len(token)-1])
	}
	return s
}

func sortedModelKeys(node map[string]json.RawMessage) []string {
	keys := make([]string, 0, len(node))
	for k := range node {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
