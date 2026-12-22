package logic

// values.go holds the frozen data of one root. Inputs are immutable literals
// declared by the root; outputs are the declared, typed values a successful
// producer publishes; env is the literal string map only predicates read,
// declared by the root and shadowed by a leaf. All are kept as canonical
// compact JSON, so an absent value (no key) and an empty one ("") stay
// different. Nothing here reads the process environment.

import (
	"encoding/json"
	"errors"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

// Ceilings of the frozen values.
const (
	MaxValueEntries  = 32        // Members of one inputs or outputs object.
	MaxStringBytes   = 4096      // One frozen string.
	MaxProducerBytes = 16 << 10  // Published outputs of one producer.
	MaxFrozenBytes   = 256 << 10 // Inputs plus published outputs of one root.

	// SourceResourceType is the only adapter member a producer can export.
	SourceResourceType = "resource_type"

	maxJSONBytes = 4096
	maxJSONDepth = 8
	maxJSONNodes = 128
)

type outputDecl struct {
	Source string `json:"source"`
	Type   string `json:"type"`
}

// ParseInputs validates a root inputs object and returns its canonical form.
func ParseInputs(raw []byte) (string, error) {
	object, err := valueObject(raw, "inputs")
	if err != nil {
		return "", err
	}
	for _, key := range slices.Sorted(maps.Keys(object)) {
		path := "inputs." + key
		if !validName(key) {
			return "", diag("invalid_input_name", path, "inputs", 0)
		}
		switch v := object[key].(type) {
		case bool, int64:
		case string:
			if len(v) > MaxStringBytes {
				return "", diag("limit_value_bytes", path, "inputs", 0)
			}
		case nil:
			return "", diag("invalid_null", path, "inputs", 0)
		default:
			return "", diag("invalid_type", path, "inputs", 0)
		}
	}
	return canonicalJSON(object, "inputs")
}

// DecodeInputs reads canonical inputs as typed constants; "" has none.
func DecodeInputs(encoded string) (map[string]Value, error) {
	if encoded == "" {
		return nil, nil
	}
	if _, err := ParseInputs([]byte(encoded)); err != nil {
		return nil, err
	}
	object, err := valueObject([]byte(encoded), "inputs")
	if err != nil {
		return nil, err
	}
	out := make(map[string]Value, len(object))
	for key, raw := range object {
		switch v := raw.(type) {
		case bool:
			out[key] = Value{Kind: Bool, Bool: v}
		case int64:
			out[key] = Value{Kind: Int, Int: v}
		case string:
			out[key] = Value{Kind: String, String: v}
		}
	}
	return out, nil
}

// ParseEnv validates an env object, a map of literal strings, and returns its
// canonical form; path is where it was declared.
func ParseEnv(raw []byte, path string) (string, error) {
	object, err := valueObject(raw, "env")
	if err != nil {
		var d *Diagnostic
		if errors.As(err, &d) {
			d.Path = path
		}
		return "", err
	}
	for _, key := range slices.Sorted(maps.Keys(object)) {
		at := path + "." + key
		if !validName(key) {
			return "", diag("invalid_env_name", at, "env", 0)
		}
		switch v := object[key].(type) {
		case string:
			if len(v) > MaxStringBytes {
				return "", diag("limit_value_bytes", at, "env", 0)
			}
		case nil:
			return "", diag("invalid_null", at, "env", 0)
		default:
			return "", diag("invalid_type", at, "env", 0)
		}
	}
	return canonicalJSON(object, "env")
}

// ParseLeafEnv is ParseEnv for a task leaf. Only its own `if` reads a leaf's
// env, so one without a predicate is refused.
func ParseLeafEnv(raw []byte, predicate *string, path string) (string, error) {
	if predicate == nil {
		return "", diag("env_without_if", path, "env", 0)
	}
	return ParseEnv(raw, path)
}

// DecodeEnv reads a canonical env as typed constants; "" has none.
func DecodeEnv(encoded string) (map[string]Value, error) {
	if encoded == "" {
		return nil, nil
	}
	if _, err := ParseEnv([]byte(encoded), "env"); err != nil {
		return nil, err
	}
	object, err := valueObject([]byte(encoded), "env")
	if err != nil {
		return nil, err
	}
	out := make(map[string]Value, len(object))
	for key, raw := range object {
		text, _ := raw.(string)
		out[key] = Value{Kind: String, String: text}
	}
	return out, nil
}

// shadowEnv is the effective env of one leaf: its own keys over the root's.
func shadowEnv(root map[string]Value, leaf string) (map[string]Value, error) {
	own, err := DecodeEnv(leaf)
	if err != nil || own == nil {
		return root, err
	}
	out := maps.Clone(own)
	for key, value := range root {
		if _, shadowed := out[key]; !shadowed {
			out[key] = value
		}
	}
	return out, nil
}

// ParseOutputs validates an outputs declaration, {alias: {source, type}}, and
// returns its canonical form.
func ParseOutputs(raw []byte) (string, error) {
	object, err := valueObject(raw, "outputs")
	if err != nil {
		return "", err
	}
	decls := make(map[string]outputDecl, len(object))
	for _, key := range slices.Sorted(maps.Keys(object)) {
		path := "outputs." + key
		if !validName(key) {
			return "", diag("invalid_output_name", path, "outputs", 0)
		}
		member, ok := object[key].(map[string]any)
		if !ok {
			return "", diag("invalid_type", path, "outputs", 0)
		}
		source, hasSource := member["source"].(string)
		kind, hasType := member["type"].(string)
		switch {
		case !hasSource || !hasType || len(member) != 2:
			return "", diag("invalid_output", path, "outputs", 0)
		case source != SourceResourceType:
			return "", diag("unknown_output_source", path+".source", "outputs", 0)
		case kind != "string":
			return "", diag("output_type_mismatch", path+".type", "outputs", 0)
		}
		decls[key] = outputDecl{Source: source, Type: kind}
	}
	return canonicalJSON(decls, "outputs")
}

// OutputSources reads a canonical declaration as alias to adapter source.
func OutputSources(encoded string) (map[string]string, error) {
	if encoded == "" {
		return nil, nil
	}
	canonical, err := ParseOutputs([]byte(encoded))
	if err != nil {
		return nil, err
	}
	var decls map[string]outputDecl
	if err := json.Unmarshal([]byte(canonical), &decls); err != nil {
		return nil, diag("invalid_type", "outputs", "outputs", 0)
	}
	out := make(map[string]string, len(decls))
	for alias, decl := range decls {
		out[alias] = decl.Source
	}
	return out, nil
}

// PublishOutputs maps an adapter's facts onto the declared aliases, all or
// nothing. used is what the root has already frozen.
func PublishOutputs(declared, facts string, used int) (string, error) {
	sources, err := OutputSources(declared)
	if err != nil {
		return "", err
	}
	var have map[string]string
	if err := json.Unmarshal([]byte(facts), &have); err != nil {
		return "", diag("output_missing", "outputs", "outputs", 0)
	}
	out := make(map[string]string, len(sources))
	for alias, source := range sources {
		value, ok := have[source]
		if !ok {
			return "", diag("output_missing", "outputs."+alias, "outputs", 0)
		}
		if len(value) > MaxStringBytes {
			return "", diag("limit_value_bytes", "outputs."+alias, "outputs", 0)
		}
		out[alias] = value
	}
	encoded, err := canonicalJSON(out, "outputs")
	if err != nil {
		return "", err
	}
	if len(encoded) > MaxProducerBytes || used+len(encoded) > MaxFrozenBytes {
		return "", diag("limit_output_bytes", "outputs", "outputs", 0)
	}
	return encoded, nil
}

// CheckPublished reports whether published holds exactly the declared aliases.
func CheckPublished(declared, published string) error {
	sources, err := OutputSources(declared)
	if err != nil {
		return err
	}
	var values map[string]string
	if err := json.Unmarshal([]byte(published), &values); err != nil || len(values) != len(sources) {
		return diag("output_missing", "outputs", "outputs", 0)
	}
	for alias := range sources {
		if _, ok := values[alias]; !ok {
			return diag("output_missing", "outputs."+alias, "outputs", 0)
		}
	}
	return nil
}

func canonicalJSON(v any, feature string) (string, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return "", diag("invalid_type", feature, feature, 0)
	}
	return string(raw), nil
}

// valueObject decodes a nonempty declaration object of at most
// MaxValueEntries members.
func valueObject(raw []byte, feature string) (map[string]any, error) {
	// Room for every entry's members; the entry count is checked below.
	value, _, code := decodeStrict(string(raw), maxJSONDepth, 8*MaxValueEntries)
	if code != "" {
		return nil, diag(code, feature, feature, 0)
	}
	object, ok := value.(map[string]any)
	switch {
	case value == nil:
		return nil, diag("invalid_null", feature, feature, 0)
	case !ok:
		return nil, diag("invalid_type", feature, feature, 0)
	case len(object) == 0:
		return nil, diag("empty_"+feature, feature, feature, 0)
	case len(object) > MaxValueEntries:
		return nil, diag("limit_"+feature, feature, feature, 0)
	}
	return object, nil
}

// decodeData is the bounded decoder behind fromJSON.
func decodeData(src string) (any, int, string) {
	if len(src) > maxJSONBytes {
		return nil, 0, "limit_json_bytes"
	}
	return decodeStrict(src, maxJSONDepth, maxJSONNodes)
}

// decodeStrict decodes exactly one JSON value with unique keys, valid Unicode
// and int64 numbers. A nonempty code refuses the whole value.
func decodeStrict(src string, maxDepth, maxNodes int) (any, int, string) {
	if !utf8.ValidString(src) {
		return nil, 0, "invalid_utf8"
	}
	if !json.Valid([]byte(src)) {
		return nil, 0, "invalid_json"
	}
	if loneSurrogate(src) {
		return nil, 0, "invalid_utf8"
	}
	dec := json.NewDecoder(strings.NewReader(src))
	dec.UseNumber()
	nodes := 0
	var value func(depth int) (any, string)
	value = func(depth int) (any, string) {
		token, err := dec.Token()
		if err != nil {
			return nil, "invalid_json"
		}
		if nodes++; nodes > maxNodes {
			return nil, "limit_json_nodes"
		}
		switch t := token.(type) {
		case json.Number:
			n, err := strconv.ParseInt(string(t), 10, 64)
			if err != nil {
				return nil, "invalid_number"
			}
			return n, ""
		case json.Delim:
			if depth++; depth > maxDepth {
				return nil, "limit_json_depth"
			}
			list, object := []any{}, map[string]any{}
			for dec.More() {
				key := ""
				if t == '{' {
					name, err := dec.Token()
					k, ok := name.(string)
					if err != nil || !ok {
						return nil, "invalid_json"
					}
					if _, dup := object[k]; dup {
						return nil, "duplicate_field"
					}
					key = k
				}
				member, code := value(depth)
				if code != "" {
					return nil, code
				}
				if t == '{' {
					object[key] = member
				} else {
					list = append(list, member)
				}
			}
			if _, err := dec.Token(); err != nil {
				return nil, "invalid_json"
			}
			if t == '{' {
				return object, ""
			}
			return list, ""
		}
		return token, ""
	}
	out, code := value(0)
	if code == "" {
		if _, err := dec.Token(); err != io.EOF {
			code = "invalid_json"
		}
	}
	if code != "" {
		return nil, nodes, code
	}
	return out, nodes, ""
}

// loneSurrogate reports a \u escape that is half of a surrogate pair; the
// standard decoder would silently replace it. src must be valid JSON.
func loneSurrogate(src string) bool {
	unit := func(at int) rune {
		if at+6 > len(src) || src[at] != '\\' || src[at+1] != 'u' {
			return 0
		}
		n, err := strconv.ParseUint(src[at+2:at+6], 16, 32)
		if err != nil {
			return 0
		}
		return rune(n)
	}
	for i := 0; i < len(src); i++ {
		if src[i] != '\\' {
			continue
		}
		r := unit(i)
		if !utf16.IsSurrogate(r) {
			i++ // The escaped byte.
			continue
		}
		if utf16.DecodeRune(r, unit(i+6)) == utf8.RuneError {
			return true
		}
		i += 11
	}
	return false
}
