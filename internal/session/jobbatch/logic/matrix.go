package logic

// matrix.go is the pure static matrix: bounded expansion of one template leaf
// into ordinary rows, the sealed family identity of each row and the reduction
// of a family's terminal results into the one a consumer reads.

import (
	"bytes"
	"encoding/json"
	"io"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Matrix ceilings (design §5).
const (
	MaxMatrixAxes = 4
	MaxAxisValues = 16
	MaxMatrixRows = 64
	MaxValueBytes = 4096
)

// Family is one row's place in a sealed family: rows are numbered 1..Rows and
// every row shares the template's name.
type Family struct {
	Row, Rows int
	Values    map[string]Value
}

type familyWire struct {
	Row    int            `json:"row"`
	Rows   int            `json:"rows"`
	Values map[string]any `json:"values"`
}

// Encode renders the deterministic durable form; a nil family is "".
func (f *Family) Encode() string {
	if f == nil {
		return ""
	}
	wire := familyWire{Row: f.Row, Rows: f.Rows, Values: make(map[string]any, len(f.Values))}
	for name, v := range f.Values {
		switch v.Kind {
		case Bool:
			wire.Values[name] = v.Bool
		case Int:
			wire.Values[name] = v.Int
		default:
			wire.Values[name] = v.String
		}
	}
	raw, _ := json.Marshal(wire) // Scalars only: cannot fail.
	return string(raw)
}

// DecodeFamily reverses Encode; "" is no family.
func DecodeFamily(encoded string) (*Family, error) {
	if encoded == "" {
		return nil, nil
	}
	bad := diag("invalid_matrix_family", "matrix", "matrix", 0)
	var wire familyWire
	dec := json.NewDecoder(strings.NewReader(encoded))
	dec.UseNumber()
	dec.DisallowUnknownFields()
	if err := dec.Decode(&wire); err != nil {
		return nil, bad
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, bad
	}
	f := &Family{Row: wire.Row, Rows: wire.Rows, Values: make(map[string]Value, len(wire.Values))}
	for name, raw := range wire.Values {
		v, code := scalar(raw)
		if code != "" {
			return nil, bad
		}
		f.Values[name] = v
	}
	if !f.valid() {
		return nil, bad
	}
	return f, nil
}

func (f *Family) valid() bool {
	if f.Rows < 1 || f.Rows > MaxMatrixRows || f.Row < 1 || f.Row > f.Rows ||
		len(f.Values) == 0 || len(f.Values) > MaxMatrixAxes {
		return false
	}
	for name, v := range f.Values {
		if !validName(name) || v.Kind != Bool && v.Kind != Int && v.Kind != String ||
			len(v.String) > MaxValueBytes || !utf8.ValidString(v.String) {
			return false
		}
	}
	return true
}

// ReduceFamily is what needs.<family>.result reads once every row is terminal:
// any failure, else any cancellation, else any skip, else completed.
func ReduceFamily(rows []StatusValue) StatusValue {
	out := Completed
	for _, s := range rows {
		switch s {
		case Failed, TimedOut, Interrupted:
			return Failed
		case Cancelled:
			out = Cancelled
		case Skipped:
			if out == Completed {
				out = Skipped
			}
		}
	}
	return out
}

// Template is one item's matrix declaration as the intake read it.
type Template struct {
	Tool          string // "" when the item is a nested batch.
	ID            *string
	Mode          string // Mode of the parent batch.
	ExportsAnswer bool
	Input         []byte
	Matrix, Bind  []byte // Raw members; nil when absent.
	Path          string // Item path for diagnostics.
	Budget        int    // Rows the document may still expand.
	MaxViewLimit  int64
}

// Row is one expanded leg: its family identity and its own tool input.
type Row struct {
	Family string
	Input  []byte
}

type axis struct {
	name   string
	values []Value
}

// Expand validates one template and returns its rows: axes sorted by name, the
// last axis fastest. The product is checked before any row is allocated.
func Expand(t Template) ([]Row, error) {
	refuse := func(code, field, feature string) ([]Row, error) {
		return nil, diag(code, t.Path+"."+field, feature, 0)
	}
	switch {
	case t.Matrix == nil:
		return refuse("missing_matrix", "matrix_bind", "matrix_bind")
	case t.Tool == "" || t.Mode != "parallel":
		return refuse("invalid_placement", "matrix", "matrix")
	case t.ID == nil:
		return refuse("missing_id", "id", "matrix")
	case t.ExportsAnswer:
		return refuse("invalid_placement", "exports_answer", "matrix")
	}
	axes, err := parseAxes(t.Matrix, t.Path+".matrix")
	if err != nil {
		return nil, err
	}
	rows := 1
	for _, a := range axes {
		if rows > MaxMatrixRows/len(a.values) {
			return refuse("limit_matrix_rows", "matrix", "matrix")
		}
		if rows > t.Budget/len(a.values) {
			return refuse("limit_items", "matrix", "matrix")
		}
		rows *= len(a.values)
	}
	slots, err := parseBind(t, axes)
	if err != nil {
		return nil, err
	}
	var input map[string]json.RawMessage
	if len(slots) > 0 {
		if err := json.Unmarshal(t.Input, &input); err != nil || input == nil {
			return refuse("invalid_type", "input", "matrix_bind")
		}
		for slot := range slots {
			for key := range input {
				if strings.EqualFold(key, slot) {
					return refuse("bind_slot_conflict", "matrix_bind."+slot, "matrix_bind")
				}
			}
		}
	}
	out := make([]Row, rows)
	for i := range out {
		values := make(map[string]Value, len(axes))
		for k, n := len(axes)-1, i; k >= 0; k-- {
			values[axes[k].name] = axes[k].values[n%len(axes[k].values)]
			n /= len(axes[k].values)
		}
		out[i] = Row{Family: (&Family{Row: i + 1, Rows: rows, Values: values}).Encode(), Input: t.Input}
		if len(slots) == 0 {
			continue
		}
		for slot, name := range slots {
			input[slot] = json.RawMessage(strconv.FormatInt(values[name].Int, 10))
		}
		raw, err := json.Marshal(input)
		if err != nil {
			return refuse("invalid_type", "input", "matrix_bind")
		}
		out[i].Input = raw
	}
	return out, nil
}

// objectMembers walks one raw object in document order, refusing duplicates.
func objectMembers(raw []byte, path, feature string, member func(name string, dec *json.Decoder) error) (int, error) {
	bad := diag("invalid_type", path, feature, 0)
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if t, err := dec.Token(); err != nil || t != json.Delim('{') {
		return 0, bad
	}
	var seen []string
	for dec.More() {
		t, err := dec.Token()
		name, ok := t.(string)
		if err != nil || !ok {
			return 0, bad
		}
		if !validName(name) {
			return 0, diag("invalid_axis_name", path, feature, 0)
		}
		if slices.Contains(seen, name) {
			return 0, diag("duplicate_field", path+"."+name, feature, 0)
		}
		seen = append(seen, name)
		if err := member(name, dec); err != nil {
			return 0, err
		}
	}
	if _, err := dec.Token(); err != nil {
		return 0, bad
	}
	return len(seen), nil
}

func parseAxes(raw []byte, path string) ([]axis, error) {
	var axes []axis
	n, err := objectMembers(raw, path, "matrix", func(name string, dec *json.Decoder) error {
		refuse := func(code string) error { return diag(code, path+"."+name, "matrix", 0) }
		if len(axes) == MaxMatrixAxes {
			return refuse("limit_matrix_axes")
		}
		if t, err := dec.Token(); err != nil || t != json.Delim('[') {
			return refuse("invalid_type")
		}
		var values []Value
		for dec.More() {
			if len(values) == MaxAxisValues {
				return refuse("limit_matrix_values")
			}
			t, err := dec.Token()
			if err != nil {
				return refuse("invalid_type")
			}
			v, code := scalar(t)
			switch {
			case code != "":
				return refuse(code)
			case len(values) > 0 && values[0].Kind != v.Kind:
				return refuse("mixed_matrix_values")
			case slices.Contains(values, v):
				return refuse("duplicate_matrix_value")
			}
			values = append(values, v)
		}
		if _, err := dec.Token(); err != nil {
			return refuse("invalid_type")
		}
		if len(values) == 0 {
			return refuse("empty_matrix_axis")
		}
		axes = append(axes, axis{name: name, values: values})
		return nil
	})
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return nil, diag("empty_matrix", path, "matrix", 0)
	}
	slices.SortFunc(axes, func(a, b axis) int { return strings.Compare(a.name, b.name) })
	return axes, nil
}

// scalar admits a string, a boolean or an integer.
func scalar(t any) (Value, string) {
	switch x := t.(type) {
	case bool:
		return Value{Kind: Bool, Bool: x}, ""
	case string:
		if len(x) > MaxValueBytes {
			return Value{}, "limit_value_bytes"
		}
		return Value{Kind: String, String: x}, ""
	case json.Number:
		if n, err := strconv.ParseInt(x.String(), 10, 64); err == nil {
			return Value{Kind: Int, Int: n}, ""
		}
	}
	return Value{}, "invalid_matrix_value"
}

// parseBind maps input slot to axis name. view.limit is the only slot.
func parseBind(t Template, axes []axis) (map[string]string, error) {
	if t.Bind == nil {
		return nil, nil
	}
	path := t.Path + ".matrix_bind"
	slots := map[string]string{}
	n, err := objectMembers(t.Bind, path, "matrix_bind", func(slot string, dec *json.Decoder) error {
		refuse := func(code string) error { return diag(code, path+"."+slot, "matrix_bind", 0) }
		if t.Tool != "view" || slot != "limit" {
			return refuse("unsupported_bind_slot")
		}
		token, err := dec.Token()
		ref, ok := token.(string)
		if err != nil || !ok {
			return refuse("invalid_type")
		}
		name, ok := strings.CutPrefix(ref, "matrix.")
		if !ok {
			return refuse("invalid_bind_reference")
		}
		i := slices.IndexFunc(axes, func(a axis) bool { return a.name == name })
		if i < 0 {
			return refuse("unknown_matrix_axis")
		}
		for _, v := range axes[i].values {
			if v.Kind != Int {
				return refuse("bind_type_mismatch")
			}
			if v.Int < 1 || v.Int > t.MaxViewLimit {
				return refuse("bind_out_of_range")
			}
		}
		slots[slot] = name
		return nil
	})
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return nil, diag("empty_matrix_bind", path, "matrix_bind", 0)
	}
	return slots, nil
}
