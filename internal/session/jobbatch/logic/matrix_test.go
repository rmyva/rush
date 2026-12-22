package logic

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

func viewTemplate(matrix, bind string) Template {
	id := "scan"
	t := Template{
		Tool: "view", ID: &id, Mode: "parallel", Input: []byte(`{"file_path":"a.txt"}`),
		Matrix: []byte(matrix), Path: "items[0]", Budget: MaxItems, MaxViewLimit: 100,
	}
	if bind != "" {
		t.Bind = []byte(bind)
	}
	return t
}

func matrixCode(t *testing.T, err error) string {
	t.Helper()
	var d *Diagnostic
	if !errors.As(err, &d) {
		t.Fatalf("want a typed diagnostic, got %v", err)
	}
	return d.Code
}

// Fails if Expand stops sorting the axes by name or turns the first axis
// fastest, or stops writing the bound slot into each row's input.
func TestMatrixExpandOrderAndBind(t *testing.T) {
	rows, err := Expand(viewTemplate(`{"n":[2,7],"a":["x","y"]}`, `{"limit":"matrix.n"}`))
	if err != nil {
		t.Fatal(err)
	}
	want := []struct {
		family, input string
	}{
		{`{"row":1,"rows":4,"values":{"a":"x","n":2}}`, `{"file_path":"a.txt","limit":2}`},
		{`{"row":2,"rows":4,"values":{"a":"x","n":7}}`, `{"file_path":"a.txt","limit":7}`},
		{`{"row":3,"rows":4,"values":{"a":"y","n":2}}`, `{"file_path":"a.txt","limit":2}`},
		{`{"row":4,"rows":4,"values":{"a":"y","n":7}}`, `{"file_path":"a.txt","limit":7}`},
	}
	if len(rows) != len(want) {
		t.Fatalf("rows %d", len(rows))
	}
	for i, w := range want {
		if rows[i].Family != w.family || string(rows[i].Input) != w.input {
			t.Fatalf("row %d: %s %s", i, rows[i].Family, rows[i].Input)
		}
		f, err := DecodeFamily(rows[i].Family)
		if err != nil || f.Encode() != w.family {
			t.Fatalf("round trip %d: %v", i, err)
		}
	}
}

// Each case fails when its own check in Expand, parseAxes or parseBind is
// removed.
func TestMatrixExpandRefusals(t *testing.T) {
	sixteen := "[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16]"
	cases := []struct{ name, matrix, bind, code string }{
		{"empty", `{}`, "", "empty_matrix"},
		{"empty_axis", `{"a":[]}`, "", "empty_matrix_axis"},
		{"axis_name", `{"a-b":[1]}`, "", "invalid_axis_name"},
		{"axis_type", `{"a":1}`, "", "invalid_type"},
		{"repeated_axis", `{"a":[1],"a":[2]}`, "", "duplicate_field"},
		{"five_axes", `{"a":[1],"b":[1],"c":[1],"d":[1],"e":[1]}`, "", "limit_matrix_axes"},
		{"seventeen", `{"a":[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17]}`, "", "limit_matrix_values"},
		{"product", `{"a":` + sixteen + `,"b":[1,2,3,4,5]}`, "", "limit_matrix_rows"},
		{"repeated_value", `{"a":[1,1]}`, "", "duplicate_matrix_value"},
		{"mixed", `{"a":[1,"1"]}`, "", "mixed_matrix_values"},
		{"float", `{"a":[1.5]}`, "", "invalid_matrix_value"},
		{"null_value", `{"a":[null]}`, "", "invalid_matrix_value"},
		{"nested_value", `{"a":[[1]]}`, "", "invalid_matrix_value"},
		{"long_value", `{"a":["` + strings.Repeat("x", MaxValueBytes+1) + `"]}`, "", "limit_value_bytes"},
		{"bind_slot", `{"a":[1]}`, `{"offset":"matrix.a"}`, "unsupported_bind_slot"},
		{"bind_reference", `{"a":[1]}`, `{"limit":"a"}`, "invalid_bind_reference"},
		{"bind_axis", `{"a":[1]}`, `{"limit":"matrix.b"}`, "unknown_matrix_axis"},
		{"bind_kind", `{"a":["1"]}`, `{"limit":"matrix.a"}`, "bind_type_mismatch"},
		{"bind_zero", `{"a":[0]}`, `{"limit":"matrix.a"}`, "bind_out_of_range"},
		{"bind_large", `{"a":[101]}`, `{"limit":"matrix.a"}`, "bind_out_of_range"},
		{"bind_empty", `{"a":[1]}`, `{}`, "empty_matrix_bind"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rows, err := Expand(viewTemplate(tc.matrix, tc.bind))
			if got := matrixCode(t, err); got != tc.code || rows != nil {
				t.Fatalf("got %s, %d rows; want %s", got, len(rows), tc.code)
			}
		})
	}
	static := []struct {
		name, code string
		mutate     func(*Template)
	}{
		{"sequential", "invalid_placement", func(x *Template) { x.Mode = "sequential" }},
		{"batch_item", "invalid_placement", func(x *Template) { x.Tool = "" }},
		{"unnamed", "missing_id", func(x *Template) { x.ID = nil }},
		{"exports", "invalid_placement", func(x *Template) { x.ExportsAnswer = true }},
		{"bind_only", "missing_matrix", func(x *Template) { x.Matrix, x.Bind = nil, []byte(`{"limit":"matrix.a"}`) }},
		{"other_tool", "unsupported_bind_slot", func(x *Template) { x.Tool = "bash"; x.Bind = []byte(`{"limit":"matrix.a"}`) }},
		{"provided_slot", "bind_slot_conflict", func(x *Template) {
			x.Input, x.Bind = []byte(`{"Limit":3}`), []byte(`{"limit":"matrix.a"}`)
		}},
		{"budget", "limit_items", func(x *Template) { x.Budget = 1 }},
	}
	for _, tc := range static {
		t.Run(tc.name, func(t *testing.T) {
			template := viewTemplate(`{"a":[1,2]}`, "")
			tc.mutate(&template)
			_, err := Expand(template)
			if got := matrixCode(t, err); got != tc.code {
				t.Fatalf("got %s, want %s", got, tc.code)
			}
		})
	}
}

// Fails if ReduceFamily lets a skip hide a cancellation or a failure, or lets
// the last row decide.
func TestMatrixReduceFamily(t *testing.T) {
	all := []StatusValue{Completed, Failed, TimedOut, Interrupted, Cancelled, Skipped}
	rank := map[StatusValue]int{Completed: 0, Skipped: 1, Cancelled: 2, Failed: 3, TimedOut: 3, Interrupted: 3}
	results := []StatusValue{Completed, Skipped, Cancelled, Failed}
	for _, a := range all {
		for _, b := range all {
			want := results[max(rank[a], rank[b])]
			if got := ReduceFamily([]StatusValue{a, b}); got != want {
				t.Fatalf("%s,%s: got %s want %s", a, b, got, want)
			}
		}
	}
	if got := ReduceFamily([]StatusValue{TimedOut}); got != Failed {
		t.Fatalf("one-row family: %s", got)
	}
}

func familyItem(row, rows int, needs ...string) Item {
	return Item{Name: "scan", Needs: needs, Family: &Family{Row: row, Rows: rows, Values: map[string]Value{"n": {Kind: Int, Int: int64(row)}}}}
}

// Fails if Bind stops requiring exactly rows 1..Rows (a later append could then
// grow a sealed family), or if a consumer's need stops reaching every row.
func TestMatrixBindSealsFamily(t *testing.T) {
	g, err := Bind([]Item{familyItem(1, 2), familyItem(2, 2), {Name: "join", Needs: []string{"scan"}}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(g.Edges); got != "[{0 2 needs} {1 2 needs}]" {
		t.Fatalf("edges %s", got)
	}
	refused := map[string][]Item{
		"matrix_family_incomplete": {familyItem(1, 2)},
		"duplicate_name":           {familyItem(1, 2), familyItem(2, 2), familyItem(1, 2)},
		"self_need":                {familyItem(1, 1, "scan")},
	}
	for code, items := range refused {
		_, err := Bind(items, 0)
		if got := matrixCode(t, err); got != code {
			t.Fatalf("got %s want %s", got, code)
		}
	}
	for name, items := range map[string][]Item{
		"plain_takes_family_name": {familyItem(1, 1), {Name: "scan"}},
		"family_takes_plain_name": {{Name: "scan"}, familyItem(1, 1)},
		"second_family":           {familyItem(1, 2), familyItem(2, 2), familyItem(1, 3), familyItem(2, 3), familyItem(3, 3)},
	} {
		_, err := Bind(items, 0)
		if got := matrixCode(t, err); got != "duplicate_name" {
			t.Fatalf("%s: %s", name, got)
		}
	}
	sequential := familyItem(1, 1)
	sequential.Sequential = true
	exporting := familyItem(1, 1)
	exporting.ExportsAnswer = true
	for _, item := range []Item{sequential, exporting} {
		_, err := Bind([]Item{item}, 0)
		if got := matrixCode(t, err); got != "invalid_placement" {
			t.Fatalf("got %s", got)
		}
	}
}

// Fails if matrix.<axis> stops resolving to the row's own value, or if a matrix
// value starts to count as the quoted literal an answer must be compared with.
func TestMatrixValueInPredicate(t *testing.T) {
	family := &Family{Row: 1, Rows: 1, Values: map[string]Value{
		"n": {Kind: Int, Int: 3}, "s": {Kind: String, String: "linux"}, "on": {Kind: Bool, Bool: false},
	}}
	for source, want := range map[string]Outcome{
		"matrix.n == 3": Ready, "matrix.n != 3": Skip, "matrix.s == 'linux'": Ready, "matrix.on": Skip, "!matrix.on": Ready,
	} {
		p, err := CompileRowGuard(&source, "if", nil, family)
		if err != nil {
			t.Fatalf("%s: %v", source, err)
		}
		if got := p.Evaluate(nil).Outcome; got != want {
			t.Fatalf("%s: outcome %v want %v", source, got, want)
		}
	}
	for source, code := range map[string]string{
		"matrix.missing == 1":   "unknown_matrix_axis",
		"matrix.n == '3'":       "type_equality",
		"matrix.n":              "type_boolean_required",
		"answers.a == matrix.s": "type_answer_literal",
	} {
		_, err := CompileRowGuard(&source, "if", []string{"a"}, family)
		if got := matrixCode(t, err); got != code {
			t.Fatalf("%s: %s want %s", source, got, code)
		}
	}
	_, err := Compile("matrix.n == 3", "if", nil)
	if got := matrixCode(t, err); got != "unknown_matrix_axis" {
		t.Fatalf("outside a matrix: %s", got)
	}
}
