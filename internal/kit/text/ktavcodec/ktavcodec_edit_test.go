package ktavcodec

import (
	"errors"
	"testing"

	"github.com/ktav-lang/golang/pure"
	"github.com/stretchr/testify/require"
)

func editJSONTree(t *testing.T, doc string) Tree {
	t.Helper()
	tree, err := ParseJSONLossless([]byte(doc))
	require.NoError(t, err)
	return tree
}

// TestEditKtavMatrix pins the exact bytes of every supported edit. Each want is
// a literal: untouched bytes (comments, spelling, BOM, line endings) must stay.
func TestEditKtavMatrix(t *testing.T) {
	t.Parallel()
	cases := []struct{ name, src, next, want string }{
		{"replace scalar", "a: old\nb: keep\n", `{"a":"new","b":"keep"}`, "a: new\nb: keep\n"},
		{"replace nested block", "a: {\n    b: old\n    c: keep\n}\n", `{"a":{"b":"new","c":"keep"}}`, "a: {\n    b: new\n    c: keep\n}\n"},
		{"replace dotted source", "a.b.c: old\na.b.d: keep\n", `{"a":{"b":{"c":"new","d":"keep"}}}`, "a.b.c: new\na.b.d: keep\n"},
		{"replace inline container leaf", "a: {x: 1, y: 2}\n", `{"a":{"x":1,"y":3}}`, "a: {x: 1, y: 3}\n"},
		{"insert at root", "a: 1\n", `{"a":1,"b":2}`, "a: 1\nb: 2\n"},
		{"insert nested block", "a: {\n    x: 1\n}\n", `{"a":{"x":1,"y":2}}`, "a: {\n    x: 1\n    y: 2\n}\n"},
		{"insert nested inline", "a: {x: 1}\n", `{"a":{"x":1,"y":"two"}}`, "a: {x: 1, y: two}\n"},
		{"insert missing parent subtree", "z: end\n", `{"z":"end","a":{"b":{"c":"leaf"}}}`, "z: end\na: {\n    b: {\n        c: leaf\n    }\n}\n"},
		{"insert under partial parent", "a: {\n    x: 1\n}\n", `{"a":{"x":1,"b":{"c":"leaf"}}}`, "a: {\n    x: 1\n    b: {\n        c: leaf\n    }\n}\n"},
		{"insert after removal", "parent.old: one\n", `{"parent":{"new":"two"}}`, "parent: {new: two}\n"},
		{"remove key", "a: 1\nb: 2\n", `{"a":1}`, "a: 1\n"},
		{"remove last key of dotted parent", "a.b: 1\n", `{"a":{}}`, "a: {}\n"},
		{"array element", "a: [one, two]\n", `{"a":["ONE","two"]}`, "a: [ONE, two]\n"},
		{"array grow", "a: [one]\n", `{"a":["one","two"]}`, "a: [one, two]\n"},
		{"array shrink", "a: [one, two]\n", `{"a":["three"]}`, "a: [three]\n"},
		{"array object field", "a: [{x: 1}, {x: 2}]\n", `{"a":[{"x":1},{"x":3}]}`, "a: [{x: 1}, {x: 3}]\n"},
		{"type string to number", "a: old\n", `{"a":42}`, "a: 42\n"},
		{"type number to bool", "a: 42\n", `{"a":true}`, "a: true\n"},
		{"type bool to null", "a: true\n", `{"a":null}`, "a: null\n"},
		{"type null to object", "a: null\n", `{"a":{"b":1}}`, "a: {\n    b: 1\n}\n"},
		{"type object to string", "a: {\n    b: 1\n}\n", `{"a":"x"}`, "a: x\n"},
		{"type array to string", "a: [1, 2]\n", `{"a":"s"}`, "a: s\n"},
		{"literal dotted key", "\"a.b\": old\n", `{"a.b":"new"}`, "\"a.b\": new\n"},
		{"literal dotted nested key", "\"a.b\": {\n    \"c.d\": old\n}\n", `{"a.b":{"c.d":"new"}}`, "\"a.b\": {\n    \"c.d\": new\n}\n"},
		{"numeric-looking string", "port: old\n", `{"port":"9090"}`, "port:: 9090\n"},
		{"number to numeric-looking string", "port: 9090\n", `{"port":"9090"}`, "port:: 9090\n"},
		{"numeric-looking string to number", "port:: 9090\n", `{"port":9090}`, "port: 9090\n"},
		{"max int64", "a: 0\n", `{"a":9223372036854775807}`, "a: 9223372036854775807\n"},
		{"float lexeme", "a: 0\nb: 0\n", `{"a":1.25,"b":-0.5}`, "a: 1.25\nb: -0.5\n"},
		{"multiline string", "a: old\n", `{"a":"first\nsecond\n"}`, "a: ((\nfirst\nsecond\n\n))\n"},
		{"comments around the edit", "## above\na: old\n## below\nb: 1\n", `{"a":"new","b":1}`, "## above\na: new\n## below\nb: 1\n"},
		{"blank lines and comments survive", "## top\n\nz: 1\n\n## mid\na: old\n", `{"z":1,"a":"new"}`, "## top\n\nz: 1\n\n## mid\na: new\n"},
		{"BOM", "\xef\xbb\xbfa: old\n", `{"a":"new"}`, "\xef\xbb\xbfa: new\n"},
		{"CRLF replace", "## c\r\na: old\r\nb: keep\r\n", `{"a":"new","b":"keep"}`, "## c\r\na: new\r\nb: keep\r\n"},
		{"CRLF insert", "a: 1\r\n", `{"a":1,"b":2}`, "a: 1\r\nb: 2\r\n"},
		{"no trailing newline", "a: old", `{"a":"new"}`, "a: new"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := EditKtav([]byte(tc.src), editJSONTree(t, tc.next))
			require.NoError(t, err)
			require.Equal(t, tc.want, string(got))
			again, err := EditKtav([]byte(tc.src), editJSONTree(t, tc.next))
			require.NoError(t, err)
			require.Equal(t, got, again, "the result is a pure function of the inputs")
		})
	}
}

func TestEditKtavNoOpIsByteIdentical(t *testing.T) {
	t.Parallel()
	prev := []byte("## kept\n\na:    1\n\n\nb:   x   \nc: [ 1,2 ]\n")
	got, err := EditKtav(prev, editJSONTree(t, `{"a":1,"b":"x","c":[1,2]}`))
	require.NoError(t, err)
	require.Equal(t, string(prev), string(got), "an equivalent tree returns the non-canonical source untouched")
}

func TestEditKtavRefusals(t *testing.T) {
	t.Parallel()
	cases := []struct{ name, src, next string }{
		{"source does not decode", "a: [\n", `{"a":1}`},
		{"source is not UTF-8", "\xff", `{}`},
		{"integer beyond int64", "a: 0\n", `{"a":99999999999999999999}`},
		{"replacement drops comment lines", "a: {\n    ## inner secret note\n    x: one\n}\n", `{"a":"s"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := EditKtav([]byte(tc.src), editJSONTree(t, tc.next))
			require.ErrorIs(t, err, ErrEditFallback)
			require.Nil(t, got, "never partial bytes")
			require.NotContains(t, err.Error(), "secret")
		})
	}
	_, err := EditKtav([]byte("a: {\n    ## c\n    x: one\n}\n"), editJSONTree(t, `{"a":"s"}`))
	var pe *pure.Error
	require.True(t, errors.As(err, &pe))
	require.Equal(t, "EditUnsupported", pe.Class)
}

func TestEditKtavVerificationMismatchFallsBack(t *testing.T) {
	cases := []struct {
		name, src, next string
		install         func()
	}{
		{"edit", "a: old\n", `{"a":"new"}`, func() { editKtavSegment = func(string, []string, any) (string, error) { return "a: wrong\n", nil } }},
		{"insert", "a: 1\n", `{"a":1,"b":{"c":2}}`, func() { insertKtavSegment = func(string, []string, any) (string, error) { return "a: 1\n", nil } }},
		{"remove", "a: 1\nb: 2\n", `{"a":1}`, func() { removeKtavSegment = func(string, []string) (string, error) { return "a: 1\nb: 2\n", nil } }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			editSaved, insertSaved, removeSaved := editKtavSegment, insertKtavSegment, removeKtavSegment
			t.Cleanup(func() { editKtavSegment, insertKtavSegment, removeKtavSegment = editSaved, insertSaved, removeSaved })
			tc.install()
			got, err := EditKtav([]byte(tc.src), editJSONTree(t, tc.next))
			require.ErrorIs(t, err, ErrEditFallback)
			require.Nil(t, got)
		})
	}
}
