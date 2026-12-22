package logic

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const testDeclared = `{"kind":{"source":"resource_type","type":"string"}}`

// bindConsumer binds a producer "p" and one consumer of it under inputs and
// returns the consumer's program.
func bindConsumer(t *testing.T, inputs, predicate string) *Program {
	t.Helper()
	g, err := BindWith([]Item{
		{Name: "p", Outputs: testDeclared},
		{Name: "c", Needs: []string{"p"}, If: &predicate},
	}, 0, inputs, "")
	require.NoError(t, err, predicate)
	return g.Programs[1]
}

// null, empty, false and zero are four different values, and an output nobody
// published is null. Fails if an absent output evaluates to "" (the published
// cases swap) or if equality starts coercing between kinds.
func TestValuesStayDistinct(t *testing.T) {
	inputs, err := ParseInputs([]byte(`{"empty":"","off":false,"zero":0,"nil_text":"null","zero_text":"0"}`))
	require.NoError(t, err)
	done := map[string]StatusValue{"p": Completed}
	empty := map[string]string{"p": `{"kind":""}`}
	for predicate, want := range map[string]map[bool]Outcome{
		// published "" | nothing published
		"needs.p.outputs.kind == ''":                                 {true: Ready, false: Skip},
		"needs.p.outputs.kind == null":                               {true: Skip, false: Ready},
		"needs.p.outputs.kind != ''":                                 {true: Skip, false: Ready},
		"contains(needs.p.outputs.kind, '')":                         {true: Ready, false: Skip},
		"startsWith(needs.p.outputs.kind, '')":                       {true: Ready, false: Skip},
		"inputs.empty == '' && inputs.off == false":                  {true: Ready, false: Ready},
		"inputs.zero == 0 && inputs.nil_text == 'null'":              {true: Ready, false: Ready},
		"fromJSON(inputs.nil_text) == null":                          {true: Ready, false: Ready},
		"fromJSON(inputs.nil_text) == false":                         {true: Skip, false: Skip},
		"fromJSON(inputs.zero_text) == inputs.zero":                  {true: Ready, false: Ready},
		"fromJSON(inputs.zero_text) == false":                        {true: Skip, false: Skip},
		"contains(fromJSON('[null,false]'), null)":                   {true: Ready, false: Ready},
		"contains(fromJSON('[null,false]'), inputs.off)":             {true: Ready, false: Ready},
		"contains(fromJSON('[0,\"\"]'), inputs.off)":                 {true: Skip, false: Skip},
		"contains(fromJSON('[\"\"]'), needs.p.outputs.kind)":         {true: Ready, false: Skip},
		"contains(fromJSON('[null]'), needs.p.outputs.kind)":         {true: Skip, false: Skip},
		`fromJSON('{"a":[1],"b":2}') == fromJSON('{"b":2,"a":[1]}')`: {true: Ready, false: Ready},
		`fromJSON('[1,2]') == fromJSON('[2,1]')`:                     {true: Skip, false: Skip},
	} {
		program := bindConsumer(t, inputs, predicate)
		for published, outcome := range want {
			p := program
			if published {
				p = p.WithOutputs(empty)
			}
			d := p.Evaluate(done)
			require.Equal(t, outcome, d.Outcome, "%s published=%v err=%v", predicate, published, d.Err)
		}
	}
}

// Malformed or absent dynamic data fails only an evaluation that visits it.
// Fails if fromJSON returns false instead of an error, or if && stops
// short-circuiting.
func TestValuesMalformedDataIsADecisionError(t *testing.T) {
	inputs, err := ParseInputs([]byte(`{"broken":"{","fraction":"1.5","twice":"{\"a\":1,\"a\":2}","half":"\"\\ud800\"","text":"x"}`))
	require.NoError(t, err)
	done := map[string]StatusValue{"p": Completed}
	for _, predicate := range []string{
		"fromJSON(inputs.broken) == true",
		"fromJSON(inputs.fraction) == 1",
		"fromJSON(inputs.twice) == null",
		"fromJSON(inputs.half) == 'x'",
		"fromJSON(needs.p.outputs.kind) == null",
		"contains(fromJSON(inputs.text), 'x')",
	} {
		d := bindConsumer(t, inputs, predicate).Evaluate(done)
		require.Equal(t, DecisionError, d.Outcome, predicate)
		require.Equal(t, "condition_error", d.Reason, predicate)
		guarded := bindConsumer(t, inputs, "false && "+predicate).Evaluate(done)
		require.Equal(t, Skip, guarded.Outcome, predicate)
	}
}

// Fails if a data function stops charging the bytes it reads.
func TestValuesWorkIsCharged(t *testing.T) {
	inputs, err := ParseInputs([]byte(`{"long":"` + strings.Repeat("a", MaxStringBytes) + `"}`))
	require.NoError(t, err)
	done := map[string]StatusValue{"p": Completed}
	p := bindConsumer(t, inputs, "contains(inputs.long, 'a')")
	require.Equal(t, Ready, p.EvaluateWithBudget(done, 3*MaxStringBytes).Outcome)
	require.Equal(t, DecisionError, p.EvaluateWithBudget(done, MaxStringBytes+100).Outcome)
}

// Each bound is checked at the limit and one over. Fails if that bound is
// removed.
func TestValuesLimits(t *testing.T) {
	code := func(err error) string {
		if err == nil {
			return ""
		}
		var d *Diagnostic
		require.ErrorAs(t, err, &d)
		return d.Code
	}
	entries := func(n int) []byte {
		members := make([]string, n)
		for i := range members {
			members[i] = fmt.Sprintf(`"k%d":1`, i)
		}
		return []byte("{" + strings.Join(members, ",") + "}")
	}
	text := func(n int) []byte { return []byte(`{"a":"` + strings.Repeat("a", n) + `"}`) }
	for _, tc := range []struct {
		raw  []byte
		want string
	}{
		{entries(MaxValueEntries), ""},
		{entries(MaxValueEntries + 1), "limit_inputs"},
		{text(MaxStringBytes), ""},
		{text(MaxStringBytes + 1), "limit_value_bytes"},
		{[]byte(`{}`), "empty_inputs"},
		{[]byte(`null`), "invalid_null"},
		{[]byte(`{"a":null}`), "invalid_null"},
		{[]byte(`{"a":[1]}`), "invalid_type"},
		{[]byte(`{"a":1.5}`), "invalid_number"},
		{[]byte(`{"a":9223372036854775808}`), "invalid_number"},
		{[]byte(`{"a":1,"a":2}`), "duplicate_field"},
		{[]byte(`{"a.b":1}`), "invalid_input_name"},
	} {
		_, err := ParseInputs(tc.raw)
		require.Equal(t, tc.want, code(err), "%.60s", tc.raw)
	}

	nested := func(depth int) string { return strings.Repeat("[", depth) + strings.Repeat("]", depth) }
	list := func(items int) string { return "[" + strings.TrimSuffix(strings.Repeat("1,", items), ",") + "]" }
	for src, want := range map[string]string{
		nested(maxJSONDepth):                            "",
		nested(maxJSONDepth + 1):                        "limit_json_depth",
		list(maxJSONNodes - 1):                          "",
		list(maxJSONNodes):                              "limit_json_nodes",
		`"` + strings.Repeat("a", maxJSONBytes-2) + `"`: "",
		`"` + strings.Repeat("a", maxJSONBytes-1) + `"`: "limit_json_bytes",
		`"\ud83d\ude00"`:                                "",
		`"\\ud800"`:                                     "",
		`"\udc00"`:                                      "invalid_utf8",
		`1 2`:                                           "invalid_json",
	} {
		_, _, got := decodeData(src)
		require.Equal(t, want, got, "%.60s", src)
	}
}

// A success publishes every declared alias or nothing. Fails if a missing fact
// publishes a partial or empty value.
func TestPublishOutputsAllOrNothing(t *testing.T) {
	declared, err := ParseOutputs([]byte(`{"b":{"type":"string","source":"resource_type"},"a":{"source":"resource_type","type":"string"}}`))
	require.NoError(t, err)
	published, err := PublishOutputs(declared, `{"resource_type":""}`, 0)
	require.NoError(t, err)
	require.Equal(t, `{"a":"","b":""}`, published)
	require.NoError(t, CheckPublished(declared, published))
	require.Error(t, CheckPublished(declared, `{"a":""}`))
	for _, facts := range []string{
		"", "null", `{}`, `{"other":"x"}`, `{"resource_type":1}`,
		`{"resource_type":"` + strings.Repeat("a", MaxStringBytes+1) + `"}`,
	} {
		out, err := PublishOutputs(declared, facts, 0)
		require.Error(t, err, "%.60s", facts)
		require.Empty(t, out)
	}
	_, err = PublishOutputs(declared, `{"resource_type":""}`, MaxFrozenBytes-len(published))
	require.NoError(t, err)
	_, err = PublishOutputs(declared, `{"resource_type":""}`, MaxFrozenBytes-len(published)+1)
	require.Error(t, err)
}

// The leaf ingress cannot see the root or the producer, so it must defer and
// the binder must decide. Fails if an open program is allowed to evaluate, or
// if the binder accepts an undeclared reference.
func TestOpenProgramIsTypedAtBind(t *testing.T) {
	predicate := "needs.p.outputs.kind == inputs.wanted"
	open, err := CompileGuard(&predicate, "if", []string{"p"})
	require.NoError(t, err)
	require.True(t, open.Open())
	require.Equal(t, DecisionError, open.Evaluate(map[string]StatusValue{"p": Completed}).Outcome)

	items := []Item{{Name: "p", Outputs: testDeclared}, {Name: "c", Needs: []string{"p"}, If: &predicate}}
	for inputs, want := range map[string]string{
		"":                 "unknown_input",
		`{"wanted":1}`:     "type_equality",
		`{"wanted":"yes"}`: "",
	} {
		_, err := BindWith(items, 0, inputs, "")
		if want == "" {
			require.NoError(t, err, inputs)
			continue
		}
		var d *Diagnostic
		require.ErrorAs(t, err, &d, inputs)
		require.Equal(t, want, d.Code, inputs)
	}
	items[0].Outputs = ""
	_, err = BindWith(items, 0, `{"wanted":"yes"}`, "")
	var d *Diagnostic
	require.ErrorAs(t, err, &d)
	require.Equal(t, "output_not_declared", d.Code)
}

// An env is 1 to 32 literal strings; a leaf shadows the root by key only for
// itself, expression-looking text stays text, and every leaf byte is charged.
// Fails if shadowEnv overwrites the leaf with the root or writes into the
// root's map (the neighbor reads the leaf's value), if a limit moves, or if
// definitionDocBytes stops charging env.
func TestEnvLiteralsShadowAndBounds(t *testing.T) {
	entries := func(n int) []byte {
		members := make([]string, n)
		for i := range members {
			members[i] = fmt.Sprintf("%q:%q", fmt.Sprintf("k%d", i), "v")
		}
		return []byte("{" + strings.Join(members, ",") + "}")
	}
	_, err := ParseEnv(entries(MaxValueEntries), "env")
	require.NoError(t, err)
	_, err = ParseEnv([]byte(`{"a":"`+strings.Repeat("v", MaxStringBytes)+`"}`), "env")
	require.NoError(t, err)
	for raw, want := range map[string][2]string{
		string(entries(MaxValueEntries + 1)):                    {"limit_env", "env"},
		`{"a":"` + strings.Repeat("v", MaxStringBytes+1) + `"}`: {"limit_value_bytes", "env.a"},
		`{}`:                {"empty_env", "env"},
		`null`:              {"invalid_null", "env"},
		`[]`:                {"invalid_type", "env"},
		`{"a":1}`:           {"invalid_type", "env.a"},
		`{"a":true}`:        {"invalid_type", "env.a"},
		`{"a":{"b":"c"}}`:   {"invalid_type", "env.a"},
		`{"a":null}`:        {"invalid_null", "env.a"},
		`{"a-b":"c"}`:       {"invalid_env_name", "env.a-b"},
		`{"a":"b","a":"c"}`: {"duplicate_field", "env"},
	} {
		_, err := ParseEnv([]byte(raw), "env")
		var d *Diagnostic
		require.ErrorAs(t, err, &d, raw)
		require.Equal(t, want, [2]string{d.Code, d.Path}, raw)
	}

	shadow, neighbor := "env.who == 'leaf' && env.tier == 'root' && env.text == '${{ env.who }}'", "env.who == 'root'"
	root := `{"text":"${{ env.who }}","tier":"root","who":"root"}`
	items := []Item{{Name: "a", If: &shadow, Env: `{"who":"leaf"}`}, {Name: "b", If: &neighbor}}
	g, err := BindWith(items, 0, "", root)
	require.NoError(t, err)
	require.Equal(t, Ready, g.Programs[0].Evaluate(nil).Outcome)
	require.Equal(t, Ready, g.Programs[1].Evaluate(nil).Outcome)

	bare, err := BindWith([]Item{{Name: "a", If: &shadow}, items[1]}, 0, "", root)
	require.NoError(t, err)
	require.Equal(t, len(`,"env":`)+len(items[0].Env), g.WireBytes-bare.WireBytes)

	missing := "env.absent == ''"
	_, err = BindWith([]Item{{Name: "c", If: &missing}}, 0, "", root)
	var d *Diagnostic
	require.ErrorAs(t, err, &d)
	require.Equal(t, "unknown_env", d.Code)
}
