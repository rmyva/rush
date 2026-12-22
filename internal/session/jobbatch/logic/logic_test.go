package logic

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

func wantDiag(t *testing.T, err error, code, path string, off int) *Diagnostic {
	t.Helper()
	var d *Diagnostic
	if !errors.As(err, &d) {
		t.Fatalf("first assertion: expected *Diagnostic, got %T (%v)", err, err)
	}
	if d.Code != code || d.Path != path || (off >= 0 && d.Offset != off) {
		t.Fatalf("first assertion: want %s/%s/%d, got %s/%s/%d (%v)", code, path, off, d.Code, d.Path, d.Offset, err)
	}
	return d
}

func s(s string) *string { return &s }

// shape renders an AST in compact prefix form so precedence and
// associativity are asserted structurally, not only through truth values.
func shape(a *ast) string {
	if a == nil {
		return "?"
	}
	switch a.op {
	case "bool":
		if a.value.Bool {
			return "true"
		}
		return "false"
	case "int":
		return fmt.Sprintf("%d", a.value.Int)
	case "string":
		return "'" + a.value.String + "'"
	case "null":
		return "null"
	case "need":
		return "need(" + a.name + ")"
	}
	parts := make([]string, len(a.args))
	for i, arg := range a.args {
		parts[i] = shape(arg)
	}
	return a.op + "(" + strings.Join(parts, ",") + ")"
}

// L1 GrammarAST shape: precedence and associativity must be visible in the
// tree itself. No external oracle exists for these shapes, so they are
// UNVERIFIED beyond the hand-derived expected strings below.
func TestL1GrammarASTShape(t *testing.T) {
	cases := []struct {
		name, src, want, first string
	}{
		{"or-binds-looser-than-and", "false && true || true", "||(&&(false,true),true)", "&& must nest inside ||"},
		{"and-left-assoc", "true && false && false", "&&(&&(true,false),false)", "&& must fold left"},
		{"or-left-assoc", "true || false || false", "||(||(true,false),false)", "|| must fold left"},
		{"unary-before-equality", "!false == true", "==(!(false),true)", "! must bind tighter than =="},
		{"grouping-overrides", "!(false || false) && true", "&&(!(||(false,false)),true)", "parens must override precedence"},
		{"eq-of-status-and-literal", "needs.a.result == 'failed'", "==(need(a),'failed')", "status path and literal must be == operands"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, err := Compile(tc.src, "if", []string{"a"})
			if err != nil {
				t.Fatalf("first assertion (%s): compile: %v", tc.first, err)
			}
			if got := shape(p.root); got != tc.want {
				t.Fatalf("first assertion (%s): shape %s, want %s", tc.first, got, tc.want)
			}
		})
	}
}

// L1 GrammarAST: precedence, associativity, grouping, quoted text.
func TestL1GrammarPrecedenceAndAssociativity(t *testing.T) {
	cases := []struct {
		name, src, first string
		need             string
		status           StatusValue
		want             bool
	}{
		{"or-over-and", "false && true || true", "(false&&true)||true must be true", "p", Failed, true},
		{"wrong-precedence-differs", "true || false && false", "true||(false&&false) must be true", "", Completed, true},
		{"and-left-assoc", "true && false && false", "((true&&false)&&false) must be false", "", Completed, false},
		{"or-left-assoc", "true || false || false", "((true||false)||false) must be true", "", Completed, true},
		{"grouping", "!(false || false) && true", "grouped ! applies to disjunction", "", Completed, true},
		{"unary-before-equality", "!false == true", "(!false)==true must be true", "", Completed, true},
		{"quoted-call-is-text", "'always()' == 'always()'", "quoted always() is a string literal", "", Completed, true},
		{"status-literal", "needs.build.result == 'failed'", "status equals its quoted name", "build", Failed, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			needs := []string(nil)
			if tc.need != "" {
				needs = []string{tc.need}
			}
			p, err := Compile(tc.src, "items[1].if", needs)
			if err != nil {
				t.Fatalf("first assertion (%s): compile: %v", tc.first, err)
			}
			facts := map[string]StatusValue{}
			if tc.need != "" {
				facts[tc.need] = tc.status
			}
			got := p.Evaluate(facts)
			wantOut := Ready
			if !tc.want {
				wantOut = Skip
			}
			if got.Outcome != wantOut || got.Value != tc.want {
				t.Fatalf("first assertion (%s): got %#v, want %v/%v", tc.first, got, wantOut, tc.want)
			}
		})
	}
}

// RC mutation RC-V3/syntax: each malformed corpus entry asserts its typed
// diagnostic first (wantDiag on tc.bad) before accepting its valid neighbor.
// L1: malformed corpus must return typed errors without panicking; each has a
// valid neighbor that compiles.
func TestL1V3MalformedCorpusTypedNoPanic(t *testing.T) {
	cases := []struct {
		name, bad, code string
		off             int // -1 = don't assert offset
		good            string
	}{
		{"empty", "", "syntax_empty_expression", 0, "true"},
		{"whitespace-only", " \t\r\n ", "syntax_empty_expression", 0, "true"},
		{"lone-bang", "!", "syntax_expression", 1, "!true"},
		{"bang-at", "!@", "syntax_token", 1, "!true"},
		{"dangling-and", "true &&", "syntax_expression", 7, "true && false"},
		{"unclosed-paren", "(true", "syntax_paren", 5, "(true)"},
		{"lone-rparen", "true)", "syntax_trailing_expression", 4, "(true)"},
		{"float-literal", "1.0", "syntax_trailing_expression", 1, "1 == 1"},
		{"leading-zero", "01", "syntax_integer", 0, "0 == 0"},
		{"negative-leading-zero", "-01", "syntax_integer", 0, "-0 == 0"},
		{"int-overflow", "9223372036854775808", "integer_range", 0, "9223372036854775807 == 9223372036854775807"},
		{"bad-escape", `'\n' == 'x'`, "syntax_escape", 1, `'\\' == '\\'`},
		{"raw-control", "'raw\nx' == 'x'", "syntax_control", 4, "'raw x' == 'x'"},
		{"bad-token", "true @ false", "syntax_token", 5, "true == true"},
		{"chained-equality", "true == false == true", "syntax_chained_equality", 14, "true == false"},
		{"dynamic-index", "needs.a.result[0]", "syntax_trailing_expression", 14, "needs.a.result == 'completed'"},
		{"interpolation", "${{ true }}", "syntax_token", 0, "true"},
		{"trailing-comma-call", "always(,)", "syntax_expression", 7, "always()"},
		{"unclosed-string", "'abc", "syntax_string", 0, "'abc' == 'abc'"},
		{"invalid-utf8", "\xff\xfe", "invalid_utf8", 0, "true"},
		{"nbsp-unicode-whitespace", " == true", "syntax_token", 0, "true == true"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("panic on %q: %v", tc.bad, r)
				}
			}()
			_, err := Compile(tc.bad, "items[0].if", []string{"a"})
			wantDiag(t, err, tc.code, "items[0].if", tc.off)
			if _, gerr := Compile(tc.good, "items[0].if", []string{"a"}); gerr != nil {
				t.Fatalf("valid neighbor %q rejected: %v", tc.good, gerr)
			}
		})
	}
}

// RC mutation RC-V5/type-ref: first assertion of each case is wantDiag on the
// bad expression's typed diagnostic.
// V5: static type/ref errors reject even operands short-circuit would skip.
func TestV5StaticTypeAndReferenceErrors(t *testing.T) {
	cases := []struct {
		name, bad, code string
		good            string
	}{
		{"dead-int-operand", "false && 1", "type_boolean_required", "false && true"},
		{"dead-unknown-fn", "true || mystery()", "unknown_function", "true || always()"},
		{"int-string-equality", "'x' == true", "type_equality", "'x' == 'y'"},
		{"null-vs-bool", "null == true", "type_equality", "null == null"},
		{"null-vs-int", "null == 1", "type_equality", "1 == 1"},
		{"null-vs-string", "null == 'a'", "type_equality", "'a' == 'a'"},
		{"status-vs-bool", "needs.a.result == true", "type_status_literal", "needs.a.result == 'completed'"},
		{"unknown-status-literal", "needs.a.result == 'bogus'", "type_status_literal", "needs.a.result == 'skipped'"},
		{"unknown-need", "needs.other.result == 'completed'", "unknown_need", "needs.a.result == 'completed'"},
		{"needs-outputs-later-feature", "needs.a.outputs.key == 'x'", "not_yet_available", "needs.a.result == 'completed'"},
		{"needs-exports-later-feature", "needs.a.exports.key == 'x'", "not_yet_available", "needs.a.result == 'completed'"},
		{"needs-unknown-property", "needs.a.bogus == 'x'", "syntax_property", "needs.a.result == 'completed'"},
		{"unknown-context-namespace", "widget.x == 1", "unknown_context", "true"},
		{"unknown-function-still-typed", "mystery(1)", "unknown_function", "always()"},
		{"arity", "success(1)", "type_arity", "success()"},
		{"not-of-int", "!1", "type_boolean_required", "!true"},
		{"and-of-string", "'a' && true", "type_boolean_required", "true && true"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Compile(tc.bad, "if", []string{"a"})
			d := wantDiag(t, err, tc.code, "if", -1)
			switch tc.code {
			case "not_yet_available":
				// The export-alias namespace in the grammar is `outputs` (design
				// P5: consumers read needs.x.outputs.k; `exports` is the producer
				// field, later). Both alias paths therefore label `outputs`.
				if want := map[string]string{"needs-outputs-later-feature": "outputs", "needs-exports-later-feature": "outputs"}[tc.name]; want != "" && d.Feature != want {
					t.Fatalf("first assertion: feature %q, want %q", d.Feature, want)
				}
			case "unknown_context":
				if d.Feature != "widget" {
					t.Fatalf("first assertion: feature %q, want widget", d.Feature)
				}
			}
			if _, gerr := Compile(tc.good, "if", []string{"a"}); gerr != nil {
				t.Fatalf("valid neighbor %q rejected: %v", tc.good, gerr)
			}
		})
	}
	// Operator offsets must survive arbitrary whitespace between operands:
	// the diagnostic points at the operator's own byte, not next-token minus 2.
	t.Run("logical-operator-offsets-with-whitespace", func(t *testing.T) {
		for _, tc := range []struct {
			src string
			off int
		}{
			{"true  && 1", 6}, {"true  || 1", 6}, {"true &&      1", 5}, {"true ||      1", 5},
		} {
			_, err := Compile(tc.src, "if", nil)
			wantDiag(t, err, "type_boolean_required", "if", tc.off)
		}
	})
	// Nested primaries (parenthesized expressions) must carry the enclosing
	// recursion depth so the MaxDepth ceiling applies to legal nesting too.
	// Depth boundary: `(` nested k times around a legal `true` leaf. Every
	// status function is zero-arity, so call nesting is never a legal depth
	// probe; nested parenthesized bools are. Every k <= MaxDepth parses
	// cleanly and must be ACCEPTED; k == MaxDepth+1 fails from the
	// limit_depth guard inside the innermost descent (analytically: the
	// k-th `(` opens at depth k-1 and its contents descend to depth k).
	t.Run("nested-primary-depth-limit", func(t *testing.T) {
		for _, k := range []int{MaxDepth - 1, MaxDepth, MaxDepth + 1} {
			src := strings.Repeat("(", k) + "true" + strings.Repeat(")", k)
			_, err := Compile(src, "if", nil)
			if k <= MaxDepth {
				if err != nil {
					t.Fatalf("first assertion: legal nesting depth %d rejected: %v", k, err)
				}
			} else {
				wantDiag(t, err, "limit_depth", "if", -1)
			}
		}
	})
}

// RC mutation RC-V8/later-feature: first assertion is wantDiag's
// not_yet_available, then the feature label check.
// V8/V9/V7: each later feature gets its own typed availability label.
func TestV5LaterFeaturesDistinctTypedAvailability(t *testing.T) {
	cases := []struct {
		src, feature string
	}{
		{"answers.review[1].text == 'approve'", "answers"},
		{"contains('abc','b')", "contains"},
		{"startsWith('abc','a')", "startsWith"},
		{"fromJSON('true') == true", "fromJSON"},
		{"matrix.axis == 1", "matrix"},
		{"matrix_bind.limit == 1", "matrix_bind"},
		{"env.target == 'staging'", "env"},
		{"outputs.kind == 'skill'", "outputs"},
		{"exports.kind == 'skill'", "exports"}, // the label follows the spelling; the design pins neither
		{"inputs.publish == true", "inputs"},
	}
	for _, tc := range cases {
		t.Run(tc.feature, func(t *testing.T) {
			_, err := Compile(tc.src, "if", nil)
			d := wantDiag(t, err, "not_yet_available", "if", -1)
			if d.Feature != tc.feature {
				t.Fatalf("first assertion: want feature %q, got %q", tc.feature, d.Feature)
			}
			if _, gerr := Compile("needs.a.result == 'completed'", "if", []string{"a"}); gerr != nil {
				t.Fatalf("valid neighbor rejected: %v", gerr)
			}
		})
	}
	for _, f := range []struct{ name, field, feature string }{
		{"timeout", "timeout", "timeout"},
		{"matrix", "matrix", "matrix"},
		{"bind", "matrix_bind", "matrix_bind"},
		{"env", "env", "env"},
		{"inputs", "inputs", "inputs"},
		{"outputs", "outputs", "outputs"},
		{"exports", "exports", "outputs"}, // presence feature is outputs; path stays .exports
	} {
		t.Run("field-"+f.name, func(t *testing.T) {
			it := Item{Name: "x", Path: "items[0]"}
			switch f.field {
			case "timeout":
				it.Timeout = true
			case "matrix":
				it.Matrix = true
			case "matrix_bind":
				it.MatrixBind = true
			case "env":
				it.Env = true
			case "inputs":
				it.Inputs = true
			case "outputs":
				it.Outputs = true
			case "exports":
				it.Exports = true
			}
			_, err := Bind([]Item{it}, 0)
			d := wantDiag(t, err, "not_yet_available", "items[0]."+f.field, 0)
			if d.Feature != f.feature {
				t.Fatalf("first assertion: want feature %q, got %q", f.feature, d.Feature)
			}
			if _, gerr := Bind([]Item{{Name: "x"}}, 0); gerr != nil {
				t.Fatalf("valid neighbor rejected: %v", gerr)
			}
		})
	}
}

// L3 DefaultGuardAST: the implicit success rule keyed on AST status calls.
// RC mutation (family: RC-L3 default-guard detection): dropping the
// hasStatus scan or inverting the default/override rule — first assertion:
// dead-status-call-counts (false && always() on a failed need) must be
// Skip/condition_false, not Skip/needs_not_successful.
func TestL3DefaultGuardAST(t *testing.T) {
	cases := []struct {
		name, first string
		src         *string
		need        string
		status      StatusValue
		out         Outcome
		reason      string
	}{
		{"no-needs-no-if-no-gate", "nil program must be Ready", nil, "", "", Ready, ""},
		{"needs-absent-if-guard", "implicit guard on failed need skips", nil, "a", Failed, Skip, "needs_not_successful"},
		{"needs-absent-if-success", "implicit guard on completed need is ready", nil, "a", Completed, Ready, ""},
		{"id-only-never-gated", "needs-less program stays ready", nil, "", "", Ready, ""},
		{"plain-if-under-guard", "status-free if keeps implicit guard", s("true"), "a", Failed, Skip, "needs_not_successful"},
		{"status-if-exact", "failure() replaces the implicit guard", s("failure()"), "a", Failed, Ready, ""},
		{"always-if-exact", "always() runs on failed producer", s("always()"), "a", Failed, Ready, ""},
		{"nested-status-call", "!cancelled() is a status expression", s("!cancelled()"), "a", Cancelled, Skip, "condition_false"},
		{"text-resembling-call", "quoted always() is not a status call", s("'always()' == 'always()'"), "a", Failed, Skip, "needs_not_successful"},
		{"dead-status-call-counts", "false && always() still disables guard", s("false && always()"), "a", Failed, Skip, "condition_false"},
		{"condition-false-completed-need", "all needs completed but if is false: condition_false", s("false"), "a", Completed, Skip, "condition_false"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			needs := []string(nil)
			if tc.need != "" {
				needs = []string{tc.need}
			}
			p, err := CompileGuard(tc.src, "if", needs)
			if err != nil {
				t.Fatalf("first assertion (%s): compile: %v", tc.first, err)
			}
			facts := map[string]StatusValue{}
			if tc.need != "" {
				facts[tc.need] = tc.status
			}
			d := p.Evaluate(facts)
			if d.Outcome != tc.out || d.Reason != tc.reason {
				t.Fatalf("first assertion (%s): got %#v, want %v/%s", tc.first, d, tc.out, tc.reason)
			}
		})
	}
	// The evaluator sees only the program's declared direct needs: a
	// no-needs program ignores unrelated facts entirely — a failed ghost
	// must not make failure() true, and a nonterminal ghost must not block
	// always(). Failure and cancellation stay independent (a mixed fact set
	// changes only the call's own family, never the other's result).
	t.Run("no-needs-ignores-unrelated-facts", func(t *testing.T) {
		f, err := CompileGuard(s("failure()"), "if", nil)
		if err != nil {
			t.Fatalf("first assertion: compile: %v", err)
		}
		if d := f.Evaluate(map[string]StatusValue{"ghost": Failed}); d.Outcome != Skip || d.Reason != "condition_false" {
			t.Fatalf("first assertion: failure() saw unrelated Failed fact: got %#v, want Skip/condition_false", d)
		}
		a, err := CompileGuard(s("always()"), "if", nil)
		if err != nil {
			t.Fatalf("first assertion: compile: %v", err)
		}
		if d := a.Evaluate(map[string]StatusValue{"ghost": StatusValue("")}); d.Outcome != Ready || !d.Value {
			t.Fatalf("first assertion: always() blocked by unrelated nonterminal: got %#v, want Ready/true", d)
		}
	})
}

// Typed operator plumbing: chained &&/||/== must compile and evaluate with
// the left operand's static type retained through the operator node.
func TestTypedOperatorCompileAndEvaluate(t *testing.T) {
	ok := []struct {
		name, src string
		needs     []string
		facts     map[string]StatusValue
		want      bool
	}{
		{"and-chain", "true && !false && true", nil, nil, true},
		{"or-chain", "false || false || true", nil, nil, true},
		{"or-chain-false", "false || false", nil, nil, false},
		{"and-or-mixed", "true && (false || true)", nil, nil, true},
		{"int-equality", "3 == 3 && 1 != 2", nil, nil, true},
		{"null-null-equality", "null == null", nil, nil, true},
		{"null-null-inequality", "null != null", nil, nil, false},
		{"status-literal-true", "needs.a.result == 'failed' || needs.a.result == 'skipped'", []string{"a"}, map[string]StatusValue{"a": Failed}, true},
		{"status-literal-false", "needs.a.result == 'completed'", []string{"a"}, map[string]StatusValue{"a": Cancelled}, false},
	}
	for _, tc := range ok {
		t.Run(tc.name, func(t *testing.T) {
			p, err := Compile(tc.src, "if", tc.needs)
			if err != nil {
				t.Fatalf("first assertion (%s): valid expression rejected: %v", tc.src, err)
			}
			got := p.Evaluate(tc.facts)
			if got.Value != tc.want {
				t.Fatalf("first assertion (%s): got %v, want %v", tc.src, got.Value, tc.want)
			}
		})
	}
	for _, tc := range []struct {
		name, src, code string
	}{
		{"invalid-and-kind", "'a' && true", "type_boolean_required"},
		{"invalid-or-kind", "true || 2", "type_boolean_required"},
		{"invalid-eq-kind", "null == 1", "type_equality"},
		{"invalid-ne-kind", "'x' != 3", "type_equality"},
		{"invalid-status-literal", "needs.a.result == 'nope'", "type_status_literal"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Compile(tc.src, "if", []string{"a"})
			wantDiag(t, err, tc.code, "if", -1)
		})
	}
}

// Pending must be decided before any condition is evaluated: an unstarted
// need is a wait even when the if would statically evaluate false.
func TestEvaluatePendingPrecedesConditionFalse(t *testing.T) {
	p, err := CompileGuard(s("false"), "if", []string{"a"})
	if err != nil {
		t.Fatalf("first assertion: compile: %v", err)
	}
	for _, facts := range []map[string]StatusValue{nil, {"a": ""}, {"other": Completed}} {
		d := p.Evaluate(facts)
		if d.Outcome != Pending || d.Reason != "needs_pending" {
			t.Fatalf("first assertion: facts %v: got %#v, want Pending/needs_pending", facts, d)
		}
	}
}

// Bounded evaluation: the 65536-work-unit counter must reject hostile work
// beyond the ceiling even for trees assembled directly, bypassing Compile's
// static admission. Design's later dynamic-data dimensions are not yet
// available, so a maximal legal P1 expression must also stay in budget.
func TestEvaluateWorkBounded(t *testing.T) {
	t.Run("maximal-legal-expression-in-budget", func(t *testing.T) {
		src := "true" + strings.Repeat(" ", MaxExpressionBytes-len("true"))
		p, err := Compile(src, "if", nil)
		if err != nil {
			t.Fatalf("first assertion: maximal expression rejected: %v", err)
		}
		if d := p.Evaluate(nil); d.Outcome != Ready || !d.Value {
			t.Fatalf("first assertion: got %#v, want Ready/true", d)
		}
	})
	t.Run("hostile-tree-overruns-work-ceiling", func(t *testing.T) {
		// BALANCED && tree of 512 literal-equality leaves (~128-byte strings
		// per side): depth ~9, far below maxEvalDepth, so the failure comes
		// from the WORK counter, not the depth guard. Total charged work =
		// 1023 nodes + 512x256 compared/scanned string bytes > 65536, so
		// the ceiling fires while the tree stays a few MB at most.
		lit := func(b byte) *ast {
			return &ast{op: "string", kind: String, value: Value{Kind: String, String: strings.Repeat(string(b), 128)}}
		}
		leaf := func() *ast {
			return &ast{op: "==", kind: Bool, args: []*ast{lit('a'), lit('b')}}
		}
		layer := make([]*ast, 512)
		for i := range layer {
			layer[i] = leaf()
		}
		for len(layer) > 1 {
			next := make([]*ast, 0, len(layer)/2)
			for i := 0; i+1 < len(layer); i += 2 {
				next = append(next, &ast{op: "&&", kind: Bool, args: []*ast{layer[i], layer[i+1]}})
			}
			layer = next
		}
		c := evalctx{statuses: map[string]StatusValue{}, budget: maxEvalWork}
		_, err := eval(layer[0], &c)
		var d *Diagnostic
		if !errors.As(err, &d) || d.Code != "limit_eval_work" {
			t.Fatalf("first assertion: work ceiling not enforced, err=%v", err)
		}
	})
	t.Run("nonpositive-budget-typed-error", func(t *testing.T) {
		// A nonpositive budget must be a typed DecisionError with reason
		// condition_error and code limit_eval_work, before any evaluation.
		p, err := CompileGuard(s("true"), "if", []string{"a"})
		if err != nil {
			t.Fatal(err)
		}
		for _, budget := range []int{0, -1} {
			d := p.EvaluateWithBudget(map[string]StatusValue{"a": Completed}, budget)
			var diag *Diagnostic
			if d.Outcome != DecisionError || d.Reason != "condition_error" ||
				!errors.As(d.Err, &diag) || diag.Code != "limit_eval_work" {
				t.Fatalf("first assertion: budget %d: got %#v, want DecisionError/condition_error/limit_eval_work", budget, d)
			}
		}
	})
}

// L2 EvalValues: every terminal status over the four calls and operators.
func TestL2EvalStatusProductOperators(t *testing.T) {
	all := []StatusValue{Completed, Failed, TimedOut, Interrupted, Cancelled, Skipped}
	for _, st := range all {
		t.Run("call-"+string(st), func(t *testing.T) {
			for name, want := range map[string]bool{
				"success()":   st == Completed,
				"failure()":   st == Failed || st == TimedOut || st == Interrupted,
				"cancelled()": st == Cancelled,
				"always()":    true,
			} {
				p, err := CompileGuard(s(name), "if", []string{"a"})
				if err != nil {
					t.Fatal(err)
				}
				got := p.Evaluate(map[string]StatusValue{"a": st})
				if got.Value != want {
					t.Fatalf("first assertion: %s on %s: got %v want %v", name, st, got.Value, want)
				}
			}
		})
	}
	t.Run("operator-skipped", func(t *testing.T) {
		p, err := Compile("needs.a.result == 'skipped'", "if", []string{"a"})
		if err != nil {
			t.Fatal(err)
		}
		if got := p.Evaluate(map[string]StatusValue{"a": Skipped}); !got.Value {
			t.Fatal("first assertion: skipped must equal its literal")
		}
	})
	t.Run("operator-unstarted-pending", func(t *testing.T) {
		p, err := CompileGuard(nil, "if", []string{"a"})
		if err != nil {
			t.Fatal(err)
		}
		d := p.Evaluate(map[string]StatusValue{})
		if d.Outcome != Pending || d.Reason != "needs_pending" {
			t.Fatalf("first assertion: got %#v, want Pending/needs_pending", d)
		}
	})
	t.Run("status-equality-truth-table", func(t *testing.T) {
		all := []StatusValue{Completed, Failed, TimedOut, Interrupted, Cancelled, Skipped}
		for _, st := range all {
			for _, op := range []string{"==", "!="} {
				src := "needs.a.result " + op + " '" + string(st) + "'"
				p, err := Compile(src, "if", []string{"a"})
				if err != nil {
					t.Fatalf("first assertion: %q rejected: %v", src, err)
				}
				for _, fact := range all {
					want := (fact == st) == (op == "==")
					got := p.Evaluate(map[string]StatusValue{"a": fact})
					if got.Value != want {
						t.Fatalf("first assertion: %q on %s: got %v want %v", src, fact, got.Value, want)
					}
				}
			}
		}
	})
	// The implicit guard's skipped and unstarted neighbors, side by side:
	// a skipped need skips with needs_not_successful; an unstarted one waits
	// with needs_pending.
	t.Run("implicit-guard-skipped-vs-unstarted", func(t *testing.T) {
		p, err := CompileGuard(nil, "if", []string{"a"})
		if err != nil {
			t.Fatal(err)
		}
		if d := p.Evaluate(map[string]StatusValue{"a": Skipped}); d.Outcome != Skip || d.Reason != "needs_not_successful" {
			t.Fatalf("first assertion: skipped need: got %#v, want Skip/needs_not_successful", d)
		}
		if d := p.Evaluate(map[string]StatusValue{}); d.Outcome != Pending || d.Reason != "needs_pending" {
			t.Fatalf("first assertion: unstarted need: got %#v, want Pending/needs_pending", d)
		}
	})
	t.Run("int-equality", func(t *testing.T) {
		if _, err := Compile("-0 == 0", "if", nil); err != nil {
			t.Fatalf("first assertion: legal -0 rejected: %v", err)
		}
	})
	t.Run("empty-needs-set", func(t *testing.T) {
		p, err := Compile("success() && always()", "if", nil)
		if err != nil {
			t.Fatal(err)
		}
		if got := p.Evaluate(nil); !got.Value {
			t.Fatal("first assertion: empty set gives T/T")
		}
	})
}

// B1 expression dimensions at limit-1/limit/limit+1.
func TestB1ExpressionBoundaries(t *testing.T) {
	t.Run("bytes", func(t *testing.T) {
		for _, n := range []int{MaxExpressionBytes - 1, MaxExpressionBytes, MaxExpressionBytes + 1} {
			src := strings.Repeat(" ", n-len("true")) + "true"
			_, err := Compile(src, "if", nil)
			if want := n > MaxExpressionBytes; (err != nil) != want {
				t.Fatalf("first assertion: bytes=%d err=%v want=%v", n, err, want)
			}
		}
	})
	t.Run("tokens", func(t *testing.T) {
		// Exact token counts that stay under the AST ceiling (MaxASTNodes=128)
		// and depth ceiling (MaxDepth=16), unlike a flat || chain of 256
		// literals (255 AST nodes, which trips limit_ast_nodes first).
		// Base: 64 bool terms joined by && = 64+63 = 127 tokens and 127 AST
		// nodes. Parenthesizing each leaf adds 2 tokens per pair but zero AST
		// nodes (primary returns the inner node directly), so wrapping all 64
		// leaves gives 127+128 = 255 tokens, 127 nodes, depth 2. Prepending !
		// before one leaf adds 1 token and 1 node: 256 tokens, 128 nodes.
		// Double-wrapping one leaf adds 2 more tokens with no extra nodes:
		// 257 tokens, 127 nodes.
		leaf := strings.Repeat("(true)&&", 63) + "(true)"
		tok255 := leaf
		tok256 := "!(true)&&" + strings.Repeat("(true)&&", 62) + "(true)"
		tok257 := strings.Repeat("(true)&&", 62) + "((true))&&(true)"
		for _, tc := range []struct {
			name, src string
			over      bool
		}{
			{"limit-1", tok255, false},
			{"limit", tok256, false},
			{"limit+1", tok257, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, err := Compile(tc.src, "if", nil)
				if tc.over {
					wantDiag(t, err, "limit_tokens", "if", -1)
					return
				}
				// Success here also proves the AST stayed <= 128 and depth <= 16.
				if err != nil {
					t.Fatalf("first assertion: %s rejected: %v", tc.name, err)
				}
			})
		}
	})
	t.Run("ast-nodes", func(t *testing.T) {
		// Exact AST node counts without tripping the depth ceiling: m literals
		// joined by && give 2m-1 nodes (odd); one leading ! on the first
		// literal adds one node, giving 2m nodes (even).
		build := func(n int) string {
			if n%2 == 1 {
				return strings.Repeat("true&&", (n+1)/2-1) + "true"
			}
			return "!true&&" + strings.Repeat("true&&", n/2-2) + "true"
		}
		for _, n := range []int{MaxASTNodes - 1, MaxASTNodes, MaxASTNodes + 1} {
			_, err := Compile(build(n), "if", nil)
			if want := n > MaxASTNodes; (err != nil) != want {
				t.Fatalf("first assertion: nodes=%d err=%v want=%v", n, err, want)
			}
		}
	})
	t.Run("depth", func(t *testing.T) {
		for _, d := range []int{MaxDepth - 1, MaxDepth, MaxDepth + 1} {
			src := strings.Repeat("(", d) + "true" + strings.Repeat(")", d)
			_, err := Compile(src, "if", nil)
			if want := d > MaxDepth; (err != nil) != want {
				t.Fatalf("first assertion: depth=%d err=%v want=%v", d, err, want)
			}
		}
	})
	t.Run("needs", func(t *testing.T) {
		for _, n := range []int{MaxNeeds - 1, MaxNeeds, MaxNeeds + 1} {
			needs := make([]string, n)
			for i := range needs {
				needs[i] = fmt.Sprintf("n%d", i)
			}
			_, err := Compile("true", "if", needs)
			if want := n > MaxNeeds; (err != nil) != want {
				t.Fatalf("first assertion: needs=%d err=%v want=%v", n, err, want)
			}
			// CompileGuard must enforce the same ceiling with and without an
			// expression; source==nil never reaches Compile, so it needs its
			// own upfront check.
			for _, src := range []*string{nil, s("true")} {
				_, err := CompileGuard(src, "if", needs)
				if want := n > MaxNeeds; (err != nil) != want {
					t.Fatalf("first assertion: guard needs=%d src==nil=%v err=%v want=%v", n, src == nil, err, want)
				} else if err != nil {
					wantDiag(t, err, "limit_needs", "if", -1)
				}
			}
		}
	})
	// items/edges/definition-bytes boundaries live in bind_test.go where the
	// graph API owns those dimensions.
}
