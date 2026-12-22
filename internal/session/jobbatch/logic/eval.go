package logic

// Evaluator for compiled P1 predicates. Pure: it reads only the terminal
// status values supplied by the caller — no time, environment, or I/O — and
// every failure is a typed *Diagnostic. The work counter (§5) bounds
// evaluation even for trees assembled directly, bypassing Compile's static
// admission: every visited AST node, every byte compared or scanned, and
// every need-name lookup is charged against the evaluation's work budget
// (default maxEvalWork; tests may pass a tighter per-evaluation budget).

// ast is one node of the parsed expression tree. Produced only by the
// parser in parser.go; tests may also assemble trees directly to exercise
// the evaluator's hostile-input defenses.
type ast struct {
	op     string
	value  Value
	name   string
	args   []*ast
	offset int
	kind   Kind
	// optional marks a value that may be absent (null) at run time.
	optional bool
}

// maxEvalDepth hard-stops recursive evaluation of (possibly hostile,
// manually assembled) trees. depth is tracked in the evalctx so eval keeps
// its two-argument signature; exceeding the bound is a typed work-limit
// failure, charged like any other visit. The bound is no greater than
// MaxASTNodes, so it can never be the reason a compiled program fails and
// never forces a deeper Go stack than the AST itself can justify.
const maxEvalDepth = MaxASTNodes

// validStatus reports whether s names one of the six terminal sibling
// statuses. Static callers (parser literals) and dynamic callers (supplied
// status facts) share this single definition.
func validStatus(s string) bool {
	switch s {
	case "completed", "failed", "timed_out", "interrupted", "cancelled", "skipped":
		return true
	}
	return false
}

// terminal reports whether a supplied status value is a decided terminal
// result. Anything else — absent, empty, or unrecognized — is pending.
func terminal(s StatusValue) bool { return validStatus(string(s)) }

// evalctx carries one evaluation's inputs and its work budget. The statuses
// map is the only authority: the evaluator never infers state from anywhere
// else. budget is the per-evaluation work ceiling (see
// Program.EvaluateWithBudget); it must be positive. Tests may construct the
// context directly with just statuses.
type evalctx struct {
	statuses  map[string]StatusValue
	published map[string]string // Outputs of the needs that published any.
	answers   map[string]string
	path      string
	budget    int
	work      int
	depth     int
}

// charge bills n work units; false means the ceiling is exceeded.
func (c *evalctx) charge(n int) bool {
	c.work += n
	return c.work <= c.budget
}

// limitErr builds the typed work-limit diagnostic.
func (c *evalctx) limitErr() error {
	return diag("limit_eval_work", c.path, "", 0)
}

// Evaluate decides one gate against the supplied terminal statuses under the
// design's default per-evaluation work ceiling (maxEvalWork). A nil *Program
// is "no gate" and is always Ready.
func (p *Program) Evaluate(statuses map[string]StatusValue) Decision {
	return p.EvaluateWithBudget(statuses, maxEvalWork)
}

// EvaluateWithBudget is Evaluate with an explicit per-evaluation work
// budget: every visited AST node and every byte charged above is measured
// against budget instead of the default ceiling. A nonpositive budget is a
// typed DecisionError/condition_error before any evaluation happens. This
// is the bounded-work measure for the DECIDE lane; the production engine
// path keeps the default via Evaluate.
func (p *Program) EvaluateWithBudget(statuses map[string]StatusValue, budget int) Decision {
	if p == nil {
		return Decision{Outcome: Ready, Value: true}
	}
	if budget <= 0 {
		err := diag("limit_eval_work", p.path, "", 0)
		return Decision{Outcome: DecisionError, Reason: "condition_error", Err: err}
	}
	if len(p.needs) > MaxNeeds {
		// Defense-in-depth for directly assembled programs: every phase below
		// indexes only this validated, bounded set.
		err := diag("limit_needs", p.path, "", 0)
		return Decision{Outcome: DecisionError, Reason: "condition_error", Err: err}
	}
	// The evaluator sees only the program's declared direct needs: extra
	// keys in the supplied map are invisible to the pending phase, the
	// guard, and every call, so callers cannot smuggle facts past the gate.
	direct := make(map[string]StatusValue, len(p.needs))
	for _, n := range p.needs {
		direct[n] = statuses[n]
	}
	c := &evalctx{statuses: direct, published: p.published, path: p.path, budget: budget}
	// Phase 1: pending. Any direct need that is absent or nonterminal means
	// wait, before the guard or the predicate is looked at — an unstarted
	// need is a wait even when the if would statically evaluate false.
	for _, n := range p.needs {
		if !c.charge(len(n)) {
			err := c.limitErr()
			return Decision{Outcome: DecisionError, Reason: "condition_error", Err: err}
		}
		if !terminal(direct[n]) {
			return Decision{Outcome: Pending, Reason: "needs_pending"}
		}
	}
	// Phase 2: implicit success guard. When it applies, any need that did
	// not complete skips with needs_not_successful and the condition is
	// never evaluated.
	if p.implicit {
		for _, n := range p.needs {
			if !c.charge(len(n)) {
				err := c.limitErr()
				return Decision{Outcome: DecisionError, Reason: "condition_error", Err: err}
			}
			if direct[n] != Completed {
				return Decision{Outcome: Skip, Reason: "needs_not_successful"}
			}
		}
		if p.root == nil {
			return Decision{Outcome: Ready, Value: true}
		}
	}
	// Phase 3: the predicate. A nil root (needs-only implicit program that
	// passed the guard) is trivially ready.
	if p.root == nil {
		return Decision{Outcome: Ready, Value: true}
	}
	// An absent answer never reaches the predicate: != would read it as true.
	if p.unreadable {
		err := diag("condition_error", c.path, "answers", 0)
		return Decision{Outcome: DecisionError, Reason: "condition_error", Err: err}
	}
	for _, ref := range p.answerRefs {
		if _, ok := p.answers[ref]; !ok {
			return Decision{Outcome: Skip, Reason: ReasonAnswerMissing}
		}
	}
	c.answers = p.answers
	// An open program was never typed against its scope.
	if p.open {
		err := diag("condition_error", c.path, "", p.root.offset)
		return Decision{Outcome: DecisionError, Reason: "condition_error", Err: err}
	}
	v, err := eval(p.root, c)
	if err != nil {
		return Decision{Outcome: DecisionError, Reason: "condition_error", Err: err}
	}
	if v.Kind != Bool {
		err := diag("condition_error", c.path, "", p.root.offset)
		return Decision{Outcome: DecisionError, Reason: "condition_error", Err: err}
	}
	if !v.Bool {
		return Decision{Outcome: Skip, Reason: "condition_false"}
	}
	return Decision{Outcome: Ready, Value: true}
}

// eval evaluates one AST node to a Value. All dynamic failures — malformed
// or nil nodes, wrong shapes, budget exhaustion — are typed errors, never
// panics: hostile trees may bypass Compile entirely.
func eval(a *ast, c *evalctx) (Value, error) {
	if c == nil {
		return Value{}, diag("condition_error", "", "", 0)
	}
	if a == nil {
		return Value{}, diag("condition_error", c.path, "", 0)
	}
	if !c.charge(1) {
		return Value{}, c.limitErr()
	}
	// Recursion hard stop: a hostile tree can be arbitrarily deep, so the
	// goroutine stack is never trusted beyond maxEvalDepth frames.
	c.depth++
	if c.depth > maxEvalDepth {
		c.depth--
		return Value{}, c.limitErr()
	}
	defer func() { c.depth-- }()
	switch a.op {
	case "bool":
		if a.value.Kind != Bool {
			return Value{}, diag("condition_error", c.path, "", a.offset)
		}
		return a.value, nil
	case "int":
		if a.value.Kind != Int {
			return Value{}, diag("condition_error", c.path, "", a.offset)
		}
		return a.value, nil
	case "string":
		if a.value.Kind != String {
			return Value{}, diag("condition_error", c.path, "", a.offset)
		}
		// Bill the literal's bytes: they are the comparison bytes any ==
		// (or a skipped sibling's ==) can spend.
		if !c.charge(len(a.value.String)) {
			return Value{}, c.limitErr()
		}
		return a.value, nil
	case "null":
		if a.value.Kind != Null {
			return Value{}, diag("condition_error", c.path, "", a.offset)
		}
		return a.value, nil
	case "need":
		return evalNeed(a, c)
	case "output":
		return evalOutput(a, c)
	case "answer":
		v, ok := c.answers[a.name]
		if !ok || len(a.args) != 0 {
			return Value{}, diag("condition_error", c.path, "answers."+a.name, a.offset)
		}
		return Value{Kind: String, String: v}, nil // Billed by the comparison.
	case "!":
		if len(a.args) != 1 {
			return Value{}, diag("condition_error", c.path, "", a.offset)
		}
		v, err := eval(a.args[0], c)
		if err != nil {
			return Value{}, err
		}
		if v.Kind != Bool {
			return Value{}, diag("condition_error", c.path, "", a.offset)
		}
		return Value{Kind: Bool, Bool: !v.Bool}, nil
	case "&&", "||":
		return evalLogical(a, c)
	case "==", "!=":
		return evalEq(a, c)
	case "call":
		if isDataCall(a.name) {
			return evalData(a, c)
		}
		return evalCall(a, c)
	}
	return Value{}, diag("condition_error", c.path, "", a.offset)
}

// evalNeed resolves needs.<name>.result against the supplied statuses. The
// caller (Evaluate) has already decided pending for every direct need, so a
// miss here means a hostile or stale tree and is a typed dynamic error.
func evalNeed(a *ast, c *evalctx) (Value, error) {
	// needs.<name>.result is a leaf: any assembled children are hostile.
	if len(a.args) != 0 {
		return Value{}, diag("condition_error", c.path, "needs."+a.name, a.offset)
	}
	if a.name == "" {
		return Value{}, diag("condition_error", c.path, "", a.offset)
	}
	if !c.charge(len(a.name)) {
		return Value{}, c.limitErr()
	}
	st, ok := c.statuses[a.name]
	if !ok || !terminal(st) {
		return Value{}, diag("condition_error", c.path, "needs."+a.name, a.offset)
	}
	return Value{Kind: Status, String: string(st)}, nil
}

// evalLogical evaluates && / || left-to-right with short-circuit values.
// When the left operand decides, the right subtree is not evaluated but its
// nodes and literal bytes are still charged: the work ceiling must bound the
// whole consumed expression, including skipped branches, so a hostile tree
// cannot hide unbounded work behind a false conjunction.
func evalLogical(a *ast, c *evalctx) (Value, error) {
	if len(a.args) != 2 {
		return Value{}, diag("condition_error", c.path, "", a.offset)
	}
	lv, err := eval(a.args[0], c)
	if err != nil {
		return Value{}, err
	}
	if lv.Kind != Bool {
		return Value{}, diag("condition_error", c.path, "", a.offset)
	}
	// && with a false left (or || with a true left) short-circuits: the
	// skipped right subtree is charged but never evaluated and the left
	// boolean is the result. Any other left value falls through to the
	// right operand, whose boolean is the result.
	if (a.op == "&&" && !lv.Bool) || (a.op == "||" && lv.Bool) {
		if err := chargeWalk(a.args[1], c); err != nil {
			return Value{}, err
		}
		return Value{Kind: Bool, Bool: lv.Bool}, nil
	}
	rv, err := eval(a.args[1], c)
	if err != nil {
		return Value{}, err
	}
	if rv.Kind != Bool {
		return Value{}, diag("condition_error", c.path, "", a.offset)
	}
	return Value{Kind: Bool, Bool: rv.Bool}, nil
}

// chargeWalk bills node and literal-byte work for a subtree without
// evaluating it. Iterative, so arbitrarily deep (hostile) trees cannot
// overflow the goroutine stack.
func chargeWalk(a *ast, c *evalctx) error {
	stack := []*ast{a}
	for len(stack) > 0 {
		n := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if n == nil {
			continue
		}
		if !c.charge(1) {
			return c.limitErr()
		}
		if n.op == "string" {
			if !c.charge(len(n.value.String)) {
				return c.limitErr()
			}
		}
		// Bounded append: the queued backlog plus these children must both
		// fit in the remaining work budget, since every queued node is
		// charged at least 1 on a later pop (which also terminates self
		// cycles); refuse before allocating for them.
		if rem := c.budget - c.work; len(stack)+len(n.args) > rem {
			return c.limitErr()
		}
		stack = append(stack, n.args...)
	}
	return nil
}

// evalEq evaluates == / != over operands of compatible kinds. Status values
// compare only against string literals naming valid statuses (the parser
// permits Status vs String statically; re-checked here for hostile trees).
// Any other kind mismatch is a typed dynamic error.
func evalEq(a *ast, c *evalctx) (Value, error) {
	if len(a.args) != 2 {
		return Value{}, diag("condition_error", c.path, "", a.offset)
	}
	x, err := eval(a.args[0], c)
	if err != nil {
		return Value{}, err
	}
	y, err := eval(a.args[1], c)
	if err != nil {
		return Value{}, err
	}
	// JSON values compare structurally; an absent optional value equals only
	// null or another absent one.
	if x.Kind == JSON || y.Kind == JSON {
		l, lok := boxed(x)
		r, rok := boxed(y)
		if !lok || !rok {
			return Value{}, diag("condition_error", c.path, "", a.offset)
		}
		eq, err := equalBoxes(l, r, c)
		if err != nil {
			return Value{}, err
		}
		return Value{Kind: Bool, Bool: eq == (a.op == "==")}, nil
	}
	if (x.Kind == Null) != (y.Kind == Null) && (a.args[0].optional || a.args[1].optional) {
		return Value{Kind: Bool, Bool: a.op == "!="}, nil
	}
	if x.Kind == Status && y.Kind == String {
		if !validStatus(y.String) {
			return Value{}, diag("condition_error", c.path, "", a.offset)
		}
	} else if x.Kind == String && y.Kind == Status {
		if !validStatus(x.String) {
			return Value{}, diag("condition_error", c.path, "", a.offset)
		}
	} else if x.Kind == Invalid || y.Kind == Invalid || x.Kind != y.Kind {
		return Value{}, diag("condition_error", c.path, "", a.offset)
	}
	eq := false
	switch x.Kind {
	case Bool:
		eq = x.Bool == y.Bool
	case Int:
		eq = x.Int == y.Int
	case String, Status:
		// Bill every byte compared on both sides.
		if !c.charge(len(x.String) + len(y.String)) {
			return Value{}, c.limitErr()
		}
		eq = x.String == y.String
	case Null:
		eq = true
	default:
		return Value{}, diag("condition_error", c.path, "", a.offset)
	}
	if a.op == "!=" {
		eq = !eq
	}
	return Value{Kind: Bool, Bool: eq}, nil
}

// evalCall evaluates the four P1 status calls against the supplied statuses.
// success() is all-completed (vacuously true over an empty set); failure()
// is any failure-family result (failed, timed_out, interrupted), which
// coexists with cancelled; cancelled() is any cancelled; always() is true.
func evalCall(a *ast, c *evalctx) (Value, error) {
	if len(a.args) != 0 {
		return Value{}, diag("condition_error", c.path, "", a.offset)
	}
	var (
		allCompleted = true
		anyFailure   = false
		anyCancelled = false
		nonterminal  = ""
	)
	// Single pass: charge each key's bytes (billing stays exact regardless of
	// map order), fold the boolean result, and record the first nonterminal
	// status — a call over a nonterminal status cannot happen for compiled
	// programs (Evaluate decided pending first); hostile trees get a typed
	// error, charged in this same pass rather than an uncharged second scan.
	for k, st := range c.statuses {
		if !c.charge(len(k)) {
			return Value{}, c.limitErr()
		}
		if !terminal(st) && nonterminal == "" {
			nonterminal = k
		}
		if st != Completed {
			allCompleted = false
		}
		switch st {
		case Failed, TimedOut, Interrupted:
			anyFailure = true
		case Cancelled:
			anyCancelled = true
		}
	}
	if nonterminal != "" {
		return Value{}, diag("condition_error", c.path, "needs."+nonterminal, a.offset)
	}
	var b bool
	switch a.name {
	case "success":
		b = allCompleted
	case "failure":
		b = anyFailure
	case "cancelled":
		b = anyCancelled
	case "always":
		b = true
	default:
		return Value{}, diag("condition_error", c.path, a.name, a.offset)
	}
	return Value{Kind: Bool, Bool: b}, nil
}
