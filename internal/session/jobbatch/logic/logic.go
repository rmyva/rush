// Package logic implements the bounded P1 batch predicate language and the
// sibling dependency graph as a pure value component. It imports nothing
// from internal/session/jobbatch or any runtime package, performs no I/O,
// and exposes only detached values (design doc sections 3-5).
package logic

import (
	"fmt"
	"sort"
	"strings"
	"unicode/utf8"
)

// Resource ceilings (design §5); lower trusted intake limits win upstream.
const (
	MaxExpressionBytes  = 2048
	MaxTokens           = 256
	MaxASTNodes         = 128
	MaxDepth            = 16
	MaxItems            = 256
	MaxNeeds            = 32
	MaxEdges            = 1024
	MaxDefinitionBytes  = 256 << 10
	MaxIdentifierLength = 64
	logicVersion        = 1

	// ReasonAnswerMissing skips a gate that reads an answer nobody gave.
	ReasonAnswerMissing = "answer_missing"

	// maxEvalWork is the design's per-evaluation budget (§5): every visited
	// AST node and every UTF-8 byte inspected or compared is charged. The
	// later dynamic-data work dimensions (JSON decode, output/answer byte
	// inspection) are not yet available, so this counter currently covers
	// only statically reachable P1 work and stands as defense-in-depth
	// against hostile trees that bypass Compile's admission checks.
	maxEvalWork = 65536
)

// Diagnostic is the typed error every failure in this package returns.
type Diagnostic struct {
	Code    string // stable machine-readable family
	Path    string // item-relative field path, e.g. items[2].if
	Feature string // later-feature name, needs.x, or cycle witness
	Offset  int    // UTF-8 byte offset relative to the field (0 for graph errors)
}

func (e *Diagnostic) Error() string {
	return fmt.Sprintf("logic: %s at %s (byte %d) feature=%q", e.Code, e.Path, e.Offset, e.Feature)
}

func diag(code, path, feature string, off int) error {
	return &Diagnostic{Code: code, Path: path, Feature: feature, Offset: off}
}

// Kind is the static type of an expression value. Value is a typed literal
// or status value; only Bool is truthy anywhere in the evaluator.
type Kind uint8

const (
	Invalid Kind = iota
	Bool
	Int
	String
	Null
	Status
	JSON    // Decoded by fromJSON; never truthy.
	Unknown // A reference an open scope has not typed yet.
)

type Value struct {
	Kind   Kind
	Bool   bool
	Int    int64
	String string
	Box    any // The decoded value of a JSON Kind.
}

// StatusValue enumerates the six terminal sibling results.
type StatusValue string

const (
	Completed   StatusValue = "completed"
	Failed      StatusValue = "failed"
	TimedOut    StatusValue = "timed_out"
	Interrupted StatusValue = "interrupted"
	Cancelled   StatusValue = "cancelled"
	Skipped     StatusValue = "skipped"
)

// Item is one detached sibling definition. Later-phase fields are plain
// presence flags: Bind rejects each with its own typed availability
// diagnostic until its lane enables it. If is the raw predicate source.
type Item struct {
	Name string
	// Needs is a distinct direct-dependency name list. Nil means absent (no
	// dependency, no gate); design §2 makes a present `needs` a nonempty
	// array, so an explicitly empty (non-nil, len==0) slice is rejected by
	// Bind with a typed diagnostic instead of being silently normalized.
	Needs      []string
	If         *string
	Path       string
	Sequential bool
	Inputs     bool
	Exports    bool
	// Env is the leaf's canonical env, shadowing the root's by key.
	Env string
	// Outputs is the canonical declaration of what a success publishes.
	Outputs string
	// ExportsAnswer lets consumers read this item as answers.<Name>.
	ExportsAnswer bool
	// Family marks one row of a static matrix; rows share Name.
	Family *Family
}

// Edge is one normalized, deduplicated dependency edge.
type Edge struct {
	From, To int
	Kind     string
}

// Graph is the frozen, deterministic sibling graph produced by Bind.
type Graph struct {
	Items      []Item
	Edges      []Edge // sorted by (From, To, Kind), deduplicated
	Order      []int  // stable topological order, ordinal ties ascending
	Dependents [][]int
	Programs   []*Program // per item; nil means "no needs and no if" (no gate)
	Version    int
	// WireBytes is the exact versioned wire byte size Bind measured for the
	// submitted definitions; callers accumulate it per root against
	// MaxDefinitionBytes and pass the consumed total back as Bind's
	// cumulative argument on later appends.
	WireBytes int
}

// DependentsOf returns the direct consumers of item i in ascending order.
func (g *Graph) DependentsOf(i int) []int {
	if g == nil || i < 0 || i >= len(g.Dependents) {
		return nil
	}
	return append([]int(nil), g.Dependents[i]...)
}

// DirtyEdges is the deterministic dirty-edge index keyed by sibling source:
// normalized outgoing edges of source i, ascending by consumer index.
func (g *Graph) DirtyEdges(source int) []Edge {
	if g == nil {
		return nil
	}
	var out []Edge
	for _, e := range g.Edges {
		if e.From == source {
			out = append(out, e)
		}
	}
	return out
}

// DirtyClosure returns every transitive consumer reachable from sources,
// ascending and duplicate-free, independent of map iteration order. Invalid
// (negative or out-of-range) source indices are ignored, never indexed.
func (g *Graph) DirtyClosure(sources []int) []int {
	if g == nil {
		return nil
	}
	seen := map[int]bool{}
	queue := append([]int(nil), sources...)
	var out []int
	for len(queue) > 0 {
		v := queue[0]
		queue = queue[1:]
		if seen[v] {
			continue
		}
		seen[v] = true
		if v < 0 || v >= len(g.Dependents) {
			continue // malformed source index: ignore, never index Dependents
		}
		out = append(out, v)
		for _, w := range g.Dependents[v] {
			if w < 0 || w >= len(g.Dependents) || seen[w] {
				continue // corrupt/mutated child index: skip, never queue
			}
			queue = append(queue, w)
		}
	}
	out = append([]int(nil), out...)
	sort.Ints(out)
	return out
}

// Program is one compiled, statically checked predicate. A nil *Program is a
// valid "no gate" result (no needs and no if).
type Program struct {
	root      *ast
	needs     []string // direct needs only, in declaration order
	hasStatus bool
	implicit  bool // implicit success guard applies
	path      string
	source    string // original predicate source; empty for implicit guards

	answerRefs []string
	answers    map[string]string // Bound by WithAnswers.
	unreadable bool

	open      bool              // Compiled without its outer scope.
	published map[string]string // Bound by WithOutputs.
}

// AnswerRefs lists the producers the predicate reads as answers.<id>.
func (p *Program) AnswerRefs() []string {
	if p == nil {
		return nil
	}
	return append([]string(nil), p.answerRefs...)
}

// WithAnswers returns a copy evaluated against these answers. A read error
// makes the evaluation a decision error, never a missing answer.
func (p *Program) WithAnswers(answers map[string]string, readErr error) *Program {
	if p == nil || len(p.answerRefs) == 0 {
		return p
	}
	c := *p
	c.answers, c.unreadable = answers, readErr != nil
	return &c
}

// Outcome is the result of one evaluation against supplied statuses.
type Outcome uint8

// MatchesNeeds reports whether p's declared direct needs are exactly needs,
// same order and content, so a carried compiled Program cannot silently
// widen, drop or reorder its declared dependency set. A nil Program matches
// only an empty need list (the no-gate case).
func (p *Program) MatchesNeeds(needs []string) bool {
	if p == nil {
		return len(needs) == 0
	}
	if len(p.needs) != len(needs) {
		return false
	}
	for i := range needs {
		if p.needs[i] != needs[i] {
			return false
		}
	}
	return true
}

const (
	Pending Outcome = iota
	Ready
	Skip
	DecisionError
)

// Decision reports the outcome plus the typed skip/decision reason.
type Decision struct {
	Outcome Outcome
	Value   bool
	Reason  string // needs_pending, needs_not_successful, answer_missing, condition_false, condition_error
	Err     error
}

// Compile parses and statically checks one P1 predicate against direct
// needs. Unknown needs, later features, arity and type errors are static
// failures even inside operands a short-circuit would never visit.
func Compile(source, path string, needs []string) (*Program, error) {
	return compile(source, path, needs, scope{})
}

// compile resolves matrix.<axis>, inputs.<key> and declared outputs in sc.
func compile(source, path string, needs []string, sc scope) (*Program, error) {
	if len(source) > MaxExpressionBytes {
		return nil, diag("limit_expression_bytes", path, "", MaxExpressionBytes)
	}
	if !utf8.ValidString(source) {
		return nil, diag("invalid_utf8", path, "", 0)
	}
	if len(needs) > MaxNeeds {
		return nil, diag("limit_needs", path, "", 0)
	}
	// Every supplied need name must satisfy the 64-byte identifier rules
	// before it is hashed into the need set or copied into the Program: the
	// public Compile API must not accept, and Evaluate must not be able to
	// hash, unbounded or malformed keys for free.
	for _, n := range needs {
		if !validName(n) {
			return nil, diag("invalid_need_name", path, "needs."+n, 0)
		}
	}
	if isEmptyExpression(source) {
		return nil, diag("syntax_empty_expression", path, "", 0)
	}
	needSet := make(map[string]bool, len(needs))
	for _, n := range needs {
		needSet[n] = true
	}
	p := parser{src: source, path: path, needSet: needSet, scope: sc}
	p.next()
	root := p.parseOr(0)
	if p.err != nil {
		return nil, p.err
	}
	if p.tok.kind != tEOF {
		return nil, diag("syntax_trailing_expression", path, "", p.tok.off)
	}
	if p.tokens > MaxTokens {
		return nil, diag("limit_tokens", path, "", len(source))
	}
	if p.nodes > MaxASTNodes {
		return nil, diag("limit_ast_nodes", path, "", len(source))
	}
	if root == nil {
		return nil, diag("syntax_empty_expression", path, "", 0)
	}
	if !boolKind(root.kind) {
		return nil, diag("type_boolean_required", path, "", root.offset)
	}
	return &Program{root: root, needs: append([]string(nil), needs...), hasStatus: p.hasStatus, path: path, source: source, answerRefs: p.answerRefs, open: p.usedOpen}, nil
}

// Source returns the original, immutable predicate source when the program
// was compiled from an explicit if; implicit guards and nil report absent.
func (p *Program) Source() (string, bool) {
	if p == nil || p.source == "" {
		return "", false
	}
	return p.source, true
}

// isEmptyExpression reports whether source consists only of ASCII whitespace
// (space, tab, CR, LF — the only whitespace the lexer skips). Unicode
// whitespace such as NBSP is not empty here; it must flow to the lexer and
// surface as a typed syntax_token diagnostic.
func isEmptyExpression(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c != ' ' && c != '\t' && c != '\r' && c != '\n' {
			return false
		}
	}
	return true
}

// CompileGuard applies the implicit success rule (design §3): absent if with
// needs is success(); absent if without needs is no gate (nil, nil); present
// if without any status call is success() && (if); a status call anywhere in
// the AST means the expression is used exactly.
func CompileGuard(source *string, path string, needs []string) (*Program, error) {
	return CompileRowGuard(source, path, needs, nil)
}

// CompileRowGuard is CompileGuard for one matrix row, whose predicate may read
// its own matrix.<axis> values; family is nil for an ordinary leaf. Root inputs
// and producer outputs are not known to one leaf: a reference to them leaves
// the program open until Bind types it.
func CompileRowGuard(source *string, path string, needs []string, family *Family) (*Program, error) {
	sc := scope{open: true}
	if family != nil {
		sc.matrix = family.Values
	}
	return compileGuard(source, path, needs, sc)
}

func compileGuard(source *string, path string, needs []string, sc scope) (*Program, error) {
	// Enforce the needs ceiling even when source is nil (no expression to
	// route through Compile), so the implicit guard cannot bypass the limit.
	if len(needs) > MaxNeeds {
		return nil, diag("limit_needs", path, "", 0)
	}
	for _, n := range needs {
		if !validName(n) {
			return nil, diag("invalid_need_name", path, "needs."+n, 0)
		}
	}
	if source == nil {
		if len(needs) == 0 {
			return nil, nil
		}
		return &Program{needs: append([]string(nil), needs...), implicit: true, path: path}, nil
	}
	p, err := compile(*source, path, needs, sc)
	if err != nil {
		return nil, err
	}
	if len(needs) > 0 && !p.hasStatus {
		p.implicit = true
	}
	return p, nil
}

// definitionWirePrefix and the per-item shape below are this package's
// versioned internal wire encoding for the design's "compact UTF-8 JSON of
// the versioned logic definitions": fixed field order id, needs, if, seq
// (needs/if/seq omitted when absent) and canonical JSON escaping identical
// to encoding/json with HTML escaping disabled. UNVERIFIED against the
// design plan, which does not pin wire punctuation; this exact byte shape
// (definitionWireVersion) is the package's declared contract, enforced
// byte-exactly against a reference encoding/json Encoder in bind_test.go.
const (
	definitionWireVersion = 1
	definitionWirePrefix  = `{"v":1,"items":[`
	definitionWireSuffix  = `]}`
)

// jsonStrLen returns the exact byte length of s inside a JSON string under
// the canonical escaping above; the scan never allocates. st distinguishes
// an overlong string (wireTooLarge) from invalid UTF-8 (wireInvalidUTF8,
// which a reference encoder would silently replace).
func jsonStrLen(s string) (int, wireStatus) {
	if len(s) > MaxDefinitionBytes {
		return 0, wireTooLarge
	}
	if !utf8.ValidString(s) {
		return 0, wireInvalidUTF8
	}
	n := len(s) + 2 // closing quotes
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '"' || c == '\\' || c == '\n' || c == '\r' || c == '\t' ||
			c == '\b' || c == '\f':
			// encoding/json escapes each of these as a two-byte sequence
			// (\b and \f are spelled \\b and \\f, not \\u00xx).
			n++
		case c < 0x20:
			n += 5 // \u00xx
		}
	}
	n += 3 * (strings.Count(s, "\u2028") + strings.Count(s, "\u2029"))
	return n, wireOK
}

// wireStatus is the typed outcome of a definition wire measurement: ok,
// invalid UTF-8 input, or a size-ceiling failure.
type wireStatus uint8

const (
	wireOK wireStatus = iota
	wireInvalidUTF8
	wireTooLarge
)

// definitionDocBytes returns the exact byte length of the compact UTF-8
// JSON document for items under the versioned wire shape; every add is
// overflow-checked and nothing is allocated. On failure n stops growing and
// st carries the typed reason. The caller must cap every Needs length
// (<= MaxNeeds) before calling: this scan walks all caller-provided needs.
func definitionDocBytes(items []Item) (int, wireStatus) {
	var st wireStatus
	// No definitions submitted: nothing is charged against the byte budget,
	// not even the versioned envelope (0 bytes, wireOK).
	if len(items) == 0 {
		return 0, wireOK
	}
	// step accumulates x into n; a failure freezes n (already <= the
	// ceiling) and latches the first non-ok status.
	step := func(n, x int, s wireStatus) int {
		if s != wireOK {
			if st == wireOK {
				st = s
			}
			return n
		}
		if x < 0 || n > MaxDefinitionBytes-x {
			if st == wireOK {
				st = wireTooLarge
			}
			return n
		}
		return n + x
	}
	strStep := func(n int, s string) int {
		l, ls := jsonStrLen(s)
		return step(n, l, ls)
	}
	n := len(definitionWirePrefix) + len(definitionWireSuffix)
	for i := range items {
		it := items[i]
		if i > 0 { // comma between item objects in the items array
			n = step(n, len(","), wireOK)
		}
		n = step(n, len(`{"id":`), wireOK)
		n = strStep(n, it.Name)
		if len(it.Needs) > 0 {
			n = step(n, len(`,"needs":[`), wireOK)
			for k, need := range it.Needs {
				if k > 0 {
					n = step(n, len(","), wireOK)
				}
				n = strStep(n, need)
			}
			n = step(n, len("]"), wireOK)
		}
		if it.If != nil {
			n = step(n, len(`,"if":`), wireOK)
			n = strStep(n, *it.If)
		}
		if it.Sequential {
			n = step(n, len(`,"seq":true`), wireOK)
		}
		if it.Family != nil {
			n = step(n, len(`,"family":`)+len(it.Family.Encode()), wireOK)
		}
		if it.Outputs != "" {
			n = step(n, len(`,"outputs":`)+len(it.Outputs), wireOK)
		}
		if it.Env != "" {
			n = step(n, len(`,"env":`)+len(it.Env), wireOK)
		}
		n = step(n, len("}"), wireOK)
	}
	if st != wireOK {
		return 0, st
	}
	return n, wireOK
}
