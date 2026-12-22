package logic

import (
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Parser for the P1 predicate grammar: tokenizer, recursive-descent
// parser, and static type checks. See logic.go for the type and graph
// model. All failures are typed *Diagnostic values.

// tokKind is a predicate-grammar token kind.
type tokKind uint8

const (
	tEOF tokKind = iota
	tIdent
	tInt
	tString
	tTrue
	tFalse
	tNull
	tLParen
	tRParen
	tLBracket
	tRBracket
	tDot
	tComma
	tNot
	tEq
	tNe
	tAnd
	tOr
)

type token struct {
	kind tokKind
	text string
	off  int
}

type parser struct {
	src, path               string
	i, tokens, nodes, depth int
	fuel                    int
	tok                     token
	err                     error
	needSet                 map[string]bool
	scope
	usedOpen, hasStatus bool
	answerRefs          []string // Distinct producers read as answers.<id>.
}

func isSpace(c byte) bool  { return c == ' ' || c == '\t' || c == '\r' || c == '\n' }
func isLetter(c byte) bool { return c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c == '_' }
func isDigit(c byte) bool  { return c >= '0' && c <= '9' }

func (p *parser) take(c byte) bool {
	if p.i < len(p.src) && p.src[p.i] == c {
		p.i++
		return true
	}
	return false
}

func (p *parser) fail(off int, code string) {
	if p.err == nil {
		p.err = diag(code, p.path, "", off)
	}
}

func (p *parser) next() {
	if p.err != nil {
		return
	}
	for p.i < len(p.src) && isSpace(p.src[p.i]) {
		p.i++
	}
	start := p.i
	if start >= len(p.src) {
		p.tok = token{kind: tEOF, off: start}
		return
	}
	c := p.src[p.i]
	p.i++
	simple := map[byte]tokKind{'(': tLParen, ')': tRParen, '[': tLBracket, ']': tRBracket, '.': tDot, ',': tComma}
	if k, ok := simple[c]; ok {
		p.tok = token{k, string(c), start}
	} else {
		switch c {
		case '!':
			if p.take('=') {
				p.tok = token{tNe, "!=", start}
			} else {
				p.tok = token{tNot, "!", start}
			}
		case '=':
			if p.take('=') {
				p.tok = token{tEq, "==", start}
			} else {
				p.fail(start, "syntax_token")
			}
		case '&':
			if p.take('&') {
				p.tok = token{tAnd, "&&", start}
			} else {
				p.fail(start, "syntax_token")
			}
		case '|':
			if p.take('|') {
				p.tok = token{tOr, "||", start}
			} else {
				p.fail(start, "syntax_token")
			}
		case '\'':
			p.lexString(start)
		default:
			p.lexWord(start, c)
		}
	}
	p.tokens++
	if p.tokens > MaxTokens && p.err == nil {
		p.err = diag("limit_tokens", p.path, "", start)
	}
}

func (p *parser) lexString(start int) {
	var b strings.Builder
	closed := false
	for p.i < len(p.src) {
		x := p.src[p.i]
		p.i++
		if x == '\'' {
			closed = true
			break
		}
		if x == '\\' {
			if p.i >= len(p.src) {
				break
			}
			y := p.src[p.i]
			p.i++
			if y != '\\' && y != '\'' {
				p.fail(p.i-2, "syntax_escape")
				return
			}
			b.WriteByte(y)
			continue
		}
		if x < 0x20 {
			p.fail(p.i-1, "syntax_control")
			return
		}
		b.WriteByte(x)
	}
	if !closed {
		p.fail(start, "syntax_string")
		return
	}
	if !utf8.ValidString(b.String()) {
		p.fail(start, "invalid_utf8")
		return
	}
	p.tok = token{tString, b.String(), start}
}

func (p *parser) lexWord(start int, c byte) {
	if isLetter(c) {
		for p.i < len(p.src) && (isLetter(p.src[p.i]) || isDigit(p.src[p.i])) {
			p.i++
		}
		s := p.src[start:p.i]
		if len(s) > MaxIdentifierLength {
			p.fail(start, "name_length")
			return
		}
		k := tIdent
		switch s {
		case "true":
			k = tTrue
		case "false":
			k = tFalse
		case "null":
			k = tNull
		}
		p.tok = token{k, s, start}
		return
	}
	if isDigit(c) || c == '-' {
		for p.i < len(p.src) && isDigit(p.src[p.i]) {
			p.i++
		}
		s := p.src[start:p.i]
		body := strings.TrimPrefix(s, "-")
		if body == "" || (len(body) > 1 && body[0] == '0') {
			p.fail(start, "syntax_integer")
			return
		}
		if _, err := strconv.ParseInt(s, 10, 64); err != nil {
			p.fail(start, "integer_range")
			return
		}
		p.tok = token{tInt, s, start}
		return
	}
	p.fail(start, "syntax_token")
}

// spendFuel bounds every parser control-flow step (loop iterations and
// recursive-descent function entries) so termination is structural even if a
// future edit forgets an error check.
//
// The cap must count parser *stages*, not just consumed tokens/nodes: each
// consumed token can cost several fuel units before it is spent once. In the
// worst case a single token is touched by every recursive-descent level of
// the descent chain (expr -> or -> and -> comparison -> additive -> unary ->
// primary, plus postfix loops) before it is consumed: bounded by MaxDepth
// (16) enter/spend calls per token, plus a bounded number of loop-iteration
// spends per node. With the design ceilings of MaxTokens (256) tokens,
// MaxASTNodes (128) nodes and MaxDepth (16) recursion levels, the total
// number of stages is safely below 12*MaxTokens + 4*MaxASTNodes + MaxDepth
// (12*256+4*128+16 = 3632), leaving generous headroom for boundary fixtures
// such as a 255/256-token expression with 64 terms (which can consume well
// over 400 fuel units under the per-stage accounting). The cap is small and
// finite, and the expression cannot overflow at these magnitudes, so
// termination remains structural.
func (p *parser) spendFuel() bool {
	p.fuel++
	if p.fuel > 12*MaxTokens+4*MaxASTNodes+MaxDepth {
		if p.err == nil {
			p.err = diag("limit_tokens", p.path, "", p.i)
		}
		return false
	}
	return true
}

// enter guards every recursive-descent entry point: bails immediately on an
// already-recorded diagnostic (no recursion after the first error), applies
// the unconditional MaxDepth cap, and spends hard fuel. Overflow cannot
// happen at these small caps.
func (p *parser) enter(d int) bool {
	// Fuel and depth are checked on every call — even after an error is
	// already recorded — so counters keep bounding the descent; the original
	// (first) diagnostic is always preserved, and no recursion happens after
	// an error.
	if !p.spendFuel() {
		return false
	}
	if d > MaxDepth {
		if p.err == nil {
			p.err = diag("limit_depth", p.path, "", p.tok.off)
		}
		return false
	}
	if p.err != nil {
		return false
	}
	return true
}

func (p *parser) accept(k tokKind) bool {
	if p.err != nil || p.tok.kind != k {
		return false // an errored parser never claims token progress
	}
	p.next()
	return true
}

func (p *parser) expect(k tokKind, code string) bool {
	if p.accept(k) {
		return true
	}
	p.fail(p.tok.off, code)
	return false
}

func (p *parser) node(op string, off int, args ...*ast) *ast {
	p.nodes++
	if p.nodes > MaxASTNodes && p.err == nil {
		p.err = diag("limit_ast_nodes", p.path, "", off)
	}
	return &ast{op: op, offset: off, args: args}
}

func (p *parser) parseOr(d int) *ast {
	if !p.enter(d) {
		return nil
	}
	a := p.parseAnd(d)
	for p.err == nil && p.tok.kind == tOr && p.spendFuel() {
		off := p.tok.off
		p.next()
		if p.err != nil {
			return nil // lexer failed on the operator: never descend again
		}
		left := a
		b := p.parseAnd(d)
		if p.err != nil {
			return nil // child recorded the error: never build or typecheck past it
		}
		n := p.node("||", off, left, b)
		p.typeLogical(off, left, b)
		if p.err == nil {
			n.kind = Bool
		}
		a = n
	}
	return a
}

func (p *parser) parseAnd(d int) *ast {
	if !p.enter(d) {
		return nil
	}
	a := p.parseEq(d)
	for p.err == nil && p.tok.kind == tAnd && p.spendFuel() {
		off := p.tok.off
		p.next()
		if p.err != nil {
			return nil // lexer failed on the operator: never descend again
		}
		left := a
		b := p.parseEq(d)
		if p.err != nil {
			return nil // child recorded the error: never build or typecheck past it
		}
		n := p.node("&&", off, left, b)
		p.typeLogical(off, left, b)
		if p.err == nil {
			n.kind = Bool
		}
		a = n
	}
	return a
}

func (p *parser) typeLogical(off int, a, b *ast) {
	if a == nil || b == nil || p.err != nil {
		return
	}
	if !boolKind(a.kind) || !boolKind(b.kind) {
		p.fail(off, "type_boolean_required")
	}
}

// boolKind accepts a boolean, or a reference the open scope has not typed.
func boolKind(k Kind) bool { return k == Bool || k == Unknown }

func (p *parser) parseEq(d int) *ast {
	if !p.enter(d) {
		return nil
	}
	a := p.parseUnary(d)
	if p.tok.kind != tEq && p.tok.kind != tNe {
		return a
	}
	k := p.tok.kind
	off := p.tok.off
	p.next()
	if p.err != nil {
		return nil // lexer failed on the next token: never descend or build
	}
	left := a
	b := p.parseUnary(d)
	if p.err != nil {
		return nil // child recorded the error: never build or typecheck past it
	}
	a = p.node("==", off, left, b)
	if k == tNe {
		a.op = "!="
	}
	if left != nil && b != nil && p.err == nil {
		p.typeEq(off, left, b)
	}
	if p.err == nil {
		a.kind = Bool
	}
	if p.tok.kind == tEq || p.tok.kind == tNe {
		p.fail(p.tok.off, "syntax_chained_equality")
	}
	return a
}

func (p *parser) typeEq(off int, a, b *ast) {
	x, y := a.kind, b.kind
	literal := func(n *ast) bool { return n.op == "string" && n.name == "" }
	switch {
	case a.op == "answer" && !literal(b), b.op == "answer" && !literal(a):
		p.fail(off, "type_answer_literal")
	case x == Unknown || y == Unknown: // Typed again once the scope is bound.
	case x == JSON || y == JSON:
		if x == Status || y == Status {
			p.fail(off, "type_equality")
		}
	case x == Null || y == Null:
		// null equals null and an absent optional value only.
		if x != y && !(x == Null && b.optional) && !(y == Null && a.optional) {
			p.fail(off, "type_equality")
		}
	case x == Status || y == Status:
		// Status compares only to a string literal naming a known status.
		var lit *ast
		if x == Status && b.op == "string" {
			lit = b
		} else if y == Status && a.op == "string" {
			lit = a
		}
		if lit == nil || !validStatus(lit.value.String) {
			p.fail(off, "type_status_literal")
		}
	case x != y:
		p.fail(off, "type_equality")
	}
}

func (p *parser) parseUnary(d int) *ast {
	if !p.enter(d) {
		return nil
	}
	if p.tok.kind != tNot {
		return p.primary(d)
	}
	off := p.tok.off
	p.next()
	if p.err != nil {
		return nil // e.g. `!@`: lexer failed; never recurse on a poisoned token
	}
	depth := d + 1
	if depth > MaxDepth {
		p.err = diag("limit_depth", p.path, "", off)
		return nil
	}
	a := p.parseUnary(depth)
	if p.err != nil {
		return nil // child recorded the error: never build or typecheck past it
	}
	n := p.node("!", off, a)
	if a != nil {
		if !boolKind(a.kind) {
			p.fail(off, "type_boolean_required")
		}
		n.kind = Bool
	}
	return n
}

func (p *parser) primary(d int) *ast {
	if !p.enter(d) {
		return nil
	}
	t := p.tok
	switch t.kind {
	case tTrue, tFalse:
		p.next()
		if p.err != nil {
			return nil
		}
		n := p.node("bool", t.off)
		n.value = Value{Kind: Bool, Bool: t.kind == tTrue}
		n.kind = Bool
		return n
	case tNull:
		p.next()
		if p.err != nil {
			return nil
		}
		n := p.node("null", t.off)
		n.value = Value{Kind: Null}
		n.kind = Null
		return n
	case tInt:
		p.next()
		if p.err != nil {
			return nil
		}
		v, _ := strconv.ParseInt(t.text, 10, 64)
		n := p.node("int", t.off)
		n.value = Value{Kind: Int, Int: v}
		n.kind = Int
		return n
	case tString:
		p.next()
		if p.err != nil {
			return nil
		}
		n := p.node("string", t.off)
		n.value = Value{Kind: String, String: t.text}
		n.kind = String
		return n
	case tLParen:
		p.next()
		a := p.parseOr(d + 1)
		if p.err != nil {
			return nil // no expect() call after a recorded error
		}
		p.expect(tRParen, "syntax_paren")
		return a
	case tIdent:
		return p.identifier(d)
	default:
		p.fail(t.off, "syntax_expression")
		return nil
	}
}

// identifier handles calls and context paths. The allowlist is the status and
// data calls, needs.<direct>.result and .outputs.<key>, inputs.<key>,
// env.<key>, answers.<direct> and the row's own matrix.<axis>; everything else is a typed
// static failure with a distinct feature label.
func (p *parser) identifier(d int) *ast {
	if !p.enter(d) {
		return nil
	}
	t := p.tok
	p.next()
	if p.err != nil {
		return nil // lexer failed on the token after the name: stop here
	}
	name := t.text
	if p.accept(tLParen) {
		return p.call(t, name, d)
	}
	if !p.expect(tDot, "syntax_path") {
		return nil
	}
	if p.tok.kind != tIdent {
		p.fail(p.tok.off, "syntax_path")
		return nil
	}
	field := p.tok.text
	p.next()
	if p.err != nil {
		return nil
	}
	if name == "needs" {
		if !p.needSet[field] {
			if p.err == nil {
				p.err = diag("unknown_need", p.path, "needs."+field, t.off)
			}
			return nil
		}
		if !p.expect(tDot, "syntax_path") {
			return nil
		}
		if p.tok.kind != tIdent {
			p.fail(p.tok.off, "syntax_path")
			return nil
		}
		prop := p.tok.text
		p.next()
		if p.err != nil {
			return nil
		}
		if prop == "result" {
			n := p.node("need", t.off)
			n.name = field
			n.kind = Status
			return n
		}
		if prop == "outputs" {
			return p.output(t, field)
		}
		// needs.x.exports.k is not a spelling of this language.
		if prop == "exports" {
			if !p.expect(tDot, "syntax_path") {
				return nil
			}
			if p.tok.kind != tIdent {
				p.fail(p.tok.off, "syntax_path")
				return nil
			}
			p.next()
			if p.err != nil {
				return nil
			}
			p.err = diag("not_yet_available", p.path, "outputs", t.off)
			return nil
		}
		p.fail(p.tok.off-len(prop)-1, "syntax_property")
		return nil
	}
	if name == "answers" {
		return p.answer(t, field)
	}
	if name == "matrix" {
		return p.matrixValue(t, field)
	}
	if name == "inputs" {
		return p.input(t, field)
	}
	if name == "env" {
		return p.environment(t, field)
	}
	feat, known := contextFeature(name)
	if !known {
		if p.err == nil {
			p.err = diag("unknown_context", p.path, name, t.off)
		}
		return nil
	}
	if p.err == nil {
		p.err = diag("not_yet_available", p.path, feat, t.off)
	}
	return nil
}

func (p *parser) call(t token, name string, d int) *ast {
	if !p.enter(d) {
		return nil
	}
	var args []*ast
	if p.tok.kind != tRParen {
		for p.err == nil && p.spendFuel() {
			args = append(args, p.parseOr(d+1))
			if p.err != nil || !p.accept(tComma) {
				break
			}
			if p.tok.kind == tRParen {
				p.fail(p.tok.off, "syntax_trailing_comma")
				return nil
			}
		}
	}
	p.expect(tRParen, "syntax_call")
	if p.err != nil {
		return nil // argument parse or closing token failed: no node
	}
	n := p.node("call", t.off, args...)
	n.name = name
	switch name {
	case "success", "failure", "cancelled", "always":
		if len(args) != 0 {
			p.fail(t.off, "type_arity")
			return n
		}
		p.hasStatus = true
		n.kind = Bool
	case "contains", "startsWith", "fromJSON":
		p.typeData(n, args)
	default:
		if p.err == nil {
			p.err = diag("unknown_function", p.path, name, t.off)
		}
	}
	return n
}

// answer reads answers.<id>: one string of a direct need. Indexed, nested and
// other forms stay unavailable.
func (p *parser) answer(t token, id string) *ast {
	if p.tok.kind == tDot || p.tok.kind == tLBracket {
		p.err = diag("not_yet_available", p.path, "answers", t.off)
		return nil
	}
	if !p.needSet[id] {
		p.err = diag("unknown_need", p.path, "answers."+id, t.off)
		return nil
	}
	if !slices.Contains(p.answerRefs, id) {
		p.answerRefs = append(p.answerRefs, id)
	}
	n := p.node("answer", t.off)
	n.name, n.kind = id, String
	return n
}

// matrixValue is matrix.<axis>: a constant of this row, so it types and
// evaluates as a literal. The name keeps it apart from a written literal.
func (p *parser) matrixValue(t token, axis string) *ast {
	v, ok := p.matrix[axis]
	if !ok {
		p.err = diag("unknown_matrix_axis", p.path, "matrix."+axis, t.off)
		return nil
	}
	return p.constant(t, "matrix."+axis, v)
}

// contextFeature reports whether name is a recognized (future) context
// namespace and its feature label; unknown namespaces are rejected with a
// distinct unknown_context diagnostic.
func contextFeature(name string) (string, bool) {
	switch name {
	case "answers":
		return "answers", true
	case "outputs":
		return "outputs", true
	case "exports":
		return "exports", true
	case "matrix_bind":
		return name, true
	default:
		return "", false
	}
}
