package logic

// functions.go types and evaluates the data side of a predicate: inputs, env,
// needs.<x>.outputs.<k>, fromJSON, contains and startsWith. All work is charged
// to the evaluation budget; data is only ever data, never source.

import (
	"encoding/json"
	"maps"
	"slices"
	"strings"
)

// scope is what a predicate may read besides its needs' results.
type scope struct {
	matrix, inputs map[string]Value
	env            map[string]Value             // Effective env: the leaf's keys over the root's.
	outputs        map[string]map[string]string // need -> declared alias -> source
	open           bool                         // Inputs, env and outputs are not bound yet.
}

// Open reports a program compiled before its root inputs and producer
// declarations were known; only the sibling binder's program may decide.
func (p *Program) Open() bool { return p != nil && p.open }

// Bound returns typed in place of an open or missing program.
func (p *Program) Bound(typed *Program) *Program {
	if p == nil || p.open {
		return typed
	}
	return p
}

// WithOutputs returns a copy that reads these published outputs, keyed by need.
// A need without an entry published nothing: its outputs are null.
func (p *Program) WithOutputs(published map[string]string) *Program {
	if p == nil || len(published) == 0 {
		return p
	}
	c := *p
	c.published = published
	return &c
}

// deferred types a reference the open scope cannot resolve yet.
func (p *parser) deferred(t token) *ast {
	p.usedOpen = true
	n := p.node("deferred", t.off)
	n.kind = Unknown
	return n
}

// constant is a named literal of this leaf; the name keeps it apart from a
// written literal.
func (p *parser) constant(t token, name string, v Value) *ast {
	op := "string"
	switch v.Kind {
	case Bool:
		op = "bool"
	case Int:
		op = "int"
	}
	n := p.node(op, t.off)
	n.name, n.value, n.kind = name, v, v.Kind
	return n
}

// input reads inputs.<key>.
func (p *parser) input(t token, key string) *ast {
	if p.open {
		return p.deferred(t)
	}
	v, ok := p.inputs[key]
	if !ok {
		p.err = diag("unknown_input", p.path, "inputs."+key, t.off)
		return nil
	}
	return p.constant(t, "inputs."+key, v)
}

// environment reads env.<key>: a declared literal, never the process's.
func (p *parser) environment(t token, key string) *ast {
	if p.open {
		return p.deferred(t)
	}
	v, ok := p.env[key]
	if !ok {
		p.err = diag("unknown_env", p.path, "env."+key, t.off)
		return nil
	}
	return p.constant(t, "env."+key, v)
}

// output reads the rest of needs.<need>.outputs.<key>.
func (p *parser) output(t token, need string) *ast {
	if !p.expect(tDot, "syntax_path") {
		return nil
	}
	if p.tok.kind != tIdent {
		p.fail(p.tok.off, "syntax_path")
		return nil
	}
	key := p.tok.text
	p.next()
	if p.err != nil {
		return nil
	}
	if p.open {
		return p.deferred(t)
	}
	if _, ok := p.outputs[need][key]; !ok {
		p.err = diag("output_not_declared", p.path, "needs."+need+".outputs."+key, t.off)
		return nil
	}
	n := p.node("output", t.off)
	n.name, n.value = need, Value{Kind: String, String: key}
	n.kind, n.optional = String, true
	return n
}

// typeData checks one data function's arity and argument kinds, including
// operands a short circuit would skip.
func (p *parser) typeData(n *ast, args []*ast) {
	want := 2
	if n.name == "fromJSON" {
		want = 1
	}
	if len(args) != want {
		p.fail(n.offset, "type_arity")
		return
	}
	for _, a := range args {
		if a == nil || p.err != nil {
			return
		}
		if a.op == "answer" {
			p.fail(a.offset, "type_answer_literal")
			return
		}
	}
	text := func(a *ast) bool { return a.kind == String || a.kind == Unknown }
	ok := false
	switch n.name {
	case "fromJSON":
		ok, n.kind = text(args[0]), JSON
		// A literal fails at compile time; inputs and outputs are data, which
		// fails only the evaluation that reads it.
		if ok && args[0].op == "string" && args[0].name == "" {
			if _, _, code := decodeData(args[0].value.String); code != "" {
				p.fail(args[0].offset, code)
			}
		}
	case "startsWith":
		ok, n.kind = text(args[0]) && text(args[1]), Bool
	default: // contains
		n.kind = Bool
		switch args[0].kind {
		case String:
			ok = text(args[1])
		case JSON, Unknown:
			ok = args[1].kind != Status
		}
	}
	if !ok {
		p.fail(n.offset, "type_argument")
	}
}

func isDataCall(name string) bool {
	return name == "contains" || name == "startsWith" || name == "fromJSON"
}

// evalOutput reads one published value; null when the producer published none.
func evalOutput(a *ast, c *evalctx) (Value, error) {
	published, ok := c.published[a.name]
	if !ok {
		return Value{Kind: Null}, nil
	}
	if !c.charge(len(published)) {
		return Value{}, c.limitErr()
	}
	var values map[string]string
	err := json.Unmarshal([]byte(published), &values)
	v, found := values[a.value.String]
	if err != nil || !found {
		return Value{}, diag("condition_error", c.path, "needs."+a.name+".outputs", a.offset)
	}
	return Value{Kind: String, String: v}, nil
}

func evalData(a *ast, c *evalctx) (Value, error) {
	fail := func(code string) (Value, error) { return Value{}, diag(code, c.path, a.name, a.offset) }
	args := make([]Value, len(a.args))
	for i, arg := range a.args {
		v, err := eval(arg, c)
		if err != nil {
			return Value{}, err
		}
		args[i] = v
	}
	if a.name == "fromJSON" {
		if len(args) != 1 || args[0].Kind != String {
			return fail("condition_error") // Includes an absent value.
		}
		if !c.charge(len(args[0].String)) {
			return Value{}, c.limitErr()
		}
		box, nodes, code := decodeData(args[0].String)
		if code != "" {
			return fail(code)
		}
		if !c.charge(nodes) {
			return Value{}, c.limitErr()
		}
		return Value{Kind: JSON, Box: box}, nil
	}
	if len(args) != 2 {
		return fail("condition_error")
	}
	boolean := func(b bool) (Value, error) { return Value{Kind: Bool, Bool: b}, nil }
	// An absent optional argument matches nothing; it is never the text "null".
	for i := range args {
		if a.args[i].optional && args[i].Kind == Null {
			return boolean(false)
		}
	}
	if args[0].Kind == String && args[1].Kind == String {
		if !c.charge(len(args[0].String) + len(args[1].String)) {
			return Value{}, c.limitErr()
		}
		switch a.name {
		case "startsWith":
			return boolean(strings.HasPrefix(args[0].String, args[1].String))
		case "contains":
			return boolean(strings.Contains(args[0].String, args[1].String))
		}
	}
	list, isList := args[0].Box.([]any)
	want, comparable := boxed(args[1])
	if a.name != "contains" || args[0].Kind != JSON || !isList || !comparable {
		return fail("condition_error")
	}
	for _, item := range list {
		equal, err := equalBoxes(item, want, c)
		if err != nil || equal {
			return boolean(equal)
		}
	}
	return boolean(false)
}

// boxed is v as a JSON value; a status is not one.
func boxed(v Value) (any, bool) {
	switch v.Kind {
	case Null:
		return nil, true
	case Bool:
		return v.Bool, true
	case Int:
		return v.Int, true
	case String:
		return v.String, true
	case JSON:
		return v.Box, true
	}
	return nil, false
}

// equalBoxes is exact structural equality: arrays ordered, object key order
// irrelevant, no coercion.
func equalBoxes(a, b any, c *evalctx) (bool, error) {
	if !c.charge(1) {
		return false, c.limitErr()
	}
	switch x := a.(type) {
	case string:
		y, ok := b.(string)
		if !c.charge(len(x) + len(y)) {
			return false, c.limitErr()
		}
		return ok && x == y, nil
	case []any:
		y, ok := b.([]any)
		if !ok || len(x) != len(y) {
			return false, nil
		}
		for i := range x {
			if equal, err := equalBoxes(x[i], y[i], c); err != nil || !equal {
				return false, err
			}
		}
		return true, nil
	case map[string]any:
		y, ok := b.(map[string]any)
		if !ok || len(x) != len(y) {
			return false, nil
		}
		for _, key := range slices.Sorted(maps.Keys(x)) { // Deterministic work.
			if !c.charge(len(key)) {
				return false, c.limitErr()
			}
			member, present := y[key]
			if !present {
				return false, nil
			}
			if equal, err := equalBoxes(x[key], member, c); err != nil || !equal {
				return false, err
			}
		}
		return true, nil
	case nil, bool, int64:
		return a == b, nil
	}
	return false, diag("condition_error", c.path, "", 0)
}
