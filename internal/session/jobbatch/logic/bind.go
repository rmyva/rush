package logic

// bind.go implements the bounded, pure sibling-graph binding: Bind turns a
// list of detached sibling definitions into a frozen Graph with normalized
// edges, a stable topological order and a dependents index. Every failure is
// a typed *Diagnostic; every loop is bounded by the design ceilings (§5).

import (
	"fmt"
	"sort"
	"strings"
)

// validName reports whether s is a legal sibling identifier: 1..64 bytes of
// [A-Za-z_][A-Za-z0-9_]*, not one of the expression literals true/false/null
// (which the lexer reserves, so such an id could never be referenced). It is
// shared by Compile/CompileGuard and by Bind's name collection.
func validName(s string) bool {
	if len(s) == 0 || len(s) > MaxIdentifierLength {
		return false
	}
	if !isLetter(s[0]) {
		return false
	}
	for i := 1; i < len(s); i++ {
		if !isLetter(s[i]) && !isDigit(s[i]) {
			return false
		}
	}
	switch s {
	case "true", "false", "null":
		return false // reserved expression literals
	}
	return true
}

// Bind validates items and freezes them into a detached, deterministic
// Graph. cumulativeDefinitionBytes is the caller's already-consumed share of
// MaxDefinitionBytes; Bind measures the submitted definitions' own exact
// compact-JSON wire bytes via definitionDocBytes and rejects when the two
// together exceed the ceiling. Input slices and If strings are cloned: the
// graph never aliases caller memory.
func Bind(items []Item, cumulativeDefinitionBytes int) (*Graph, error) {
	return BindWith(items, cumulativeDefinitionBytes, "", "")
}

// BindWith is Bind for siblings of a root that declares inputs and env.
func BindWith(items []Item, cumulativeDefinitionBytes int, inputs, env string) (*Graph, error) {
	// Pass 0: structural ceilings before any Needs iteration or copying, so
	// no unbounded walk can start on hostile input.
	if len(items) > MaxItems {
		return nil, diag("limit_items", "items", "", 0)
	}
	for i := range items {
		if len(items[i].Needs) > MaxNeeds {
			return nil, diag("limit_needs", fmt.Sprintf("items[%d].needs", i), "", 0)
		}
		if items[i].Needs != nil && len(items[i].Needs) == 0 {
			// Design §2: a present needs is a nonempty array; nil stays
			// "absent", an explicitly empty slice gets its own diagnostic.
			return nil, diag("invalid_needs_empty", fmt.Sprintf("items[%d].needs", i), "", 0)
		}
		if items[i].Outputs != "" {
			path := fmt.Sprintf("items[%d].outputs", i)
			switch {
			case items[i].Name == "":
				return nil, diag("missing_id", fmt.Sprintf("items[%d].id", i), "outputs", 0)
			case items[i].Family != nil:
				return nil, diag("invalid_placement", path, "outputs", 0)
			}
		}
		if f := items[i].Family; f != nil {
			path := fmt.Sprintf("items[%d].matrix", i)
			switch {
			case items[i].Name == "" || !f.valid():
				return nil, diag("invalid_matrix_family", path, "matrix", 0)
			case items[i].Sequential:
				return nil, diag("invalid_placement", path, "matrix", 0)
			case items[i].ExportsAnswer:
				return nil, diag("invalid_placement", fmt.Sprintf("items[%d].exports_answer", i), "matrix", 0)
			}
		}
	}

	// Definition-byte budget: exact versioned wire measurement of the
	// submitted items, overflow-checked against the caller's prior usage.
	measured, st := definitionDocBytes(items)
	switch st {
	case wireInvalidUTF8:
		// A reference encoder would silently replace these bytes; refuse
		// instead of counting replaced output.
		return nil, diag("invalid_utf8", "items", "", 0)
	case wireTooLarge:
		return nil, diag("limit_definition_bytes", "items", "", 0)
	}
	if cumulativeDefinitionBytes < 0 || cumulativeDefinitionBytes > MaxDefinitionBytes ||
		measured > MaxDefinitionBytes-cumulativeDefinitionBytes {
		return nil, diag("limit_definition_bytes", "items", "", 0)
	}

	// Pass 1: names. Every name is validated and collected before any
	// reference is resolved, so forward references are legal. A name holds one
	// item, or every row of one family.
	index := make(map[string][]int, len(items))
	cloned := make([]Item, len(items))
	for i := range items {
		it := items[i]
		if it.Name != "" {
			if !validName(it.Name) {
				return nil, diag("invalid_name", fmt.Sprintf("items[%d].id", i), "", 0)
			}
			if rows := index[it.Name]; len(rows) > 0 && !sameFamily(items, rows, i) {
				return nil, diag("duplicate_name", fmt.Sprintf("items[%d].id", i), "", 0)
			}
			index[it.Name] = append(index[it.Name], i)
		}
		// Later-phase fields are presence flags until their lane enables
		// them; each is rejected with its own typed availability label.
		// Outputs and Exports both belong to the `outputs` feature lane per
		// the design language (they are two surfaces of one feature).
		for _, f := range laterFieldFlags(&it) {
			if f.set {
				return nil, diag("not_yet_available", fmt.Sprintf("items[%d].%s", i, f.field), f.feature, 0)
			}
		}
		if it.Path == "" {
			it.Path = fmt.Sprintf("items[%d]", i) // default Path items[i]
		}
		if it.Needs != nil {
			it.Needs = append([]string(nil), it.Needs...) // detached copy
		}
		if it.If != nil {
			src := *it.If // snapshot the expression source
			it.If = &src
		}
		cloned[i] = it
	}

	// Membership is sealed: a family holds exactly its rows 1..Rows.
	for i := range cloned {
		if f := cloned[i].Family; f != nil && len(index[cloned[i].Name]) != f.Rows {
			return nil, diag("matrix_family_incomplete", fmt.Sprintf("items[%d].matrix", i), "matrix", 0)
		}
	}

	// Pass 2: reference validation against the collected name set.
	for i := range cloned {
		seen := make(map[string]bool, len(cloned[i].Needs))
		for _, need := range cloned[i].Needs {
			if _, ok := index[need]; !ok {
				return nil, diag("unknown_need", fmt.Sprintf("items[%d].needs", i), "", 0)
			}
			if need == cloned[i].Name {
				return nil, diag("self_need", fmt.Sprintf("items[%d].needs", i), "", 0)
			}
			if seen[need] {
				return nil, diag("duplicate_need", fmt.Sprintf("items[%d].needs", i), "", 0)
			}
			seen[need] = true
		}
	}

	// Pass 3: normalized edges. Direct needs edges plus adjacent sequential
	// order edges, deduplicated per (From, To) pair; a pair carrying both
	// kinds collapses to the combined kind. Distinct pair count is bounded
	// by MaxEdges; adjacency is derived from the sorted edges so downstream
	// walks are deterministic without per-item scans.
	edgeKind := make(map[[2]int]string, len(items))
	for i := range cloned {
		for _, need := range cloned[i].Needs {
			for _, from := range index[need] {
				mergeEdge(edgeKind, [2]int{from, i}, "needs")
			}
			if len(edgeKind) > MaxEdges {
				return nil, diag("limit_edges", "items", "", 0)
			}
		}
		if cloned[i].Sequential && i+1 < len(cloned) {
			mergeEdge(edgeKind, [2]int{i, i + 1}, "order")
		}
	}
	if len(edgeKind) > MaxEdges {
		return nil, diag("limit_edges", "items", "", 0)
	}
	edges := make([]Edge, 0, len(edgeKind))
	for pair, kind := range edgeKind {
		edges = append(edges, Edge{From: pair[0], To: pair[1], Kind: kind})
	}
	sort.Slice(edges, func(a, b int) bool {
		x, y := edges[a], edges[b]
		if x.From != y.From {
			return x.From < y.From
		}
		if x.To != y.To {
			return x.To < y.To
		}
		return x.Kind < y.Kind
	})

	// Per-item gating: compile every If against the item's direct needs, the
	// root inputs, the effective env and the needs' declarations, and apply the implicit success
	// guard. A nil program means no needs and no if, i.e. no gate at all.
	values, err := DecodeInputs(inputs)
	if err != nil {
		return nil, err
	}
	rootEnv, err := DecodeEnv(env)
	if err != nil {
		return nil, err
	}
	declared := make([]map[string]string, len(cloned))
	for i := range cloned {
		if declared[i], err = OutputSources(cloned[i].Outputs); err != nil {
			return nil, err
		}
	}
	programs := make([]*Program, len(cloned))
	for i := range cloned {
		sc := scope{inputs: values, outputs: map[string]map[string]string{}}
		if sc.env, err = shadowEnv(rootEnv, cloned[i].Env); err != nil {
			return nil, err
		}
		if f := cloned[i].Family; f != nil {
			sc.matrix = f.Values
		}
		for _, need := range cloned[i].Needs {
			sc.outputs[need] = declared[index[need][0]]
		}
		p, err := compileGuard(cloned[i].If, cloned[i].Path+".if", cloned[i].Needs, sc)
		if err != nil {
			return nil, err
		}
		for _, ref := range p.AnswerRefs() {
			if !cloned[index[ref][0]].ExportsAnswer {
				return nil, diag("answer_not_exported", cloned[i].Path+".if", "answers."+ref, 0)
			}
		}
		programs[i] = p
	}

	// Kahn topological order, stable: among the zero-indegree vertices the
	// smallest index is always emitted first, so ordinal ties resolve
	// ascending regardless of edge insertion order.
	indegree := make([]int, len(cloned))
	adj := make([][]int, len(cloned))
	for _, e := range edges {
		indegree[e.To]++
		adj[e.From] = append(adj[e.From], e.To) // edges sorted: ascending To
	}
	remaining := len(cloned)
	done := make([]bool, len(cloned))
	order := make([]int, 0, len(cloned))
	for remaining > 0 {
		pick := -1
		for v := 0; v < len(cloned); v++ {
			if !done[v] && indegree[v] == 0 {
				pick = v
				break
			}
		}
		if pick < 0 {
			break // cycle: finish below with a witness
		}
		done[pick] = true
		order = append(order, pick)
		remaining--
		for _, w := range adj[pick] {
			indegree[w]--
		}
	}

	if remaining > 0 {
		witness := cycleWitness(cloned, adj, done)
		return nil, diag("dependency_cycle", "items", witness, 0)
	}

	// Dependents index: ascending consumer indices per source, straight from
	// the sorted edges.
	dependents := make([][]int, len(cloned))
	for _, e := range edges {
		dependents[e.From] = append(dependents[e.From], e.To)
	}

	return &Graph{
		Items:      cloned,
		Edges:      edges,
		Order:      order,
		Dependents: dependents,
		Programs:   programs,
		Version:    logicVersion,
		WireBytes:  measured,
	}, nil
}

// laterFieldFlag names one later-phase presence flag: its Item field name
// (the diagnostic path) and its typed availability label (the feature).
type laterFieldFlag struct {
	field   string
	feature string
	set     bool
}

// laterFieldFlags returns the later-phase flags of it in a fixed order. The
// slice is stack-sized and rebuilt per item, bounded by MaxItems iterations.
func laterFieldFlags(it *Item) []laterFieldFlag {
	return []laterFieldFlag{
		{"inputs", "inputs", it.Inputs}, // Inputs belong to the root only.
		// Exports labels the `outputs` feature per design §3 (producer/
		// consumer outputs, one feature); its field path stays `.exports`,
		// and `needs.x.exports.k` likewise carries the outputs feature.
		{"exports", "outputs", it.Exports},
	}
}

// sameFamily reports whether items[i] is a further, not yet seen row of the
// family already collected under its name.
func sameFamily(items []Item, rows []int, i int) bool {
	f := items[i].Family
	if f == nil {
		return false
	}
	for _, j := range rows {
		g := items[j].Family
		if g == nil || g.Rows != f.Rows || g.Row == f.Row {
			return false
		}
	}
	return true
}

// mergeEdge records kind for pair, combining to "needs+order" when the pair
// already carries the other kind. Dedup happens here, so distinct pairs are
// counted exactly once against MaxEdges.
func mergeEdge(edgeKind map[[2]int]string, pair [2]int, kind string) {
	old, ok := edgeKind[pair]
	if !ok {
		edgeKind[pair] = kind
		return
	}
	if old != kind {
		edgeKind[pair] = "needs+order"
	}
}

// cycleWitness builds a deterministic cycle description over the residual
// graph (the vertices Kahn could not order). It runs an iterative
// white/gray/black DFS from ascending start indices over ascending
// neighbors; when an edge lands on a gray vertex, the stack segment from
// that vertex onward is the cycle. The segment is rotated to begin at its
// smallest vertex index so identical cycles report identical witnesses, and
// anonymous siblings render as item[k]. Acyclic residual tails are simply
// never entered as cycle members, so no empty-adjacency indexing can panic.
func cycleWitness(items []Item, adj [][]int, ordered []bool) string {
	const (
		white = 0
		gray  = 1
		black = 2
	)
	color := make([]uint8, len(items))
	stack := make([]int, 0, len(items))
	for start := 0; start < len(items); start++ {
		if ordered[start] {
			continue
		}
		stack = stack[:0]
		// Iterative DFS with an explicit frame stack (vertex, next-child).
		type frame struct {
			v, child int
		}
		frames := []frame{{v: start}}
		color[start] = gray
		stack = append(stack, start)
		for len(frames) > 0 {
			f := &frames[len(frames)-1]
			if f.child < len(adj[f.v]) {
				w := adj[f.v][f.child]
				f.child++
				if ordered[w] {
					continue
				}
				switch color[w] {
				case white:
					color[w] = gray
					stack = append(stack, w)
					frames = append(frames, frame{v: w})
				case gray:
					// Cycle found: stack segment from w onward.
					seg := stack
					for i, v := range stack {
						if v == w {
							seg = stack[i:]
							break
						}
					}
					return renderCycle(items, seg)
				}
				continue
			}
			color[f.v] = black
			stack = stack[:len(stack)-1]
			frames = frames[:len(frames)-1]
		}
	}
	return "cycle" // unreachable: remaining>0 implies a gray hit
}

// renderCycle renders seg (a vertex cycle in graph order) as
// name->name->...->firstName, rotating it to start at its smallest index so
// the witness is independent of DFS entry point.
func renderCycle(items []Item, seg []int) string {
	minPos := 0
	for i, v := range seg {
		if v < seg[minPos] {
			minPos = i
		}
	}
	var b strings.Builder
	first := ""
	for k := 0; k < len(seg); k++ {
		v := seg[(minPos+k)%len(seg)]
		name := items[v].Name
		if name == "" {
			name = fmt.Sprintf("item[%d]", v)
		}
		if k > 0 {
			b.WriteString("->")
		}
		b.WriteString(name)
		if k == 0 {
			first = name
		}
	}
	b.WriteString("->")
	b.WriteString(first)
	return b.String()
}
