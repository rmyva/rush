package sesskit

// The pure delegation-activity reducer. Order: waiting, unknown, stalled?, reading, slow, active.

import (
	"fmt"
	"sort"
	"strings"
	"time"

	cliout "github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit/out"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
)

const (
	DelegationActivityWindow = 15 * time.Minute
	DelegationSlowGap        = 30 * time.Second
	DelegationGapWindow      = 30 * time.Minute
	DelegationCountWindow    = 60 * time.Minute
	DelegationRecentWindow   = 10 * time.Minute
)

// DelegationActivityState is one operator-facing activity word.
type DelegationActivityState string

const (
	DelegationWaiting DelegationActivityState = "waiting"
	DelegationUnknown DelegationActivityState = "unknown"
	DelegationStalled DelegationActivityState = "stalled?"
	DelegationReading DelegationActivityState = "reading"
	DelegationSlow    DelegationActivityState = "slow"
	DelegationActive  DelegationActivityState = "active"
)

// DelegationActivityInput is everything the reducer may consult; Alive is a nonblocking liveness fact (absent = unknown).
type DelegationActivityInput struct {
	Evidence   DelegationEvidence
	Now        int64
	Alive      map[string]bool
	Total      *int
	Pulse      map[string]int64
	WaitKind   string
	WaitDetail string
}

// DelegationActivity is the one summary; nil numeric fields are unknown, zero is a successful count.
type DelegationActivity struct {
	State         DelegationActivityState   `json:"state"`
	Reason        string                    `json:"reason"`
	Complete      bool                      `json:"complete"`
	Live          *int                      `json:"live"`
	Total         *int                      `json:"total"`
	Worker        *DelegationActivityWorker `json:"worker"`
	Messages10m   *int                      `json:"messages_10m"`
	Messages60m   *int                      `json:"messages_60m"`
	Calls60m      *DelegationCallMix        `json:"calls_60m"`
	LastGap30mS   *int64                    `json:"last_gap_30m_s"`
	MaxGap30mS    *int64                    `json:"max_gap_30m_s"`
	UnknownFields []string                  `json:"unknown_fields,omitempty"`
	WaitKind      string                    `json:"-"` // watch change key only
}

// DelegationActivityWorker describes the freshest live worker.
type DelegationActivityWorker struct {
	ID           string               `json:"id"`
	Hash         string               `json:"hash"`
	Phase        string               `json:"phase"`
	Alive        any                  `json:"alive"` // true | false | "unknown"
	ActivityAgeS *int64               `json:"activity_age_s"`
	LastTool     *DelegationToolRef   `json:"last_tool"`
	ModelStep    *DelegationModelStep `json:"model_step"`
}

// DelegationToolRef names one issued tool call (issued stamp or legacy recorded time).
type DelegationToolRef struct {
	Name  string `json:"name"`
	AgeS  int64  `json:"age_s"`
	Basis string `json:"basis"`
}

// DelegationModelStep is the named worker's step in flight.
type DelegationModelStep struct {
	State   string `json:"state"`
	Tool    string `json:"tool,omitempty"`
	Seconds int64  `json:"seconds"`
}

// DelegationCallMix counts distinct attempted calls in the last hour.
type DelegationCallMix struct {
	Read       int `json:"read"`
	Write      int `json:"write"`
	Command    int `json:"command"`
	Delegation int `json:"delegation"`
	Other      int `json:"other"`
}

// ReduceDelegationActivity classifies one owner's evidence conservatively: unknown is nil, never zero or "hung".
func ReduceDelegationActivity(in DelegationActivityInput) DelegationActivity {
	out := DelegationActivity{
		State:    DelegationUnknown,
		Complete: in.Evidence.Complete,
		Total:    in.Total,
	}
	workers := delegationLiveWorkers(in.Evidence)
	analyses := make([]delegationWorkerAnalysis, 0, len(workers))
	for _, w := range workers {
		analyses = append(analyses, analyzeDelegationWorker(w, in.Now))
	}
	membershipOK, membershipMissing := delegationMembership(in.Evidence)
	if membershipOK {
		live := len(analyses)
		out.Live = &live
	}
	named := freshestWorker(analyses)

	if reason, kind := knownWait(in, analyses); reason != "" {
		out.State = DelegationWaiting
		out.WaitKind = kind
		out.Reason = FormatDelegationReason(DelegationReason{State: DelegationWaiting, Wait: reason})
		fillDelegationDetails(&out, analyses, named, in)
		return out
	}

	if membershipOK {
		if reason := outstandingToolWaitAny(analyses); reason != "" {
			out.State = DelegationWaiting
			out.WaitKind = "tool:" + strings.SplitN(reason, " ", 2)[0]
			out.Reason = FormatDelegationReason(DelegationReason{State: DelegationWaiting, Wait: reason})
			fillDelegationDetails(&out, analyses, named, in)
			return out
		}
	}

	// 2. Unknown: membership, missing projected parts or a missing time
	// baseline; other capped statistics do not suppress recent activity.
	if !membershipOK {
		out.Reason = FormatDelegationReason(DelegationReason{State: DelegationUnknown, Missing: membershipMissing})
		out.UnknownFields = append(out.UnknownFields, membershipMissing...)
		fillDelegationDetails(&out, analyses, named, in)
		return out
	}
	if len(analyses) == 0 {
		out.Reason = FormatDelegationReason(DelegationReason{State: DelegationUnknown, Wait: "no assigned worker"})
		fillDelegationDetails(&out, analyses, named, in)
		return out
	}
	partsKnown := workerPartsKnown(analyses)
	if !partsKnown {
		out.Reason = FormatDelegationReason(DelegationReason{State: DelegationUnknown, Missing: []string{EvidenceUnknownParts}})
		fillDelegationDetails(&out, analyses, named, in)
		return out
	}
	quietest, assignmentKnown := quietestSinceAssignment(analyses, in.Now)
	messagesKnown := workerMessagesKnown(analyses)
	if assignmentKnown && messagesKnown && partsKnown && quietest >= int64(DelegationActivityWindow/time.Second) &&
		!delegationPulseFresh(in, analyses) {
		span := FormatDelegationSpan(time.Duration(quietest) * time.Second)
		if allWorkersAlive(analyses, in.Alive) {
			out.State = DelegationStalled
			out.Reason = FormatDelegationReason(DelegationReason{State: DelegationStalled, Span: span})
		} else {
			out.State = DelegationUnknown
			out.Reason = FormatDelegationReason(DelegationReason{State: DelegationUnknown, Span: span})
		}
		fillDelegationDetails(&out, analyses, named, in)
		return out
	}
	if named == nil || in.Now-named.activity >= int64(DelegationActivityWindow/time.Second) {
		reason := "no assignment baseline"
		switch {
		case assignmentKnown && messagesKnown:
			reason = "no recorded activity since assignment"
		case assignmentKnown:
			reason = "no recorded activity baseline"
		}
		out.State = DelegationUnknown
		out.Reason = FormatDelegationReason(DelegationReason{State: DelegationUnknown, Wait: reason})
		fillDelegationDetails(&out, analyses, named, in)
		return out
	}
	mixKnown := callsMixKnown(analyses)
	mix := delegationCallMix(analyses, in.Now, mixKnown)
	if mixKnown && mix != nil && mix.Read > 0 && mix.Write == 0 && mix.Command == 0 && mix.Delegation == 0 && mix.Other == 0 {
		// 4. Reading: recent worker evidence and an hour of reads only.
		out.State = DelegationReading
		out.Reason = FormatDelegationReason(DelegationReason{State: DelegationReading, Reads: mix.Read})
		fillDelegationDetails(&out, analyses, named, in)
		return out
	}
	lastGap := namedLastGap(analyses, named, in.Now)
	// 5. Slow: a confirmed current step older than one 30s tick, or the
	// named worker's latest completed result->call gap at least one tick.
	if lastGap != nil && *lastGap >= int64(DelegationSlowGap/time.Second) {
		out.State = DelegationSlow
		out.Reason = FormatDelegationReason(DelegationReason{State: DelegationSlow, Gap: FormatDelegationSpan(time.Duration(*lastGap) * time.Second)})
		fillDelegationDetails(&out, analyses, named, in)
		return out
	}
	step := namedModelStep(named, in.Now, aliveFact(in.Alive, named))
	if stepActive(step) && step.Seconds >= int64(DelegationSlowGap/time.Second) {
		out.State = DelegationSlow
		out.Reason = FormatDelegationReason(DelegationReason{State: DelegationSlow, Step: step.State + " " + FormatDelegationSpan(time.Duration(step.Seconds)*time.Second)})
		fillDelegationDetails(&out, analyses, named, in)
		return out
	}
	tool := namedLastTool(named, in.Now)
	out.State = DelegationActive
	switch {
	case stepActive(step) && (tool == nil || step.Seconds <= tool.AgeS):
		stepText := step.State + " " + FormatDelegationSpan(time.Duration(step.Seconds)*time.Second)
		out.Reason = FormatDelegationReason(DelegationReason{State: DelegationActive, Step: stepText})
	case tool != nil:
		out.Reason = FormatDelegationReason(DelegationReason{
			State: DelegationActive,
			Tool:  tool.Name + " " + FormatDelegationSpan(time.Duration(tool.AgeS)*time.Second) + " ago",
		})
	default:
		age := in.Now - named.activity
		out.Reason = FormatDelegationReason(DelegationReason{
			State: DelegationActive,
			Span:  FormatDelegationSpan(time.Duration(age) * time.Second),
		})
	}
	fillDelegationDetails(&out, analyses, named, in)
	return out
}

// FormatDelegationSpan renders a display duration (20m, 4m10s, 30s) with no false precision.
func FormatDelegationSpan(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%ds", int(d.Seconds()))
	case d < time.Hour && d%time.Minute == 0:
		return fmt.Sprintf("%dm", int(d.Minutes()))
	case d < time.Hour:
		return fmt.Sprintf("%dm%ds", int(d.Minutes()), int(d.Seconds())%60)
	default:
		return fmt.Sprintf("%dh%dm", int(d.Hours()), int(d.Minutes())%60)
	}
}

// DelegationLiveWorkerIDs lists distinct live workers, nested owners included.
func DelegationLiveWorkerIDs(ev DelegationEvidence) []string {
	workers := delegationLiveWorkers(ev)
	out := make([]string, 0, len(workers))
	for _, w := range workers {
		out = append(out, w.SessionID)
	}
	return out
}

func delegationLiveWorkers(ev DelegationEvidence) []EvidenceWorker {
	seen := map[string]bool{}
	var out []EvidenceWorker
	var visit func(DelegationEvidence)
	visit = func(e DelegationEvidence) {
		for _, root := range e.Roots {
			if batchStateTerminal(root.State) {
				continue
			}
			for _, w := range root.Workers {
				if w.SessionID == "" || batchStateTerminal(w.NodeState) || seen[w.SessionID] {
					continue
				}
				seen[w.SessionID] = true
				out = append(out, w)
			}
		}
		for _, nested := range e.Nested {
			visit(nested)
		}
	}
	visit(ev)
	return out
}

// membershipUnknowns are the gaps that can change who the workers are; capped statistics are not here.
var membershipUnknowns = []string{
	EvidenceUnknownRead,
	EvidenceUnknownDepth,
	EvidenceUnknownBatchRows,
	EvidenceUnknownHierarchyRows,
	EvidenceUnknownWorkers,
	EvidenceUnknownRollupRows,
	EvidenceUnknownDuplicateSession,
	EvidenceUnknownDanglingSession,
}

func delegationMembership(ev DelegationEvidence) (bool, []string) {
	var missing []string
	for _, name := range membershipUnknowns {
		if hasEvidenceUnknown(ev.Unknown, name) {
			missing = append(missing, name)
		}
	}
	return len(missing) == 0, missing
}

func knownInputWait(in DelegationActivityInput) string {
	if in.WaitDetail != "" {
		return in.WaitDetail
	}
	switch in.WaitKind {
	case "":
		return ""
	case "answer":
		return "waiting for answer"
	case "tasks", "job", "job_join":
		return "waiting for async task"
	case "schedule", "wake":
		return "waiting for scheduled wake"
	case "retry":
		return "waiting for a retry"
	case "dependency":
		return "waiting for dependency"
	case "cancellation", "cancelling":
		return "waiting for cancellation"
	default:
		return "waiting for " + in.WaitKind
	}
}

func outstandingToolWaitAny(analyses []delegationWorkerAnalysis) string {
	for i := range analyses {
		if reason := outstandingToolWait(&analyses[i]); reason != "" {
			return reason
		}
	}
	return ""
}

func workerPartsKnown(analyses []delegationWorkerAnalysis) bool {
	for i := range analyses {
		if hasEvidenceUnknown(analyses[i].worker.Unknown, EvidenceUnknownParts) {
			return false
		}
	}
	return true
}

func outstandingToolWait(named *delegationWorkerAnalysis) string {
	if named == nil || !named.knownParts {
		return ""
	}
	for i := len(named.messages) - 1; i >= 0; i-- {
		m := named.messages[i]
		if m.Role != "assistant" || m.Summary {
			continue
		}
		if canceledMessage(m) {
			return ""
		}
		calls := callsOfMessage(m)
		if len(calls) == 0 {
			return ""
		}
		for _, call := range calls {
			if !resultAfter(named.messages, i, call.CallID) {
				return delegationToolBucket(call.ToolName) + " awaiting result"
			}
		}
		return ""
	}
	return ""
}

func resultAfter(msgs []EvidenceMessage, idx int, callID string) bool {
	for i := idx + 1; i < len(msgs); i++ {
		for _, part := range msgs[i].Parts {
			if part.Kind == "tool_result" && part.CallID == callID {
				return true
			}
		}
	}
	return false
}

type delegationWorkerAnalysis struct {
	worker         EvidenceWorker
	messages       []EvidenceMessage
	activity       int64
	hasActivity    bool
	knownMessages  bool
	knownParts     bool
	calls          []delegationCall
	callsKnown     bool
	legacyStraddle bool
}

type delegationCall struct {
	messageID      string
	callID         string
	name           string
	issuedAt       int64
	stamped        bool
	recorded       int64
	recordedUpdate int64
}

func analyzeDelegationWorker(w EvidenceWorker, now int64) delegationWorkerAnalysis {
	a := delegationWorkerAnalysis{worker: w}
	a.knownMessages = !hasEvidenceUnknown(w.Unknown, EvidenceUnknownMessageRows) &&
		!hasEvidenceUnknown(w.Unknown, EvidenceUnknownRead)
	a.knownParts = a.knownMessages && !hasEvidenceUnknown(w.Unknown, EvidenceUnknownParts)
	a.callsKnown = a.knownParts
	a.messages = append(a.messages, w.Messages...)
	sortDelegationMessages(a.messages)
	for _, m := range a.messages {
		if m.Summary || m.NoticeKind != "" || m.Role == "user" || m.Role == "system" {
			continue
		}
		ts := m.CreatedAt
		if m.UpdatedAt > ts {
			ts = m.UpdatedAt
		}
		if ts > a.activity {
			a.activity = ts
			a.hasActivity = true
		}
	}

	seen := map[string]bool{}
	for _, m := range a.messages {
		if m.Summary || m.Role != "assistant" {
			continue
		}
		canceled := false
		if a.knownParts {
			for _, part := range m.Parts {
				if part.Kind == "finish" && !part.Partial && part.FinishReason == "canceled" {
					canceled = true
				}
			}
		}
		if canceled {
			continue
		}
		for _, part := range m.Parts {
			if part.Kind != "tool_call" || !part.Finished || part.CallID == "" {
				continue
			}
			key := m.ID + "\x00" + part.CallID
			if seen[key] {
				continue
			}
			seen[key] = true
			call := delegationCall{
				messageID:      m.ID,
				callID:         part.CallID,
				name:           part.ToolName,
				recorded:       m.CreatedAt,
				recordedUpdate: m.UpdatedAt,
			}
			if part.IssuedAt > 0 {
				call.issuedAt = part.IssuedAt
				call.stamped = true
			} else {
				call.issuedAt = m.CreatedAt
				if m.CreatedAt < now-int64(DelegationCountWindow/time.Second) && m.UpdatedAt >= now-int64(DelegationCountWindow/time.Second) {
					a.legacyStraddle = true
				}
			}
			a.calls = append(a.calls, call)
		}
	}
	return a
}

func sortDelegationMessages(msgs []EvidenceMessage) {
	sort.SliceStable(msgs, func(i, j int) bool {
		if msgs[i].CreatedAt != msgs[j].CreatedAt {
			return msgs[i].CreatedAt < msgs[j].CreatedAt
		}
		return msgs[i].RowID < msgs[j].RowID
	})
}

func freshestWorker(analyses []delegationWorkerAnalysis) *delegationWorkerAnalysis {
	var named *delegationWorkerAnalysis
	for i := range analyses {
		a := &analyses[i]
		if !a.hasActivity {
			continue
		}
		if named == nil || a.activity > named.activity ||
			(a.activity == named.activity && a.worker.SessionID < named.worker.SessionID) {
			named = a
		}
	}
	return named
}

func aliveFact(alive map[string]bool, a *delegationWorkerAnalysis) any {
	if a == nil {
		return "unknown"
	}
	if v, ok := alive[a.worker.SessionID]; ok {
		return v
	}
	return "unknown"
}

func allWorkersAlive(analyses []delegationWorkerAnalysis, alive map[string]bool) bool {
	for _, a := range analyses {
		if v, ok := alive[a.worker.SessionID]; !ok || !v {
			return false
		}
	}
	return len(analyses) > 0
}

func namedLastTool(named *delegationWorkerAnalysis, now int64) *DelegationToolRef {
	if named == nil || !named.callsKnown {
		return nil
	}
	start := now - int64(DelegationCountWindow/time.Second)
	var newest *delegationCall
	for i := range named.calls {
		call := &named.calls[i]
		if call.issuedAt < start || call.issuedAt > now {
			continue
		}
		if newest == nil || call.issuedAt > newest.issuedAt ||
			(call.issuedAt == newest.issuedAt && call.callID > newest.callID) {
			newest = call
		}
	}
	if newest == nil {
		return nil
	}
	basis := "recorded"
	if newest.stamped {
		basis = "issued"
	}
	return &DelegationToolRef{
		Name:  newest.name,
		AgeS:  max(now-newest.issuedAt, 0),
		Basis: basis,
	}
}

func namedModelStep(named *delegationWorkerAnalysis, now int64, alive any) *DelegationModelStep {
	if named == nil || !named.knownMessages {
		return nil
	}
	var latest *EvidenceMessage
	for i := range named.messages {
		m := &named.messages[i]
		if m.Role == "assistant" && !m.Summary {
			latest = m
		}
	}
	if latest == nil || latest.HasFinishedAt {
		return nil
	}
	recordTime := latest.CreatedAt
	if latest.UpdatedAt > recordTime {
		recordTime = latest.UpdatedAt
	}
	step := &DelegationModelStep{State: "waiting"}
	switch v := alive.(type) {
	case bool:
		if !v {
			step.State = "interrupted"
			step.Seconds = max(now-recordTime, 0)
			return step
		}
	case string:
		step.State = "unknown"
		step.Seconds = max(now-recordTime, 0)
		return step
	}
	if !named.knownParts {
		step.State = "unknown"
		step.Seconds = max(now-recordTime, 0)
		return step
	}
	var reasoningStart int64
	for _, part := range latest.Parts {
		switch part.Kind {
		case "text":
			step.State = "writing"
			step.Tool = ""
		case "reasoning":
			if part.ReasoningFinishedAt == 0 {
				step.State = "reasoning"
				step.Tool = ""
				reasoningStart = part.ReasoningStartedAt
			}
		case "tool_call":
			if !part.Finished {
				step.State = "tool_input"
				step.Tool = part.ToolName
				reasoningStart = 0
			}
		}
	}
	start := latest.CreatedAt
	if step.State == "reasoning" && reasoningStart > 0 {
		start = reasoningStart
	}
	step.Seconds = max(now-start, 0)
	return step
}

func stepActive(step *DelegationModelStep) bool {
	if step == nil {
		return false
	}
	switch step.State {
	case "waiting", "reasoning", "writing", "tool_input":
		return true
	}
	return false
}

func callsMixKnown(analyses []delegationWorkerAnalysis) bool {
	for i := range analyses {
		if !analyses[i].callsKnown || analyses[i].legacyStraddle {
			return false
		}
	}
	return true
}

func delegationCallMix(analyses []delegationWorkerAnalysis, now int64, known bool) *DelegationCallMix {
	if !known {
		return nil
	}
	start := now - int64(DelegationCountWindow/time.Second)
	mix := &DelegationCallMix{}
	seen := map[string]bool{}
	for i := range analyses {
		for _, call := range analyses[i].calls {
			if !call.stamped && call.recorded < start && call.recordedUpdate >= start {
				return nil
			}
			if call.issuedAt < start || call.issuedAt > now {
				continue
			}
			key := analyses[i].worker.SessionID + "\x00" + call.messageID + "\x00" + call.callID
			if seen[key] {
				continue
			}
			seen[key] = true
			switch delegationToolBucket(call.name) {
			case "read":
				mix.Read++
			case "write":
				mix.Write++
			case "command":
				mix.Command++
			case "delegation":
				mix.Delegation++
			default:
				mix.Other++
			}
		}
	}
	return mix
}

func delegationToolBucket(name string) string {
	switch name {
	case "view", "grep", "glob", "ls", "git_read", "fs_read", "fs_grep", "fs_find",
		"fs_list", "fetch", "sourcegraph", "web_search", "rush_info", "rush_logs",
		"list_mcp_resources", "read_mcp_resource":
		return "read"
	case "edit", "multiedit", "write", "fs_replace", "fs_write", "fs_write_lines",
		"fs_delete", "download":
		return "write"
	case "bash", "run_command":
		return "command"
	case "agent", "agentic_fetch", "batch_run", "batch_add", "batch_status",
		"batch_output", "batch_stop", "await_tasks", "ask_question", "inspect_agent",
		"inject_agent", "stop_agent", "read_delegation_transcript":
		return "delegation"
	}
	return "other"
}

func workerMessageCounts(analyses []delegationWorkerAnalysis, now, window int64) *int {
	for i := range analyses {
		if !analyses[i].knownMessages {
			return nil
		}
	}
	start := now - window
	var n int
	for i := range analyses {
		for _, m := range analyses[i].messages {
			if m.CreatedAt >= start && m.CreatedAt <= now {
				n++
			}
		}
	}
	return &n
}

func namedLastGap(analyses []delegationWorkerAnalysis, named *delegationWorkerAnalysis, now int64) *int64 {
	if named == nil {
		return nil
	}
	gaps, known := workerGaps(named, now)
	if !known || len(gaps) == 0 {
		return nil
	}
	last := gaps[len(gaps)-1].seconds
	return &last
}

func maxCompletedGap(analyses []delegationWorkerAnalysis, now int64) (*int64, bool) {
	var maximum int64
	found := false
	for i := range analyses {
		gaps, known := workerGaps(&analyses[i], now)
		if !known {
			return nil, false
		}
		for _, gap := range gaps {
			if !found || gap.seconds > maximum {
				maximum = gap.seconds
				found = true
			}
		}
	}
	if !found {
		return nil, true
	}
	return &maximum, true
}

// workerGaps pairs a step's last tool result with the next step's first issued call; missing result_at or stamps means unknown. A step provably older than the window is skipped instead.
type delegationGap struct{ seconds int64 }

func workerGaps(a *delegationWorkerAnalysis, now int64) ([]delegationGap, bool) {
	if !a.knownParts || !a.knownMessages {
		return nil, false
	}
	start := now - int64(DelegationGapWindow/time.Second)
	var gaps []delegationGap
	for i := 0; i < len(a.messages); i++ {
		if a.messages[i].Role != "assistant" || a.messages[i].Summary {
			continue
		}
		j := i + 1
		for j < len(a.messages) && a.messages[j].Role == "tool" {
			j++
		}
		if j >= len(a.messages) {
			break
		}
		if a.messages[j].Role != "assistant" || a.messages[j].Summary {
			i = j - 1
			continue
		}
		prevCalls := callsOfMessage(a.messages[i])
		nextCalls := callsOfMessage(a.messages[j])
		if len(prevCalls) == 0 || len(nextCalls) == 0 {
			i = j - 1
			continue
		}
		// Call ids may be reused across steps; only this step's tool rows count.
		stepResults := map[string]int64{}
		prevNewest := a.messages[i].CreatedAt
		for k := i + 1; k < j; k++ {
			for _, part := range a.messages[k].Parts {
				if part.Kind == "tool_result" && part.CallID != "" && part.ResultAt > 0 {
					prevNewest = max(prevNewest, part.ResultAt)
					if part.ResultAt > stepResults[part.CallID] {
						stepResults[part.CallID] = part.ResultAt
					}
				}
			}
		}
		// A step provably older than the window cannot make the pair unknown: skip it.
		for _, call := range prevCalls {
			prevNewest = max(prevNewest, call.IssuedAt)
		}
		if prevNewest > 0 && prevNewest < start {
			i = j - 1
			continue
		}
		var lastResult int64
		for _, call := range prevCalls {
			at, ok := stepResults[call.CallID]
			if !ok || at <= 0 {
				return nil, false
			}
			lastResult = max(lastResult, at)
		}
		firstIssued := int64(1 << 62)
		for _, call := range nextCalls {
			if call.IssuedAt <= 0 {
				return nil, false
			}
			firstIssued = min(firstIssued, call.IssuedAt)
		}
		if lastResult >= start && lastResult <= now && firstIssued >= start && firstIssued <= now && firstIssued >= lastResult {
			gaps = append(gaps, delegationGap{seconds: firstIssued - lastResult})
		}
		i = j - 1
	}
	return gaps, true
}

func canceledMessage(m EvidenceMessage) bool {
	for _, part := range m.Parts {
		if part.Kind == "finish" && !part.Partial && part.FinishReason == "canceled" {
			return true
		}
	}
	return false
}

func callsOfMessage(m EvidenceMessage) []EvidencePart {
	// A canceled step never ran its calls: exclude the whole step.
	if canceledMessage(m) {
		return nil
	}
	var out []EvidencePart
	for _, part := range m.Parts {
		if part.Kind == "tool_call" && part.Finished && part.CallID != "" {
			out = append(out, part)
		}
	}
	return out
}

func fillDelegationDetails(out *DelegationActivity, analyses []delegationWorkerAnalysis, named *delegationWorkerAnalysis, in DelegationActivityInput) {
	unknown := append([]string(nil), in.Evidence.Unknown...)
	if !workerPartsKnown(analyses) {
		unknown = append(unknown, EvidenceUnknownParts)
	}
	if out.Live == nil {
		// Incomplete membership makes every cross-worker aggregate unknown.
		unknown = append(unknown, "messages", "calls_60m", "gap_30m")
	} else {
		if !callsMixKnown(analyses) {
			unknown = append(unknown, "calls_60m")
		}
		out.Messages10m = workerMessageCounts(analyses, in.Now, int64(DelegationRecentWindow/time.Second))
		if out.Messages10m == nil {
			unknown = append(unknown, "messages")
		}
		out.Messages60m = workerMessageCounts(analyses, in.Now, int64(DelegationCountWindow/time.Second))
		mixKnown := callsMixKnown(analyses)
		out.Calls60m = delegationCallMix(analyses, in.Now, mixKnown)
		last, gapsKnown := maxCompletedGap(analyses, in.Now)
		if gapsKnown {
			out.LastGap30mS = namedLastGap(analyses, named, in.Now)
			out.MaxGap30mS = last
		} else {
			unknown = append(unknown, "gap_30m")
		}
	}
	if named != nil {
		alive := aliveFact(in.Alive, named)
		worker := &DelegationActivityWorker{
			ID:    named.worker.SessionID,
			Hash:  cliout.Short(coresession.HashID(named.worker.SessionID)),
			Phase: "unknown",
			Alive: alive,
		}
		if v, ok := alive.(bool); ok {
			if v {
				worker.Phase = "turn"
			} else {
				worker.Phase = "finished"
			}
		}
		if named.hasActivity {
			age := max(in.Now-named.activity, 0)
			worker.ActivityAgeS = &age
		}
		worker.LastTool = namedLastTool(named, in.Now)
		worker.ModelStep = namedModelStep(named, in.Now, alive)
		out.Worker = worker
	}
	out.UnknownFields = uniqueStrings(unknown)
	out.Complete = out.Complete && len(out.UnknownFields) == 0
}

func uniqueStrings(names []string) []string {
	if len(names) == 0 {
		return nil
	}
	sort.Strings(names)
	out := names[:0]
	for _, name := range names {
		if len(out) == 0 || out[len(out)-1] != name {
			out = append(out, name)
		}
	}
	return out
}
