package batchlife

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// BatchNodeStateLive mirrors the store's live-state vocabulary.
func BatchNodeStateLive(state string) bool {
	switch state {
	case "pending", "starting", "running", "cancelling":
		return true
	}
	return false
}

// ParseBatchQuestionMarker extracts (nodeID, token) from a child-question
// notice text whose header line is the production marker written by
// batchCoordinatorQuestionPublisher (batch_install_question.go):
// "[batch-question node=X token=N sequence=S depth=D child=C]". A text
// without a parseable marker (or token 0, which the publisher never writes)
// is not counted. The token parses straight into int64 -- the batch_nodes
// token column's type -- so no unbounded uint64->int64 conversion exists
// (CodeQL go/integer-conversion).
func ParseBatchQuestionMarker(text string) (string, int64, bool) {
	if !strings.HasPrefix(text, "[batch-question ") {
		return "", 0, false
	}
	header := strings.TrimPrefix(text, "[batch-question ")
	if idx := strings.Index(header, "]"); idx >= 0 {
		header = header[:idx]
	}
	var node string
	var token int64
	for _, field := range strings.Fields(header) {
		name, value, ok := strings.Cut(field, "=")
		if !ok {
			continue
		}
		switch name {
		case "node":
			node = value
		case "token":
			t, err := strconv.ParseInt(value, 10, 64)
			if err != nil {
				return "", 0, false
			}
			token = t
		}
	}
	if node == "" || token == 0 {
		return "", 0, false
	}
	return node, token, true
}

// BatchQuestionMarkerChild extracts the child session field ("child=C") of a
// published question marker header; "" when absent. The companion of
// ParseBatchQuestionMarker, which deliberately keeps its session-package
// twin's signature.
func BatchQuestionMarkerChild(text string) string {
	if !strings.HasPrefix(text, "[batch-question ") {
		return ""
	}
	header := strings.TrimPrefix(text, "[batch-question ")
	if idx := strings.Index(header, "]"); idx >= 0 {
		header = header[:idx]
	}
	for _, field := range strings.Fields(header) {
		if name, value, ok := strings.Cut(field, "="); ok && name == "child" {
			return value
		}
	}
	return ""
}

// exactCapableSink wraps the production legacy mailbox sink with the
// OPTIONAL exact parked-question answerer (opt-in ExactModelAnswer). The
// value satisfies both BatchHeldAnswerSink (delegated) and
// BatchExactQuestionAnswerer, so the coordinator's type assertion sees the
// exact capability without a second binding entry.
type exactCapableSink struct {
	BatchHeldAnswerSink
	exact *ExactAnswerSink
}

// AnswerExact implements BatchExactQuestionAnswerer over the wrapped exact
// sink.
func (s *exactCapableSink) AnswerExact(ctx context.Context, owner string, addr ExactQuestionAddress, text string) (ExactAnswerResult, error) {
	return s.exact.AnswerExact(ctx, owner, addr, text)
}

// DurableOnly reports that live holds keep their child-only answer.
func (s *exactCapableSink) DurableOnly() bool { return s.exact.deps.DurableOnly }

// ExactOnly reports that every held question is answered by its exact address
// only: an exact answerer is installed and it does not leave live holds alone.
func ExactOnly(exact BatchExactQuestionAnswerer) bool {
	if exact == nil {
		return false
	}
	scoped, ok := exact.(interface{ DurableOnly() bool })
	return !ok || !scoped.DurableOnly()
}

// NewBatchHeldAnswerSinkExact builds the production sink plus the exact
// answerer as ONE binding value. Nil required exact deps fail closed (the
// caller then installs the legacy sink alone); the legacy half is built
// first so an exact construction failure never disturbs the legacy path.
func NewBatchHeldAnswerSinkExact(writer *sql.DB, runner BatchInjectRunner, exact ExactAnswerDeps) (BatchHeldAnswerSink, error) {
	legacy, err := NewBatchHeldAnswerSink(writer, runner)
	if err != nil {
		return nil, err
	}
	exactSink, err := NewExactAnswerSink(exact)
	if err != nil {
		return nil, err
	}
	return &exactCapableSink{BatchHeldAnswerSink: legacy, exact: exactSink}, nil
}

// RouteHeldAnswerSink makes a sink of this package answer each owner in its
// database; route returns a nil writer for a shared owner.
func RouteHeldAnswerSink(sink BatchHeldAnswerSink, route func(context.Context, string) (*sql.DB, func(), error)) BatchHeldAnswerSink {
	legacy := sink
	if exact, ok := sink.(*exactCapableSink); ok {
		legacy = exact.BatchHeldAnswerSink
	}
	if s, ok := legacy.(*batchHeldAnswerStoreSink); ok {
		s.route = route
	}
	return sink
}

// on returns the writer holding owner's questions.
func (s *batchHeldAnswerStoreSink) on(ctx context.Context, owner string) (*sql.DB, func(), error) {
	if s.route == nil {
		return s.writer, func() {}, nil
	}
	writer, release, err := s.route(ctx, owner)
	if err != nil {
		return nil, nil, err
	}
	if writer == nil {
		writer = s.writer
	}
	return writer, release, nil
}

type expectedHeldKey struct{}

type expectedHeld struct {
	node            string
	token, sequence int64
}

var errBatchHeldAddressMismatch = errors.New("batch inject bridge: address is not the current held question")

// ExpectHeldQuestion restricts DeliverHeldAnswer to this one question. The
// sink checks it on the question it is about to answer, so nothing can change
// between the check and the delivery.
func ExpectHeldQuestion(ctx context.Context, node string, token, sequence int64) context.Context {
	return context.WithValue(ctx, expectedHeldKey{}, expectedHeld{node: node, token: token, sequence: sequence})
}

func expectedHeldQuestion(ctx context.Context, node string, token int64, sequence uint64) bool {
	want, ok := ctx.Value(expectedHeldKey{}).(expectedHeld)
	return !ok || want == expectedHeld{node: node, token: token, sequence: int64(sequence)}
}

// AddressedAnswerResult words the outcome of an exact-addressed answer to a
// live question on a binding without the exact capability.
func AddressedAnswerResult(fact BatchHeldQuestionFact, err error) (string, error) {
	if errors.Is(err, ErrBatchHeldAnswerNone) || errors.Is(err, errBatchHeldAddressMismatch) {
		return "", fmt.Errorf("%w: nothing was delivered. Call inject_agent again with child_session_id and message only (no exact_* fields) to answer the child's current question; inspect_agent's held_question shows it", err)
	}
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(
		"Answer delivered to the held question of the existing batch node %s (token %d, depth %d); the sub-agent continues in the SAME batch execution - no new generation.",
		fact.NodeID, fact.Token, fact.Depth,
	), nil
}

// ExactRefusalNext says what to send after a refused exact address.
func ExactRefusalNext(exactOnly bool) string {
	if exactOnly {
		return "; take the exact_* fields from inspect_agent's held_question again"
	}
	return "; read inspect_agent's held_question again: if it has no route_revision, send child_session_id and message only (no exact_* fields)"
}

// StoredQuestionNext says who can answer a stored (durable) question.
func StoredQuestionNext(exactInstalled bool) string {
	if exactInstalled {
		return "inspect_agent's held_question gives the exact_* address"
	}
	return "this process cannot answer a stored question; tell the person what is asked and end your turn"
}
