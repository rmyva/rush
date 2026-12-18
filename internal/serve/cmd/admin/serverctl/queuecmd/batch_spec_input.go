package queuecmd

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/kit/text/ktavcodec"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/spf13/cobra"
)

func readBatchSpec(cmd *cobra.Command) ([]byte, error) {
	name, _ := cmd.Flags().GetString("spec")
	if name == "-" {
		return io.ReadAll(cmd.InOrStdin())
	}
	return os.ReadFile(name)
}

func looksLikeKtav(raw []byte) bool {
	// Only select Ktav when the entire stdin payload is not a valid JSON
	// document. Prefix-based guesses misclassify JSON comments/strings and
	// quoted object keys as Ktav, while valid JSON must remain JSON even if
	// its root later fails the batch schema.
	_, err := ktavcodec.ParseJSONLossless(raw)
	return err != nil
}

// startsWithJSONValue reports whether raw opens with one complete JSON value.
func startsWithJSONValue(raw []byte) bool {
	var v any
	return json.NewDecoder(bytes.NewReader(raw)).Decode(&v) == nil
}

func parseBatchSpec(cmd *cobra.Command) (jobbatch.Spec, error) {
	spec, _, _, err := parseBatchSpecWithDepthAndResumable(cmd)
	return spec, err
}

// batchSpecResumable is the tri-state of the root-level `resumable`
// declaration of a spec document: absent, explicitly false, or explicitly
// true. It is derived from the SAME canonical raw JSON bytes the strict
// parser consumed, and only AFTER that parser accepted the document: the
// strict walker already rejects duplicate, wrong-case, null, non-boolean
// and non-root (`invalid_placement`) spellings, so the second unmarshal
// below sees a document where root `resumable` is a clean boolean at most.
// Opaque `input` payloads are skipped without interpretation by the walker,
// so a `resumable` key nested inside a tool input never counts.
type batchSpecResumable int8

const (
	resumableAbsent batchSpecResumable = iota
	resumableDeclaredFalse
	resumableDeclaredTrue
)

// batchSpecResumableFromRaw reports presence and value of the root-level
// `resumable` key in canonical raw bytes. Call it only on bytes the strict
// parser has already accepted (add validates the wrapper through the same
// parser first, so a resumable key on the Add fragment wrapper — which the
// walker cannot distinguish from a run root — is detected here and refused
// by batchAdd before the wrapper is dropped).
func batchSpecResumableFromRaw(raw []byte) (batchSpecResumable, error) {
	var root struct {
		Resumable *bool `json:"resumable"`
	}
	if err := json.Unmarshal(raw, &root); err != nil {
		return resumableAbsent, err
	}
	if root.Resumable == nil {
		return resumableAbsent, nil
	}
	if *root.Resumable {
		return resumableDeclaredTrue, nil
	}
	return resumableDeclaredFalse, nil
}

// questionsProfile is the typed outcome of resolving the durable-questions
// intake profile from the (optional) --questions flag and the spec's
// root-level resumable declaration.
type questionsProfile int8

const (
	questionsProfileUnattended questionsProfile = iota
	questionsProfileDurable
)

// batchQuestionsError is the command-scoped typed refusal of the
// questions-profile intake checks. Exit code 2 (malformed input) by default;
// batchQuestionsExitUnavailable carries the durable-request refusal (exit 8).
// Stable reason strings, pattern batchAnswerError in batch_questions.go.
type batchQuestionsError struct {
	reason string
	code   int
}

// batchQuestionsExitUnavailable is the exit code of the durable-request
// capability refusal (unavailable); malformed input stays exit 2.
const batchQuestionsExitUnavailable = 8

func (e *batchQuestionsError) Error() string { return e.reason }

// ExitCode is honored by the production exit classifier (out.TokensExitCode).
// The zero code means the exit-2 malformed-input default.
func (e *batchQuestionsError) ExitCode() int {
	if e.code == 0 {
		return 2
	}
	return e.code
}

// resolveQuestionsProfile is the pure resolver: only the literal value
// "durable" is accepted when the flag is present (empty or unknown is a
// typed refusal). Flag omitted: absent or false declaration stays
// unattended, a true declaration requests the durable profile. Flag
// "durable": absent or true declaration is consistent and requests durable;
// a false declaration is a contradiction and is refused. Unspecified is
// never contradictory.
func resolveQuestionsProfile(flagValue string, flagChanged bool, decl batchSpecResumable) (questionsProfile, error) {
	if !flagChanged {
		if decl == resumableDeclaredTrue {
			return questionsProfileDurable, nil
		}
		return questionsProfileUnattended, nil
	}
	if flagValue != "durable" {
		return questionsProfileUnattended, &batchQuestionsError{
			reason: fmt.Sprintf("invalid_spec: invalid --questions value %q", flagValue),
		}
	}
	if decl == resumableDeclaredFalse {
		return questionsProfileUnattended, &batchQuestionsError{
			reason: "invalid_spec: resumable conflicts with --questions=durable",
		}
	}
	return questionsProfileDurable, nil
}

// resolveBatchQuestionsProfile wires the pure resolver into a command:
// commands without the fixture-only --questions flag (the default tree)
// resolve nothing and change nothing. The returned durable flag is recorded
// ONLY into the fixture's result struct by the callers — nothing here
// changes submission, routing or execution.
func resolveBatchQuestionsProfile(cmd *cobra.Command, decl batchSpecResumable) (bool, error) {
	f := cmd.Flags().Lookup("questions")
	if f == nil {
		return false, nil
	}
	profile, err := resolveQuestionsProfile(f.Value.String(), f.Changed, decl)
	if err != nil {
		return false, err
	}
	return profile == questionsProfileDurable, nil
}

// decodeBatchSpecRaw reads the -f spec (file or stdin), selects JSON or
// Ktav by the shared encoding rules and returns canonical JSON bytes.
func decodeBatchSpecRaw(cmd *cobra.Command) ([]byte, error) {
	raw, err := readBatchSpec(cmd)
	if err != nil {
		return nil, err
	}
	format := "json"
	name, _ := cmd.Flags().GetString("spec")
	if name != "-" {
		if strings.EqualFold(filepath.Ext(name), ".ktav") {
			format = "ktav"
		}
	} else if looksLikeKtav(raw) {
		format = "ktav"
	}
	if format == "ktav" {
		tree, decodeErr := ktavcodec.DecodeKtav(raw)
		if decodeErr != nil {
			if name == "-" && startsWithJSONValue(raw) {
				// JSON followed by more input: the JSON diagnosis is the useful one.
				return nil, errors.New("trailing JSON value")
			}
			return nil, decodeErr
		}
		return ktavcodec.ToJSON(tree)
	}
	return raw, nil
}

func parseBatchSpecWithDepth(cmd *cobra.Command) (jobbatch.Spec, int, error) {
	spec, depth, _, err := parseBatchSpecWithDepthAndResumable(cmd)
	return spec, depth, err
}

// parseBatchSpecWithDepthAndResumable is parseBatchSpecWithDepth plus the
// tri-state root `resumable` declaration, extracted from the same canonical
// raw bytes after the strict logic parser has validated the document.
func parseBatchSpecWithDepthAndResumable(cmd *cobra.Command) (jobbatch.Spec, int, batchSpecResumable, error) {
	raw, err := decodeBatchSpecRaw(cmd)
	if err != nil {
		return jobbatch.Spec{}, 0, resumableAbsent, err
	}
	return parseBatchSpecRawParsed(raw)
}

// parseBatchSpecRawParsed is the raw-bytes core shared by the command entry
// points and batchAdd: the stdin/file read already happened, so callers that
// decoded the spec once (add's wrapper pre-check) never re-read the input.
func parseBatchSpecRawParsed(raw []byte) (jobbatch.Spec, int, batchSpecResumable, error) {
	// Logic-enabled strict parser: run and add both accept P1 needs/if on
	// task leaves; the served intake keeps the gated plain parser.
	spec, err := agent.ParseBatchExternalSpecJSONWithLogic(raw)
	if err != nil {
		return jobbatch.Spec{}, 0, resumableAbsent, err
	}
	var root struct {
		MaxAgentDepth *int  `json:"max_agent_depth"`
		Resumable     *bool `json:"resumable"`
	}
	if err := json.Unmarshal(raw, &root); err != nil {
		return jobbatch.Spec{}, 0, resumableAbsent, err
	}
	depth := agent.DefaultAgentDepth
	if root.MaxAgentDepth != nil {
		depth = *root.MaxAgentDepth
	}
	decl, err := batchSpecResumableFromRaw(raw)
	if err != nil {
		return jobbatch.Spec{}, 0, resumableAbsent, err
	}
	return spec, depth, decl, nil
}
