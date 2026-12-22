// Command resumebatch answers and continues a batch that
// `rush batch run -f jobs.json --questions durable --json` paused (exit code 6).
// The owner_session_id and root_id of that output are the two flags:
//
//	go run ./sdk/examples/resumebatch -dir ./my-project -session ID -root ID
//
// It must run as the OS user that started the batch. The batch API is a preview.
package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"

	"github.com/PHPCraftdream/rush/sdk"
)

func main() {
	dir := flag.String("dir", ".", "workspace of the paused batch")
	dataDir := flag.String("data-dir", "", "data directory, if the batch used --data-dir")
	session := flag.String("session", "", "owner_session_id of the batch")
	root := flag.String("root", "", "root_id of the batch")
	flag.Parse()

	scope, err := sdk.NewBatchQuestionScope(sdk.BatchQuestionScopeSession, *session)
	if err != nil {
		log.Fatal(err)
	}
	options := sdk.Options{WorkingDir: *dir, DataDir: *dataDir, BatchAnswerer: sdk.BatchAnswererLocalOperator}
	answers := bufio.NewReader(os.Stdin)
	for {
		done, err := round(context.Background(), options, scope, *root, answers)
		if err != nil {
			log.Fatal(err)
		}
		if done {
			return
		}
	}
}

// round answers the waiting questions and resumes once. Each round has its own
// Client: the Client that paused a batch cannot continue it again.
func round(ctx context.Context, options sdk.Options, scope sdk.BatchQuestionScope, root string, answers *bufio.Reader) (bool, error) {
	client, err := sdk.Open(ctx, options)
	if err != nil {
		return false, err
	}
	defer client.Close()

	questions, _, err := client.ListBatchQuestions(ctx, scope, root)
	if err != nil {
		return false, err
	}
	for _, q := range questions {
		if !q.Actionable {
			continue
		}
		fmt.Printf("%s asks: %s %v\n> ", q.NodeID, q.QuestionText, q.Options)
		text, err := answers.ReadString('\n')
		if err != nil {
			return false, fmt.Errorf("read the answer: %w", err)
		}
		ref, err := questionRef(q)
		if err != nil {
			return false, err
		}
		if _, err := client.AnswerBatchQuestion(ctx, scope, ref, strings.TrimSpace(text)); err != nil {
			return false, err
		}
	}

	// The batch runs here, without permission prompts.
	result, err := client.ResumeBatch(ctx, scope, root)
	if err != nil {
		return false, err
	}
	if result.Outcome == sdk.BatchResumePaused {
		return false, nil
	}
	fmt.Printf("batch %s %s (%s)\n", result.RootID, result.State, result.Outcome)
	for _, step := range result.Steps {
		fmt.Printf("%s %s %s\n", step.NodeID, step.State, step.Output)
	}
	return true, nil
}

func questionRef(q sdk.BatchQuestion) (sdk.BatchQuestionRef, error) {
	ref := sdk.BatchQuestionRef{RootID: q.RootID, NodeID: q.NodeID}
	var err error
	if ref.Token, err = strconv.ParseInt(q.Token, 10, 64); err != nil {
		return ref, err
	}
	if ref.Sequence, err = strconv.ParseInt(q.Sequence, 10, 64); err != nil {
		return ref, err
	}
	ref.RouteRevision, err = strconv.ParseInt(q.RouteRevision, 10, 64)
	return ref, err
}
