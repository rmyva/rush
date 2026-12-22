package clibatchtest

// A batch paused by `rush batch run` in its own process, continued through the
// public SDK: the same real App, agent leaf executor and fake HTTP provider as
// the CLI tests. Nothing of the runtime is substituted.

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/PHPCraftdream/rush/sdk"
	"github.com/stretchr/testify/require"
)

func (c *durableCLI) openSDK(t *testing.T, answerer sdk.BatchAnswerer) *sdk.Client {
	t.Helper()
	client, err := sdk.Open(context.Background(), sdk.Options{WorkingDir: c.project, DataDir: c.data, BatchAnswerer: answerer})
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func sdkQuestion(t *testing.T, questions []sdk.BatchQuestion, text string) sdk.BatchQuestionRef {
	t.Helper()
	require.Len(t, questions, 1)
	q := questions[0]
	require.Equal(t, text, q.QuestionText)
	require.True(t, q.Actionable)
	number := func(value string) int64 {
		n, err := strconv.ParseInt(value, 10, 64)
		require.NoError(t, err)
		return n
	}
	return sdk.BatchQuestionRef{
		RootID: q.RootID, NodeID: q.NodeID, Token: number(q.Token),
		Sequence: number(q.Sequence), RouteRevision: number(q.RouteRevision),
	}
}

func requireResumeRefused(t *testing.T, err error, reason string) {
	t.Helper()
	var refusal *sdk.BatchResumeRefusal
	require.ErrorAs(t, err, &refusal)
	require.Equal(t, reason, refusal.Reason, err.Error())
}

// Fails if Open stops attaching the park-resume profile (ResumeBatch is refused),
// if the App stops answering as the stamped operator (nothing is listed), if
// BatchResumeOwned stops checking the owner (another session resumes), or if a
// resume Client runs turns.
func TestBatchDurablePausedByCLIResumedThroughSDK(t *testing.T) {
	c := newDurableCLI(t, map[string][]durableTurn{
		"STEP-ONE": {askTurn("Which port?"), askTurn("Which host?"), writeTurn("after-sdk-resume.txt"), sayTurn("step one done")},
	})
	for name, value := range map[string]string{
		"RUSH_GLOBAL_DATA": c.global, "XDG_DATA_HOME": c.global,
		"RUSH_GLOBAL_CONFIG": c.config, "XDG_CONFIG_HOME": c.config,
		"RUSH_PROVIDER_CACHE_ONLY": "1",
	} {
		t.Setenv(name, value)
	}
	ctx := context.Background()

	code, stdout, stderr := c.run(t, "", append(c.submit(t, "parallel", "STEP-ONE"), "--json")...)
	require.Equal(t, 6, code, "stdout: %s\nstderr: %s", stdout, stderr)
	var paused struct {
		RootID         string `json:"root_id"`
		OwnerSessionID string `json:"owner_session_id"`
	}
	require.NoError(t, json.NewDecoder(strings.NewReader(stdout)).Decode(&paused), stdout)
	root := paused.RootID
	scope, err := sdk.NewBatchQuestionScope(sdk.BatchQuestionScopeSession, paused.OwnerSessionID)
	require.NoError(t, err)
	child := c.childSession(t, root+".1")

	// The default Client is unchanged.
	plain := c.openSDK(t, "")
	listed, _, err := plain.ListBatchQuestions(ctx, scope, root)
	require.NoError(t, err)
	require.Empty(t, listed)
	_, err = plain.ResumeBatch(ctx, scope, root)
	requireResumeRefused(t, err, sdk.BatchResumeReasonNotEnabled)
	require.False(t, plain.Close().Forced)

	first := c.openSDK(t, sdk.BatchAnswererLocalOperator)
	_, err = first.Run(ctx, sdk.RunRequest{Prompt: "hello"})
	require.ErrorIs(t, err, sdk.ErrClientResumeOnly)
	_, err = first.RunWithCredentials(ctx, sdk.RunRequest{Prompt: "hello"}, sdk.CredentialSet{})
	require.ErrorIs(t, err, sdk.ErrClientResumeOnly)
	questions, _, err := first.ListBatchQuestions(ctx, scope, root)
	require.NoError(t, err)
	port := sdkQuestion(t, questions, "Which port?")

	foreign, err := sdk.NewBatchQuestionScope(sdk.BatchQuestionScopeSession, "another-session")
	require.NoError(t, err)
	listed, _, err = first.ListBatchQuestions(ctx, foreign, root)
	require.NoError(t, err)
	require.Empty(t, listed)
	_, err = first.AnswerBatchQuestion(ctx, foreign, port, "1")
	require.ErrorIs(t, err, sdk.ErrBatchQuestionNotFound)
	_, err = first.ResumeBatch(ctx, foreign, root)
	requireResumeRefused(t, err, sdk.BatchResumeReasonUnknownRoot)

	_, err = first.AnswerBatchQuestion(ctx, scope, port, "8080")
	require.NoError(t, err)
	require.Len(t, c.provider.seen("STEP-ONE"), 1, "an answer runs nothing")

	result, err := first.ResumeBatch(ctx, scope, root)
	require.NoError(t, err)
	require.Equal(t, sdk.BatchResumePaused, result.Outcome)
	host := sdkQuestion(t, result.Questions, "Which host?")
	_, err = first.AnswerBatchQuestion(ctx, scope, host, "db.local")
	require.NoError(t, err)
	_, err = first.ResumeBatch(ctx, scope, root)
	requireResumeRefused(t, err, sdk.BatchResumeReasonPausedHere)
	require.False(t, first.Close().Forced)

	second := c.openSDK(t, sdk.BatchAnswererLocalOperator)
	result, err = second.ResumeBatch(ctx, scope, root)
	require.NoError(t, err)
	require.Equal(t, sdk.BatchResumeFinished, result.Outcome)
	require.Equal(t, "completed", result.State)
	require.Len(t, result.Steps, 1)
	require.Equal(t, "completed", result.Steps[0].State)
	require.Contains(t, result.Steps[0].Output, "step one done 8080 db.local")
	require.FileExists(t, filepath.Join(c.project, "after-sdk-resume.txt"))
	_, err = second.ResumeBatch(ctx, scope, root)
	requireResumeRefused(t, err, sdk.BatchResumeReasonFinished)

	require.Equal(t, child, c.childSession(t, root+".1"), "the original child session continues")
	c.requireOneResult(t, child, "call-STEP-ONE-0")
	c.requireOneResult(t, child, "call-STEP-ONE-1")
	requests := c.provider.seen("STEP-ONE")
	require.Len(t, requests, 4)
	requireContinued(t, requests[1], "call-STEP-ONE-0", "8080")
	requireContinued(t, requests[2], "call-STEP-ONE-1", "db.local")
}
