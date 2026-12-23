// Fork-only file: `rush result` staleness detection and --reconstruct.
//
// Stale detection: the run's latest envelope is <main>/.rush/stdin/<id>.out;
// when a newer `rush run` attempt starts it archives the previous latest as
// <id>.<start-stamp>.out (internal/serve/cmd/run/run_worktree.go). There is
// no durable run-start record that a pure-file-read command could consult:
// the session lock file (<dataDir>/locks/session-<id>.lock) records no
// run-start timestamp - `acquired_at_unix` in `rush sessions locks` is just
// the heartbeat-touched file mtime - and lock files legitimately persist
// between turns and after crashes, so their presence does not prove a run
// is in flight (deciding that requires the full PID-liveness and heartbeat
// verdict machinery). So the archive timestamp — which IS the start time of the run that
// superseded the archived envelope — is the staleness oracle: the latest
// file is stale when its mtime predates the newest archive stamp, and the
// newest archive is reported (still stale) when no latest file exists.
//
// --reconstruct builds a minimal result envelope for a session whose driver
// is gone: the session store (read-only, migrations disabled) provides the
// session row, the top-level ancestor's newest assistant text and the
// session's usage totals; the session's workspace (recorded durably in the
// row's workspace_root by the session service) provides `git status
// --porcelain=v1` changed files. Reads only: no store writes, no worktree
// writes, no network, all work under a bounded context.
package reports

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/sys/gitcmd"
	cliout "github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit/out"
	wtree "github.com/PHPCraftdream/rush/internal/serve/cmd/run/wtree"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/db/storepath"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/spf13/cobra"
)

// resultArchiveTimeLayout is the timestamp format run_worktree.go embeds in
// archived envelope names.
const resultArchiveTimeLayout = "20060102T150405.000000000Z"

// resultReconstructTextLimit caps the reconstructed last_text.
const resultReconstructTextLimit = 4000

// resultReconstructTimeout bounds every store and git read of --reconstruct.
const resultReconstructTimeout = 10 * time.Second

// resultStaleness states whether the envelope file that was read is the
// newest attempt of its session. Stale serializes as the JSON key "stale"
// (present only when true, omitempty); Reason explains the verdict in text
// output.
type resultStaleness struct {
	Stale  bool
	Reason string
}

// resultStalenessFor classifies an envelope file path. A file whose name
// carries an archive stamp is by definition not the newest attempt (the
// newest attempt is always the un-stamped latest file). Otherwise the file's
// mtime is compared against the newest archive stamp of the same session in
// the same directory: the stamp is the start time of the run that superseded
// the archived envelope, so a latest file older than it was superseded by a
// newer run whose envelope never landed. A file with no archives at all is
// fresh.
func resultStalenessFor(path string) resultStaleness {
	base := filepath.Base(path)
	if stamp, ok := resultArchiveStampOf(base); ok {
		return resultStaleness{Stale: true, Reason: "no latest envelope for this session; showing archived attempt " +
			stamp.UTC().Format(resultArchiveTimeLayout) +
			" (the run that superseded it never wrote a latest envelope)"}
	}
	id, ok := resultSessionIDOfEnvelopeName(base)
	if !ok {
		return resultStaleness{}
	}
	archives := resultArchiveStamps(filepath.Dir(path), id)
	if len(archives) == 0 {
		return resultStaleness{}
	}
	newest := archives[len(archives)-1]
	st, err := os.Stat(path)
	if err != nil {
		return resultStaleness{}
	}
	if !st.ModTime().After(newest) {
		return resultStaleness{Stale: true, Reason: "this envelope predates the newest archived attempt " +
			newest.UTC().Format(resultArchiveTimeLayout) +
			" (a newer run started but its envelope never became the latest file)"}
	}
	return resultStaleness{}
}

// resultArchiveStampOf extracts the archive timestamp from a file named
// <id>.<stamp>.out. The stamp itself contains a dot, so the candidate is
// taken positionally: the last 27 characters (<dot> + the 26-character
// stamp) must parse as the archive layout.
func resultArchiveStampOf(base string) (time.Time, bool) {
	name := strings.TrimSuffix(base, ".out")
	if name == base || len(name) < 27 || name[len(name)-27] != '.' {
		return time.Time{}, false
	}
	stamp := name[len(name)-26:]
	parsed, err := time.Parse(resultArchiveTimeLayout, stamp)
	if err != nil || parsed.UTC().Format(resultArchiveTimeLayout) != stamp {
		return time.Time{}, false
	}
	return parsed, true
}

// resultSessionIDOfEnvelopeName returns the session id of an envelope file
// name, or false when the name does not look like <id>.out at all.
func resultSessionIDOfEnvelopeName(base string) (string, bool) {
	if !strings.HasSuffix(base, ".out") {
		return "", false
	}
	id := strings.TrimSuffix(base, ".out")
	if id == "" || strings.ContainsAny(id, `/\`) {
		return "", false
	}
	return id, true
}

// resultArchiveStamps returns the sorted archive timestamps of session id in
// dir, oldest first.
func resultArchiveStamps(dir, id string) []time.Time {
	matches, err := filepath.Glob(filepath.Join(dir, id+".*.out"))
	if err != nil {
		return nil
	}
	var stamps []time.Time
	for _, m := range matches {
		if stamp, ok := resultArchiveStampOf(filepath.Base(m)); ok {
			stamps = append(stamps, stamp)
		}
	}
	for i := 1; i < len(stamps); i++ {
		for j := i; j > 0 && stamps[j].Before(stamps[j-1]); j-- {
			stamps[j], stamps[j-1] = stamps[j-1], stamps[j]
		}
	}
	return stamps
}

// resultReconstructedFile is one entry of the reconstructed changed-file
// list, mirroring app/apprun/review.ChangedFile's shape.
type resultReconstructedFile struct {
	Path   string `json:"path"`
	Status string `json:"status"`         // added | modified | deleted | renamed
	From   string `json:"from,omitempty"` // rename source when Status == renamed
}

// resultReconstructedUsage is the usage block reconstructed from the
// session row's totals.
type resultReconstructedUsage struct {
	TotalTokens int64   `json:"total_tokens"`
	CostUSD     float64 `json:"cost_usd"`
}

// resultReconstructed is the envelope --reconstruct emits. Nothing here
// claims what the store and worktree cannot prove: every fact that died
// with the driver is listed in NotEstablished instead of guessed.
type resultReconstructed struct {
	SessionID     string `json:"session_id"`
	Reconstructed bool   `json:"reconstructed"`
	// ExitReason is always "unknown": the driver that knew it is gone.
	ExitReason        string                    `json:"exit_reason"`
	LastText          string                    `json:"last_text,omitempty"`
	LastTextTruncated bool                      `json:"last_text_truncated,omitempty"`
	Usage             *resultReconstructedUsage `json:"usage,omitempty"`
	ChangedFiles      []resultReconstructedFile `json:"changed_files,omitempty"`
	NotEstablished    []string                  `json:"not_established,omitempty"`
}

// runResultReconstruct is the --reconstruct entry point.
func runResultReconstruct(cmd *cobra.Command, sessionID string, asJSON bool) error {
	if strings.ContainsAny(sessionID, `/\*?[]`) || sessionID == "." || sessionID == ".." {
		return fmt.Errorf("--reconstruct requires a session id, not an envelope path")
	}
	ctx, cancel := context.WithTimeout(context.Background(), resultReconstructTimeout)
	defer cancel()
	rec := reconstructResultEnvelope(ctx, cmd, sessionID)
	out := cmd.OutOrStdout()
	if asJSON {
		b, err := json.Marshal(rec)
		if err != nil {
			return err
		}
		out.Write(b)
		_, err = io.WriteString(out, "\n")
		return err
	}
	writeResultReconstructText(out, rec)
	return nil
}

// reconstructResultEnvelope assembles the envelope. Every failure to
// establish a fact is recorded in NotEstablished, never guessed away.
func reconstructResultEnvelope(ctx context.Context, cmd *cobra.Command, sessionID string) *resultReconstructed {
	rec := &resultReconstructed{SessionID: sessionID, Reconstructed: true, ExitReason: "unknown"}
	notEst := []string{
		"exit reason: unknown (driver gone)",
		"review: unavailable (driver gone)",
		"warnings: unavailable (driver gone)",
		"duration: unavailable (driver gone)",
	}

	dataDir := resultReconstructDataDir(cmd)
	mainRoot, mainRootErr := cliout.MainCheckoutRoot()

	sess, q, release, found := resultOpenSessionRow(ctx, dataDir, mainRoot, sessionID)
	if release != nil {
		defer release()
	}
	if !found {
		notEst = append(notEst, "session row: not found in the session store (no readable store for this session)")
		rec.NotEstablished = resultAttachWorktreeFiles(ctx, rec, "", mainRoot, sessionID, notEst)
		return rec
	}

	// The envelope describes the run of the requested session, but its
	// answer is the TOP-LEVEL session's: child sessions' text is never
	// the run's final answer.
	root := sess
	for depth := 0; root.ParentSessionID.Valid && depth < 64; depth++ {
		parent, err := q.GetSessionByID(ctx, root.ParentSessionID.String)
		if err != nil {
			notEst = append(notEst, "parent_session_id: unresolvable (parent row missing)")
			break
		}
		root = parent
	}
	rec.LastText, rec.LastTextTruncated = resultRootLastAssistantText(ctx, q, root.ID)
	if rec.LastText == "" {
		notEst = append(notEst, "last_text: unavailable (no assistant text in the top-level session)")
	}
	if root.PromptTokens != 0 || root.CompletionTokens != 0 || root.Cost != 0 {
		rec.Usage = &resultReconstructedUsage{
			TotalTokens: root.PromptTokens + root.CompletionTokens,
			CostUSD:     root.Cost,
		}
	} else {
		notEst = append(notEst, "usage: unavailable (no totals recorded in the session store)")
	}

	workspace := resultSessionWorkspace(sess, mainRoot, sessionID, mainRootErr == nil)
	rec.NotEstablished = resultAttachWorktreeFiles(ctx, rec, workspace, mainRoot, sessionID, notEst)
	return rec
}

// resultReconstructDataDir resolves the shared store's data directory the
// same way every CLI command does (--data-dir over config resolution).
func resultReconstructDataDir(cmd *cobra.Command) string {
	dataFlag := ""
	if f := cmd.Flags().Lookup("data-dir"); f != nil {
		dataFlag = f.Value.String()
	} else if f := cmd.InheritedFlags().Lookup("data-dir"); f != nil {
		dataFlag = f.Value.String()
	}
	dir, err := config.ResolveDataDirectory(workspaceCwd(cmd), dataFlag)
	if err != nil {
		return ""
	}
	return dir
}

// resultOpenSessionRow reads the session row from the first readable
// candidate store: the shared store, then the isolated worktree store.
// ConnectRead with migrations disabled: reconstruction must never write.
func resultOpenSessionRow(ctx context.Context, dataDir, mainRoot, sessionID string) (db.Session, *db.Queries, func(), bool) {
	candidates := []string{dataDir}
	if mainRoot != "" {
		candidates = append(candidates, wtree.IsolatedWorktreeStorePath(mainRoot, sessionID))
	}
	for _, dir := range candidates {
		if dir == "" {
			continue
		}
		if _, err := os.Stat(storepath.ActivePath(dir)); err != nil {
			continue
		}
		conn, err := db.ConnectRead(ctx, dir, db.WithMayMigrate(false))
		if err != nil {
			continue
		}
		// Nil unless tree data is switched on; a nil router keeps conn.
		tree := treestore.OpenReadOnly(ctx, dir)
		conns, done, err := tree.RouteRead(ctx, sessionID, treestore.Conns{Write: conn, Read: conn})
		if err != nil {
			_ = tree.Close()
			_ = db.Release(dir)
			continue
		}
		release := func() {
			done()
			_ = tree.Close()
			_ = db.Release(dir)
		}
		q := db.New(conns.Read)
		sess, err := q.GetSessionByID(ctx, sessionID)
		if err != nil {
			release()
			continue
		}
		return sess, q, release, true
	}
	return db.Session{}, nil, nil, false
}

// resultSessionWorkspace resolves the session's working directory: the
// durable workspace_root recorded with the row, falling back to the
// conventional <main>/worktrees/<slug> path run --worktree derives.
func resultSessionWorkspace(sess db.Session, mainRoot, sessionID string, haveMainRoot bool) string {
	if sess.WorkspaceRoot != "" {
		if st, err := os.Stat(sess.WorkspaceRoot); err == nil && st.IsDir() {
			return sess.WorkspaceRoot
		}
	}
	if haveMainRoot {
		p := filepath.Join(mainRoot, wtree.WorktreeDirName, sessionID)
		if st, err := os.Stat(p); err == nil && st.IsDir() {
			return p
		}
	}
	return ""
}

// resultAttachWorktreeFiles fills rec.ChangedFiles from `git status
// --porcelain=v1` in workspace and returns the updated not-established list.
func resultAttachWorktreeFiles(ctx context.Context, rec *resultReconstructed, workspace, mainRoot, sessionID string, notEst []string) []string {
	if workspace == "" {
		hint := ""
		if mainRoot != "" {
			hint = " (looked for " + filepath.Join(mainRoot, wtree.WorktreeDirName, sessionID) + ")"
		}
		return append(notEst, "changed_files: unavailable (session worktree not found"+hint+")")
	}
	files, err := resultGitStatusFiles(ctx, workspace)
	if err != nil {
		return append(notEst, "changed_files: unavailable (git status failed: "+err.Error()+")")
	}
	rec.ChangedFiles = files
	return notEst
}

// resultRootLastAssistantText returns the newest non-empty assistant text of
// the top-level session, capped at resultReconstructTextLimit characters.
func resultRootLastAssistantText(ctx context.Context, q *db.Queries, rootID string) (string, bool) {
	msgs, err := q.ListMessagesBySession(ctx, rootID)
	if err != nil {
		return "", false
	}
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].Role != "assistant" {
			continue
		}
		text := resultMessagePartsText(msgs[i].Parts)
		if strings.TrimSpace(text) == "" {
			continue
		}
		runes := []rune(text)
		if len(runes) > resultReconstructTextLimit {
			return string(runes[:resultReconstructTextLimit]), true
		}
		return text, false
	}
	return "", false
}

// resultMessagePartsText extracts the concatenated text parts of a stored
// message parts payload: a JSON array of {"type":"text","data":{"text":...}}
// wrappers (internal/store/message parts.go's wire shape).
func resultMessagePartsText(partsJSON string) string {
	var raws []json.RawMessage
	if err := json.Unmarshal([]byte(partsJSON), &raws); err != nil {
		return ""
	}
	var texts []string
	for _, raw := range raws {
		var wrapper struct {
			Type string          `json:"type"`
			Data json.RawMessage `json:"data"`
		}
		if err := json.Unmarshal(raw, &wrapper); err != nil {
			continue
		}
		if wrapper.Type != "text" {
			continue
		}
		var data struct {
			Text string `json:"text"`
		}
		if err := json.Unmarshal(wrapper.Data, &data); err != nil {
			continue
		}
		if data.Text != "" {
			texts = append(texts, data.Text)
		}
	}
	return strings.Join(texts, "\n\n")
}

// resultGitStatusFiles maps `git status --porcelain=v1` entries to
// added/modified/deleted/renamed, same vocabulary as review.ChangedFile.
func resultGitStatusFiles(ctx context.Context, dir string) ([]resultReconstructedFile, error) {
	outStr, err := resultGit(ctx, dir, "-c", "core.quotepath=off", "status", "--porcelain=v1")
	if err != nil {
		return nil, err
	}
	var files []resultReconstructedFile
	for _, line := range strings.Split(outStr, "\n") {
		line = strings.TrimRight(line, "\r")
		if len(line) < 4 {
			continue
		}
		x, y, path := line[0], line[1], strings.TrimSpace(line[3:])
		if path == "" {
			continue
		}
		from := ""
		if i := strings.Index(path, " -> "); i >= 0 {
			from, path = path[:i], path[i+4:]
		}
		status := resultStatusOfXY(x, y)
		if status == "" {
			continue
		}
		files = append(files, resultReconstructedFile{Path: path, Status: status, From: from})
	}
	return files, nil
}

// resultStatusOfXY maps one porcelain XY pair. The staged column wins; a
// rename or an untracked pair is recognized from either column.
func resultStatusOfXY(x, y byte) string {
	if x == '?' || y == '?' {
		return "added"
	}
	switch x {
	case 'A':
		return "added"
	case 'D':
		return "deleted"
	case 'R':
		return "renamed"
	case 'M':
		return "modified"
	}
	switch y {
	case 'A':
		return "added"
	case 'D':
		return "deleted"
	case 'R':
		return "renamed"
	case 'M':
		return "modified"
	}
	return ""
}

// resultGit runs one bounded, non-locking git read command in dir, same
// spawn pattern as review.EvidenceGit (gitcmd.Command, GIT_OPTIONAL_LOCKS=0).
func resultGit(ctx context.Context, dir string, args ...string) (string, error) {
	runCtx, cancel := context.WithTimeout(ctx, resultReconstructTimeout)
	defer cancel()
	cmd := gitcmd.Command(runCtx, dir, args...)
	cmd.Env = append(cmd.Env, "GIT_OPTIONAL_LOCKS=0")
	var outBuf strings.Builder
	cmd.Stdout = &outBuf
	cmd.Stderr = io.Discard
	if err := cmd.Run(); err != nil {
		return "", err
	}
	return outBuf.String(), nil
}

// writeResultReconstructText renders the reconstructed envelope. Statements
// about what could NOT be established are printed verbatim from
// NotEstablished: reconstruction never invents a fact.
func writeResultReconstructText(w io.Writer, rec *resultReconstructed) {
	fmt.Fprintf(w, "session: %s\n", rec.SessionID)
	fmt.Fprintf(w, "reconstructed: true\n")
	for _, line := range rec.NotEstablished {
		fmt.Fprintf(w, "%s\n", line)
	}
	if rec.LastText != "" {
		fmt.Fprintf(w, "\nlast text:\n%s\n", rec.LastText)
		if rec.LastTextTruncated {
			fmt.Fprintf(w, "(last text truncated at %d characters)\n", resultReconstructTextLimit)
		}
	}
	if rec.Usage != nil {
		fmt.Fprintf(w, "\nusage: %d tokens, $%s session total\n",
			rec.Usage.TotalTokens,
			strconv.FormatFloat(rec.Usage.CostUSD, 'f', -1, 64))
	}
	if rec.ChangedFiles != nil {
		fmt.Fprintf(w, "\nchanged files:\n")
		for _, f := range rec.ChangedFiles {
			if f.From != "" {
				fmt.Fprintf(w, "- %s %s (from %s)\n", f.Status, f.Path, f.From)
			} else {
				fmt.Fprintf(w, "- %s %s\n", f.Status, f.Path)
			}
		}
	}
}
