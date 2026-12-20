package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"charm.land/catwalk/pkg/catwalk"
	"charm.land/fantasy/providers/openaicompat"
	"github.com/PHPCraftdream/rush/internal/agent/provider/cliprovider"
	"github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/serve/server/server"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

type fixtureState struct {
	Owner          string   `json:"owner"`
	Root           string   `json:"root"`
	GateDir        string   `json:"gateDir"`
	Token          string   `json:"token"`
	Children       []string `json:"children"`
	NoticeNode     string   `json:"noticeNode"`
	SuppressedNode string   `json:"suppressedNode"`
}

var (
	mu                          sync.Mutex
	owner, rootID, gates, token string
	children                    []string
	noticeNode, suppressedNode  string
	noticesSet                  bool
)

func main() {
	if os.Getenv("RUSH_R15B_REAL_BACKEND") != "1" {
		fmt.Fprintln(os.Stderr, "set RUSH_R15B_REAL_BACKEND=1 to run fixture")
		os.Exit(2)
	}
	if len(os.Args) > 1 && os.Args[1] == "--r15b-child" {
		child()
		return
	}
	temp, err := os.MkdirTemp("", "rush-r15b-")
	must(err)
	defer os.RemoveAll(temp)
	data, cfg := filepath.Join(temp, "data"), filepath.Join(temp, "config")
	for _, d := range []string{data, cfg} {
		must(os.MkdirAll(d, 0o700))
	}
	for k, v := range map[string]string{"RUSH_GLOBAL_DATA": data, "RUSH_GLOBAL_CONFIG": cfg, "XDG_DATA_HOME": data, "XDG_CONFIG_HOME": cfg, "RUSH_PROVIDER_CACHE_ONLY": "1", "RUSH_HEARTBEAT_DIR": ""} {
		must(os.Setenv(k, v))
	}
	provider := &fakeLLM{}
	provider.URL = "http://127.0.0.1:60987"
	ps := &http.Server{Addr: "127.0.0.1:60987", Handler: provider}
	go func() { _ = ps.ListenAndServe() }()
	defer ps.Shutdown(context.Background())
	store, err := config.Init(temp, data, false, config.WithCLIModels(cliprovider.AvailableCLIModels))
	must(err)
	store.Config().Providers.Set("openaicompat", config.ProviderConfig{ID: "openaicompat", Type: openaicompat.Name, BaseURL: provider.URL, APIKey: "fixture", Models: []catwalk.Model{{ID: "probe", Name: "probe", ContextWindow: 200000, DefaultMaxTokens: 1024}}})
	store.SetSelectedModelRuntime(config.SelectedModelTypeSmart, config.SelectedModel{Provider: "openaicompat", Model: "probe"})
	store.SetSelectedModelRuntime(config.SelectedModelTypeFast, config.SelectedModel{Provider: "openaicompat", Model: "probe"})
	store.SetupAgents()
	conn, err := db.Connect(context.Background(), data)
	must(err)
	a, err := app.New(context.Background(), conn, store, app.WithBatchExactQuestions())
	must(err)
	defer a.Shutdown()
	gates = filepath.Join(temp, "gates")
	must(os.MkdirAll(gates, 0o700))
	mux := http.NewServeMux()
	mux.HandleFunc("/fixture/reset", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST required", http.StatusMethodNotAllowed)
			return
		}
		reset(w, r, a)
	})
	mux.HandleFunc("/fixture/state", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		_ = json.NewEncoder(w).Encode(fixtureState{owner, rootID, gates, token, children, noticeNode, suppressedNode})
	})
	mux.HandleFunc("/fixture/release/", func(w http.ResponseWriter, r *http.Request) {
		id := strings.TrimPrefix(r.URL.Path, "/fixture/release/")
		if strings.Contains(id, "..") || filepath.Base(id) != id {
			http.Error(w, "invalid child", 400)
			return
		}
		must(os.WriteFile(filepath.Join(gates, id), []byte("go"), 0o600))
		w.WriteHeader(204)
	})
	// WEB-Q-1: seeds ONE durable exact question on the submitted batch's
	// first task node through the public BatchStore.BatchPublishQuestion
	// with a resume.Ask routed to the owner session, mirroring
	// seedExactQuestionRouted; the publish's child_question wake notice is
	// disarmed and dropped because the seeded question has no engine park
	// record.
	mux.HandleFunc("/fixture/seed-question", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST required", http.StatusMethodNotAllowed)
			return
		}
		seedQuestion(w, r, a)
	})
	mux.HandleFunc("/fixture/notices", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST required", http.StatusMethodNotAllowed)
			return
		}
		notices(w, r, a)
	})
	mux.HandleFunc("/fixture/auth", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]string{"token": token})
	})
	controller := &http.Server{Addr: "127.0.0.1:60986", Handler: mux}
	go func() { _ = controller.ListenAndServe() }()
	defer controller.Shutdown(context.Background())
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	dist := os.Getenv("RUSH_R15B_WEB_DIST")
	if dist == "" {
		dist = filepath.Join("web", "dist")
	}
	srv := server.New(a, "127.0.0.1:60985", os.DirFS(dist))
	token = srv.Token()
	if err := srv.Start(ctx, func(addr string) { fmt.Printf("R15B_FIXTURE_ADDR=http://%s\n", addr) }); err != nil {
		slog.Error("fixture server failed", "error", err)
		os.Exit(1)
	}
}

func mustJSON(v any) json.RawMessage {
	b, err := json.Marshal(v)
	must(err)
	return json.RawMessage(b)
}

func reset(w http.ResponseWriter, r *http.Request, a *app.App) {
	mu.Lock()
	defer mu.Unlock()
	if rootID != "" {
		// Repeated resets are supported: the real-backend suite has two spec
		// files sharing one fixture process. The previous batch's child file
		// gates are released before starting the new one.
		for _, id := range children {
			_ = os.WriteFile(filepath.Join(gates, id), []byte("go"), 0o600)
		}
		dir, derr := os.MkdirTemp(filepath.Dir(gates), "gates-")
		if derr != nil {
			http.Error(w, derr.Error(), 500)
			return
		}
		gates = dir
		noticesSet = false
		rootID = ""
		owner = ""
		noticeNode = ""
		suppressedNode = ""
	}
	sess, err := a.Sessions.Create(r.Context(), "r15b fixture")
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	owner = sess.ID
	bin, err := os.Executable()
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	children = []string{"1.1", "1.2", "2", "3"}
	task := func(node string) jobbatch.Spec {
		input := mustJSON(map[string]any{"program": bin, "args": []string{"--r15b-child", gates, node}, "description": "fixture " + node, "timeout_seconds": 600})
		payload, _ := json.Marshal(map[string]any{"tool": "run_command", "input": input})
		return jobbatch.Spec{Task: &jobbatch.TaskSpec{Kind: "generic", Payload: payload}}
	}
	spec := jobbatch.Spec{Batch: &jobbatch.BatchSpec{Mode: jobbatch.ModeParallel, Notify: jobbatch.NotifyEach, Items: []jobbatch.Spec{{Batch: &jobbatch.BatchSpec{Mode: jobbatch.ModeParallel, Items: []jobbatch.Spec{task("1.1"), task("1.2")}}}, task("2"), task("3")}}}
	id, err := a.BatchSubmit(r.Context(), owner, spec)
	if err != nil {
		owner = ""
		http.Error(w, err.Error(), 500)
		return
	}
	rootID = id
	noticeNode = rootID + ".2"
	suppressedNode = rootID + ".3"
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 24*time.Hour)
		defer cancel()
		_, _ = a.BatchWait(ctx, owner, id)
	}()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"root": id, "owner": owner})
}

// notices makes delayed and suppressed batch notices observable through the
// PUBLIC session batch store projection: noticeNode (root.2) is completed with a
// completed selected notice (delayed), suppressedNode (root.3) is completed without a notice
// (suppressed, NoticeSelected stays 0).
func notices(w http.ResponseWriter, r *http.Request, a *app.App) {
	mu.Lock()
	defer mu.Unlock()
	if rootID == "" {
		http.Error(w, "fixture batch not submitted", http.StatusConflict)
		return
	}
	if noticesSet {
		http.Error(w, "fixture notices already projected", http.StatusConflict)
		return
	}
	ctx := r.Context()
	store := session.NewBatchStore(a.DB())
	host := a.BatchHostStore().HostID()
	project := func(id string, withNotice bool) error {
		node, err := store.BatchCLIGetNode(ctx, owner, rootID, id)
		if err != nil {
			return err
		}
		rootNode, err := store.BatchCLIGetNode(ctx, owner, rootID, rootID)
		if err != nil {
			return err
		}
		seq := max(rootNode.RootSequence, rootNode.ProjectionSequence, node.ProjectionSequence) + 1
		p := session.BatchProjection{Host: host, RunnerID: node.RunnerID, Sequence: seq, Roots: []session.BatchRootProjection{{Owner: owner, Root: rootID, Updates: []db.ProjectBatchNodeParams{{NodeID: id, State: "completed", ControlState: "none", OutcomeCode: "ok", OutcomeSummary: "fixture " + id}}}}}
		if withNotice {
			p.Roots[0].Notices = []db.SelectBatchNodeNoticeParams{{NodeID: id, NoticeKind: sql.NullString{String: "task", Valid: true}, NoticeState: sql.NullString{String: "completed", Valid: true}, NoticeCause: sql.NullString{String: "", Valid: true}, NoticeOrdinal: sql.NullInt64{Int64: 0, Valid: true}, NoticeCompleted: 1, Wake: 1}}
		}
		return store.Project(ctx, p)
	}
	if err := project(noticeNode, true); err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	if err := project(suppressedNode, false); err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	noticesSet = true
	w.WriteHeader(204)
}

// seedQuestion publishes the exact question on the submitted batch's task
// node: an assistant tool-call message and its matching tool result are
// written into the node's child session, then the ask is published with the
// owner session as route principal and route revision 1.
func seedQuestion(w http.ResponseWriter, r *http.Request, a *app.App) {
	mu.Lock()
	defer mu.Unlock()
	if rootID == "" {
		http.Error(w, "fixture batch not submitted", http.StatusConflict)
		return
	}
	ctx := r.Context()
	fac, err := a.BatchCLIStore()
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	snapshot, err := fac.Store.Read(ctx, owner, rootID)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	var leaf db.BatchNode
	callID := "call-r15bq-" + rootID
	for _, node := range snapshot.Nodes {
		if node.Kind != "task" || (node.State != "starting" && node.State != "running") {
			continue
		}
		if node.ChildSessionID.Valid && node.ChildSessionID.String != callID {
			continue
		}
		if node.ChildSessionID.Valid {
			leaf = node
			break
		}
		if leaf.NodeID == "" {
			leaf = node
		}
	}
	if leaf.NodeID == "" {
		http.Error(w, "the batch has no live task leaf yet", http.StatusConflict)
		return
	}
	childSession, err := a.Sessions.CreateTaskSession(ctx, callID, owner, "r15b fixture question")
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	if !leaf.ChildSessionID.Valid {
		if err := fac.Store.BatchBindChildSession(ctx, owner, leaf.HostID, leaf.RunnerID, rootID, leaf.NodeID, uint64(leaf.Token), childSession.ID); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
	}
	child := childSession.ID
	assistant, err := a.Messages.Create(ctx, child, message.CreateMessageParams{
		Role:  message.Assistant,
		Parts: []message.ContentPart{message.ToolCall{ID: callID, Name: "ask_question", Input: "{}", Finished: true}},
	})
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	if _, err := a.Messages.Create(ctx, child, message.CreateMessageParams{
		Role:  message.Tool,
		Parts: []message.ContentPart{message.ToolResult{ToolCallID: callID, Name: "ask_question"}},
	}); err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	ask := resume.Ask{
		RootID: rootID, NodeID: leaf.NodeID, OwnerSessionID: owner, Token: leaf.Token, AttemptOrdinal: 1,
		ChildSessionID: child, AssistantMessageID: assistant.ID, ToolCallID: callID,
		CallPosition: 0, QuestionText: "Which port?", Options: []string{"8080", "9090"},
		RouteRevision: 1, RoutePrincipalKind: "session", RoutePrincipalID: owner,
		RouteReason: "r15b fixture exact question", CreatedAt: time.Now().Unix(),
	}
	marker := fmt.Sprintf("[batch-question node=%s token=%d sequence=1 depth=1 child=%s]\n", leaf.NodeID, leaf.Token, child)
	if err := fac.Store.BatchPublishQuestion(ctx, owner, leaf.NodeID, leaf.Token, marker,
		marker+"SUB-AGENT QUESTION: Which port?\nAnswer with inject_agent for this existing batch node.", ask); err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	// The marker notice stays ARMED: the exact answer derives its depth
	// from the persisted marker (batchOwnerMarkerDepth). The engine's park
	// lane never ran for this seeded ask, so write the park_published image
	// the served answer's live fence reads (mirrors seedExactQuestionRouted
	// keepMarker).
	if _, err := a.DB().ExecContext(ctx,
		`INSERT INTO batch_park_images (root_id, node_id, owner_session_id, logical_token, question_seq, kind, phase, question_token, charged, quiesced, projection_sequence, created_at)
VALUES (?, ?, ?, ?, 1, 'park_published', 'waiting_for_answer', ?, 1, 0, 1, 1)`,
		rootID, leaf.NodeID, owner, leaf.Token, leaf.Token); err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"root": rootID, "node": leaf.NodeID})
}

func child() {
	if len(os.Args) < 4 {
		os.Exit(2)
	}
	p := filepath.Join(os.Args[2], os.Args[3])
	for {
		if _, e := os.Stat(p); e == nil {
			fmt.Println("fixture child released")
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}
