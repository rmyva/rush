// Package treee2etest drives `rush run` and `rush serve` with sessions whose
// data is in their tree databases. Only the model provider is replaced.
package treee2etest

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/provider/cliprovider"
	"github.com/PHPCraftdream/rush/internal/kit/diag/log"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdtest"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	helperEnv     = "RUSH_TREE_E2E_HELPER"
	helperArgsEnv = "RUSH_TREE_E2E_ARGS"
	// The program run_command starts is this test binary.
	programArg = "tree-e2e-program"
	// standInEnv registers a CLI provider model served by a copy of this
	// binary named "claude".
	standInEnv   = "RUSH_TREE_E2E_CLI"
	standInModel = "cli-stand-in"
)

func TestMain(m *testing.M) {
	// Before flag parsing: the stand-in gets the claude CLI's flags.
	if strings.TrimSuffix(filepath.Base(os.Args[0]), ".exe") == "claude" {
		standIn(os.Args[1:])
		os.Exit(0)
	}
	if len(os.Args) > 2 && os.Args[1] == programArg {
		runProgram(os.Args[2:])
		os.Exit(0)
	}
	log.Setup("", false)
	cmdtest.Main(m)
}

// runProgram prints "output-of-<name>". With a started and a release file it
// first creates the former and waits for the latter (longer for "outlast"); with
// "sleep" it sleeps.
func runProgram(args []string) {
	if len(args) == 2 && args[1] == "sleep" {
		time.Sleep(3 * time.Second)
	}
	if len(args) == 3 {
		_ = os.WriteFile(args[1], nil, 0o600)
		limit := 40 * time.Second
		if args[0] == "outlast" {
			limit = 100 * time.Second
		}
		for deadline := time.Now().Add(limit); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
			if _, err := os.Stat(args[2]); err == nil {
				break
			}
		}
	}
	fmt.Println("output-of-" + args[0])
}

func TestExecuteHelperProcess(t *testing.T) {
	if os.Getenv(helperEnv) != "1" {
		return
	}
	cmdtest.KtavGateOn(t)
	var args []string
	if err := json.Unmarshal([]byte(os.Getenv(helperArgsEnv)), &args); err != nil {
		t.Fatal(err)
	}
	var specs []cliprovider.CLISpec
	if os.Getenv(standInEnv) == "1" {
		specs = []cliprovider.CLISpec{standInSpec(t)}
	}
	cliprovider.All = specs
	cliprovider.AvailableFunc = func() []cliprovider.CLISpec { return specs }
	log.Setup("", false)
	os.Args = append([]string{"rush"}, args...)
	cli.Execute()
	os.Exit(0)
}

// standInSpec is the claude spec with its stream parser, started without flags
// of its own and fed on stdin.
func standInSpec(t *testing.T) cliprovider.CLISpec {
	t.Helper()
	for _, spec := range cliprovider.All {
		if spec.Binary == "claude" && spec.NewPartParser != nil {
			spec.ModelID, spec.ModelName = standInModel, standInModel
			spec.AlwaysStdin, spec.NoPTY = true, true
			spec.PromptFlag, spec.StdinPrintFlag = "", ""
			spec.BuildArgs = func(bool) []string { return nil }
			return spec
		}
	}
	t.Fatal("no claude spec")
	return cliprovider.CLISpec{}
}

// standIn plays the claude CLI. For a CALL-standin prompt it answers with the
// results of rush's MCP tools; a failure is part of the answer.
func standIn(args []string) {
	prompt, err := io.ReadAll(os.Stdin)
	answer := "ok"
	if err == nil && strings.Contains(string(prompt), "CALL-standin") {
		answer, err = callBridge(args)
	}
	if err != nil {
		answer += " stand-in failed: " + err.Error()
	}
	line, _ := json.Marshal(map[string]any{"type": "stream_event", "event": map[string]any{
		"type": "content_block_delta", "delta": map[string]any{"type": "text_delta", "text": answer},
	}})
	fmt.Println(string(line))
}

// callBridge writes and reads a file and runs a shell command through the MCP
// server named by --mcp-config.
func callBridge(args []string) (string, error) {
	at := slices.Index(args, "--mcp-config")
	if at < 0 || at+1 >= len(args) {
		return "", fmt.Errorf("no --mcp-config in %q", args)
	}
	raw, err := os.ReadFile(args[at+1])
	if err != nil {
		return "", err
	}
	var config struct {
		Servers map[string]struct {
			URL     string            `json:"url"`
			Headers map[string]string `json:"headers"`
		} `json:"mcpServers"`
	}
	if err := json.Unmarshal(raw, &config); err != nil {
		return "", err
	}
	server := config.Servers["rush"]
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client := mcp.NewClient(&mcp.Implementation{Name: "stand-in"}, nil)
	session, err := client.Connect(ctx, &mcp.StreamableClientTransport{
		Endpoint: server.URL + "?token=" + strings.TrimPrefix(server.Headers["Authorization"], "Bearer "),
	}, nil)
	if err != nil {
		return "", err
	}
	defer session.Close()
	var out strings.Builder
	for _, call := range []mcp.CallToolParams{
		{Name: "Write", Arguments: map[string]any{"path": "cli.txt", "content": "output-of-clifile"}},
		{Name: "Read", Arguments: map[string]any{"path": "cli.txt"}},
		{Name: "Bash", Arguments: map[string]any{"command": "echo output-of-clibash", "description": "echo"}},
	} {
		result, err := session.CallTool(ctx, &call)
		if err != nil {
			return out.String(), fmt.Errorf("%s: %w", call.Name, err)
		}
		fmt.Fprintf(&out, " %s(error=%t):", call.Name, result.IsError)
		for _, content := range result.Content {
			if text, ok := content.(*mcp.TextContent); ok {
				out.WriteString(" " + text.Text)
			}
		}
	}
	return out.String(), nil
}
