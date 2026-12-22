package datadir

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	cfgmodel "github.com/PHPCraftdream/rush/internal/config/model"
	"github.com/PHPCraftdream/rush/internal/store/db/storepath"
)

const projectStorePointer = "project-store.json"

// userStore resolves a workspace's user-folder store: the one its pointer
// names, else a new one when the user opted in. ok is false for the default.
func userStore(workspace string) (string, bool) {
	if pointed, ok := ResolveProjectPointer(workspace); ok {
		return pointed, true
	}
	if os.Getenv("RUSH_PROJECT_STORE") != "1" {
		return "", false
	}
	return userProjectDataDir(workspace)
}

// hasLocalStore reports whether dir already holds sessions in .rush.
func hasLocalStore(dir string) bool {
	for _, name := range []string{storepath.StoreV1Filename, storepath.LegacyFilename} {
		if _, err := os.Stat(filepath.Join(dir, cfgmodel.DefaultDataDirectory, name)); err == nil {
			return true
		}
	}
	return false
}

// userProjectDataDir returns the configured user-folder data path, or
// the historical workspace path when project storage cannot be resolved.
func userProjectDataDir(workspace string) (string, bool) {
	root := configuredProjectRoot()
	main := projectRoot(workspace)
	// Opting in moves no data, so a project that already has sessions keeps them.
	if hasLocalStore(main) || hasLocalStore(canonicalConfigPath(workspace)) {
		return "", false
	}
	path := filepath.Join(root, ProjectKey(main))
	if err := os.MkdirAll(path, 0o700); err != nil {
		return "", false
	}
	metadata, err := json.Marshal(struct {
		MainRoot string `json:"main_root"`
	}{main})
	if err != nil {
		return "", false
	}
	if err := os.WriteFile(filepath.Join(path, "project.json"), metadata, 0o600); err != nil {
		return "", false
	}
	pointer := filepath.Join(main, ".rush", projectStorePointer)
	if err := os.MkdirAll(filepath.Dir(pointer), 0o700); err != nil {
		return "", false
	}
	if err := os.WriteFile(pointer, []byte(path+"\n"), 0o600); err != nil {
		return "", false
	}
	return path, true
}

// ProjectKey returns a stable directory key for a normalized absolute project root.
func ProjectKey(root string) string {
	// Normalize path separators and Windows case before both naming and hashing.
	normalized := filepath.Clean(canonicalConfigPath(root))
	if runtime.GOOS == "windows" {
		normalized = strings.ToLower(normalized)
	}
	sum := sha256.Sum256([]byte(normalized))
	name := filepath.Base(normalized)
	name = strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' {
			return r
		}
		return '-'
	}, name)
	return name + "-" + hex.EncodeToString(sum[:4])
}

func projectRoot(workspace string) string {
	if root := worktreeRoot(workspace); root != "" {
		return root
	}
	return canonicalConfigPath(workspace)
}

func RelinkProject(oldRoot, newRoot string) error {
	oldRoot = canonicalConfigPath(oldRoot)
	oldData, err := filepath.Abs(filepath.Join(configuredProjectRoot(), ProjectKey(projectRoot(oldRoot))))
	if err != nil {
		return err
	}
	info, err := os.Stat(oldData)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return os.ErrInvalid
	}
	newRoot = canonicalConfigPath(newRoot)
	if info, err := os.Stat(newRoot); err != nil {
		return err
	} else if !info.IsDir() {
		return os.ErrInvalid
	}
	pointer := filepath.Join(newRoot, ".rush", projectStorePointer)
	if err := os.MkdirAll(filepath.Dir(pointer), 0o700); err != nil {
		return err
	}
	return os.WriteFile(pointer, []byte(oldData+"\n"), 0o600)
}

func configuredProjectRoot() string {
	if root := os.Getenv("RUSH_PROJECT_DATA_DIR"); root != "" {
		return cleanDataDirPath(workingDirectory(), root)
	}
	return filepath.Join(filepath.Dir(GlobalConfigData()), "projects")
}

func workingDirectory() string {
	cwd, err := os.Getwd()
	if err != nil {
		return "."
	}
	return cwd
}

// ResolveProjectPointer reads the pointer installed in a workspace, if any.
func ResolveProjectPointer(workspace string) (string, bool) {
	root := projectRoot(workspace)
	data, err := os.ReadFile(filepath.Join(root, ".rush", projectStorePointer))
	if err != nil {
		return "", false
	}
	path := strings.TrimSpace(string(data))
	info, err := os.Stat(path)
	return path, err == nil && info.IsDir()
}
