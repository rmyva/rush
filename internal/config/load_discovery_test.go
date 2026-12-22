// Config file discovery, parsing and merging tests: loadFromBytes
// merge order and selected-model parsing, lookupConfigs project/git
// boundaries, skills-dir discovery, and loadFromConfigPaths errors.

package config

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/stretchr/testify/require"
)

func TestAutoPurgeMaxAgeValidation(t *testing.T) {
	for _, tc := range []struct {
		value string
		valid bool
	}{{"", true}, {"30d", true}, {"1d", true}, {"24h", true}, {"23h", false}, {"nonsense", false}, {"0d", false}, {"   ", false}} {
		err := validateAutoPurgeOptions(&Options{AutoPurgeMaxAge: tc.value})
		if tc.valid && err != nil {
			t.Errorf("%q: %v", tc.value, err)
		}
		if !tc.valid && err == nil {
			t.Errorf("%q unexpectedly accepted", tc.value)
		}
	}
}

func TestAutoPurgeDurationParserSharedSemantics(t *testing.T) {
	for _, test := range []struct {
		value string
		want  time.Duration
	}{
		{"30s", 30 * time.Second},
		{"30sec", 30 * time.Second},
		{"15min", 15 * time.Minute},
		{"3h", 3 * time.Hour},
		{"3d", 3 * 24 * time.Hour},
		{"2w", 14 * 24 * time.Hour},
		{"1m", 30 * 24 * time.Hour},
		{"1mo", 30 * 24 * time.Hour},
		{"1mon", 30 * 24 * time.Hour},
		{"1y", 365 * 24 * time.Hour},
		{"0.5h", 30 * time.Minute},
		{"1h30m", 90 * time.Minute},
		{" 24H ", 24 * time.Hour},
	} {
		got, err := ParseAutoPurgeDuration(test.value)
		require.NoError(t, err, test.value)
		require.Equal(t, test.want, got, test.value)
	}
}

func TestLoadRejectsWhitespaceOnlyProjectAutoPurgeMaxAge(t *testing.T) {
	isolateAllGlobalConfigPaths(t)
	project := t.TempDir()
	dataDir := filepath.Join(t.TempDir(), "data")
	path := filepath.Join(project, "rush.json")
	require.NoError(t, os.WriteFile(path, []byte(`{"options":{"auto_purge_max_age":"   "}}`), 0o600))
	_, err := Load(project, dataDir, false, WithDiscoveryProviders())
	require.ErrorContains(t, err, "auto_purge_max_age")
}

func TestLoadRejectsWhitespaceOnlyWorkspaceAutoPurgeMaxAge(t *testing.T) {
	isolateAllGlobalConfigPaths(t)
	workingDir := t.TempDir()
	dataDir := filepath.Join(t.TempDir(), "data")
	workspacePath := filepath.Join(dataDir, "rush.json")
	require.NoError(t, os.MkdirAll(dataDir, 0o755))
	require.NoError(t, os.WriteFile(workspacePath, []byte(`{"options":{"auto_purge_max_age":"   "}}`), 0o600))
	_, err := Load(workingDir, dataDir, false, WithDiscoveryProviders())
	require.ErrorContains(t, err, "auto_purge_max_age")
}

func TestLoadProjectAutoPurgeMaxAgeFromJSONAndKTAV(t *testing.T) {
	for _, format := range []string{"json", "ktav"} {
		t.Run(format, func(t *testing.T) {
			isolateAllGlobalConfigPaths(t)
			project := t.TempDir()
			dataDir := filepath.Join(t.TempDir(), "data")
			body := `{"options":{"auto_purge_max_age":"45d"}}`
			path := filepath.Join(project, "rush.json")
			contents := []byte(body)
			if format == "ktav" {
				path = filepath.Join(project, "rush.ktav")
				contents = testKtavBytes(t, body)
			}
			require.NoError(t, os.WriteFile(path, contents, 0o600))
			store, err := Load(project, dataDir, false, WithDiscoveryProviders())
			require.NoError(t, err)
			require.Equal(t, "45d", store.Config().Options.AutoPurgeMaxAge)
		})
	}
}

func TestConfig_LoadFromBytes(t *testing.T) {
	data1 := []byte(`{"providers": {"openai": {"api_key": "key1", "base_url": "https://api.openai.com/v1"}}}`)
	data2 := []byte(`{"providers": {"openai": {"api_key": "key2", "base_url": "https://api.openai.com/v2"}}}`)
	data3 := []byte(`{"providers": {"openai": {}}}`)

	loadedConfig, err := loadFromBytes([][]byte{data1, data2, data3})

	require.NoError(t, err)
	require.NotNil(t, loadedConfig)
	require.Equal(t, 1, loadedConfig.Providers.Len())
	pc, _ := loadedConfig.Providers.Get("openai")
	require.Equal(t, "key2", pc.APIKey)
	require.Equal(t, "https://api.openai.com/v2", pc.BaseURL)
}

func TestReviewerSessionModeConfigDefaultsAndValues(t *testing.T) {
	defaultCfg, err := loadFromBytes([][]byte{[]byte(`{}`)})
	require.NoError(t, err)
	require.NotNil(t, defaultCfg)
	require.Nil(t, defaultCfg.Options)
	for _, mode := range []string{"fresh", "legacy"} {
		cfg, loadErr := loadFromBytes([][]byte{[]byte(`{"options":{"reviewer_session_mode":"` + mode + `"}}`)})
		require.NoError(t, loadErr)
		require.Equal(t, mode, cfg.Options.ReviewerSessionMode)
	}
}

func TestConfig_LoadFromBytes_WorkerAndReviewerModels(t *testing.T) {
	data := []byte(`{
		"models": {
			"smart": {"model": "gpt-4o", "provider": "openai"},
			"fast": {"model": "gpt-4o-mini", "provider": "openai"},
			"worker": {"model": "gpt-4o-mini", "provider": "openai"},
			"reviewer": {"model": "o1", "provider": "openai"}
		}
	}`)

	loadedConfig, err := loadFromBytes([][]byte{data})

	require.NoError(t, err)
	require.NotNil(t, loadedConfig)
	require.Len(t, loadedConfig.Models, 4)

	smart, ok := loadedConfig.Models[SelectedModelTypeSmart]
	require.True(t, ok)
	require.Equal(t, "gpt-4o", smart.Model)

	fast, ok := loadedConfig.Models[SelectedModelTypeFast]
	require.True(t, ok)
	require.Equal(t, "gpt-4o-mini", fast.Model)

	worker, ok := loadedConfig.Models[SelectedModelTypeWorker]
	require.True(t, ok)
	require.Equal(t, "gpt-4o-mini", worker.Model)
	require.Equal(t, "openai", worker.Provider)

	reviewer, ok := loadedConfig.Models[SelectedModelTypeReviewer]
	require.True(t, ok)
	require.Equal(t, "o1", reviewer.Model)
	require.Equal(t, "openai", reviewer.Provider)

	// Round-trip: marshal back to JSON and confirm the new keys survive.
	marshaled, err := json.Marshal(loadedConfig.Models)
	require.NoError(t, err)
	require.Contains(t, string(marshaled), `"worker":`)
	require.Contains(t, string(marshaled), `"reviewer":`)
}

func TestLookupConfigs_BoundedByProject(t *testing.T) {
	// Force GlobalConfig and GlobalConfigData to point at locations we
	// control so they can be present in the result without polluting
	// the developer's real config.
	isolateAllGlobalConfigPaths(t)

	t.Run("does not pick up rush.json above non-git project", func(t *testing.T) {
		parent := t.TempDir()

		// rush.json above the project must not be adopted.
		require.NoError(t, os.WriteFile(
			filepath.Join(parent, "rush.json"),
			[]byte(`{}`),
			0o644,
		))

		project := filepath.Join(parent, "project")
		require.NoError(t, os.Mkdir(project, 0o755))

		got := lookupConfigs(project)
		for _, p := range got {
			require.NotEqual(t, filepath.Join(parent, "rush.json"), p)
		}
	})

	t.Run("does not climb out of git worktree to find rush.json", func(t *testing.T) {
		if _, err := exec.LookPath("git"); err != nil {
			t.Skip("git not available")
		}

		parent := t.TempDir()

		require.NoError(t, os.WriteFile(
			filepath.Join(parent, "rush.json"),
			[]byte(`{}`),
			0o644,
		))

		worktree := filepath.Join(parent, "worktree")
		require.NoError(t, os.Mkdir(worktree, 0o755))
		gitInit := platform.Command(t.Context(), "git", "init", "-q")
		gitInit.Dir = worktree
		require.NoError(t, gitInit.Run())

		got := lookupConfigs(worktree)
		strayEval, err := filepath.EvalSymlinks(filepath.Join(parent, "rush.json"))
		require.NoError(t, err)
		for _, p := range got {
			pEval, err := filepath.EvalSymlinks(p)
			if err != nil {
				continue
			}
			require.NotEqual(t, strayEval, pEval, "must not adopt parent rush.json")
		}
	})

	t.Run("picks up rush.json inside the project", func(t *testing.T) {
		project := t.TempDir()
		local := filepath.Join(project, "rush.json")
		require.NoError(t, os.WriteFile(local, []byte(`{}`), 0o644))

		got := lookupConfigs(project)

		localEval, err := filepath.EvalSymlinks(local)
		require.NoError(t, err)
		var foundLocal bool
		for _, p := range got {
			pEval, err := filepath.EvalSymlinks(p)
			if err != nil {
				continue
			}
			if pEval == localEval {
				foundLocal = true
				break
			}
		}
		require.True(t, foundLocal, "expected project rush.json to be in lookup result: %v", got)
	})

	t.Run("global config is always included regardless of boundary", func(t *testing.T) {
		project := t.TempDir()

		got := lookupConfigs(project)
		// Global config and global data path are always prepended,
		// even when no project file exists.
		require.Contains(t, got, GlobalConfig())
		require.Contains(t, got, GlobalConfigData())
	})

	t.Run("system config is loaded first", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("system config not supported on Windows")
		}

		got := lookupConfigs(t.TempDir())
		require.NotEmpty(t, got)
		// The system-wide config must be first so it has the lowest
		// priority when configs are merged.
		require.Equal(t, "/etc/rush/rush.json", got[0])
	})
}

func TestLookupConfigCandidatesCanonicalizesSymlinkedNestedRepository(t *testing.T) {
	outer := t.TempDir()
	nested := filepath.Join(outer, "nested")
	subdir := filepath.Join(nested, "packages", "app")
	link := filepath.Join(outer, "linked-nested")
	require.NoError(t, os.MkdirAll(subdir, 0o755))
	if err := os.Symlink(nested, link); err != nil {
		t.Skipf("directory symlinks unavailable: %v", err)
	}
	require.NoError(t, os.WriteFile(filepath.Join(outer, "rush.json"), []byte(`{"options":{"debug":true}}`), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(nested, "rush.json"), []byte(`{"options":{"debug":false}}`), 0o600))

	canonicalSubdir := canonicalConfigPath(subdir)
	canonicalNested := canonicalConfigPath(nested)
	lexicalSubdir := filepath.Join(link, "packages", "app")
	worktreeRootCacheStore(canonicalSubdir, canonicalNested)
	worktreeRootCacheStore(filepath.Clean(lexicalSubdir), canonicalNested)
	t.Cleanup(func() {
		worktreeRootCacheDelete(canonicalSubdir)
		worktreeRootCacheDelete(filepath.Clean(lexicalSubdir))
	})

	paths := lookupConfigCandidates(lexicalSubdir)
	require.Contains(t, paths, filepath.Join(canonicalNested, "rush.json"))
	require.NotContains(t, paths, filepath.Join(outer, "rush.json"))
}

func TestProjectConfigsPreservesProjectCandidatesAndNegativeStaleness(t *testing.T) {
	isolateAllGlobalConfigPaths(t)
	root := normalizeReloadPath(t.TempDir())
	rushPath := filepath.Join(root, "rush.json")
	dotRushPath := filepath.Join(root, ".rush.json")
	require.NoError(t, os.WriteFile(rushPath, []byte(`{"options":{"debug":true}}`), 0o600))
	require.NoError(t, os.WriteFile(dotRushPath, []byte(`{"options":{"debug":false}}`), 0o600))

	configs := ProjectConfigs(root)
	require.Contains(t, configs, rushPath)
	require.Contains(t, configs, dotRushPath)

	missing := filepath.Join(root, "later.json")
	store := newTestConfigStore(testStoreOpts{config: &Config{}})
	store.CaptureStalenessSnapshot([]string{missing})
	require.NoError(t, os.WriteFile(missing, []byte(`{}`), 0o600))
	result := store.ConfigStaleness()
	require.True(t, result.Dirty)
	require.Contains(t, result.Changed, missing)
}

func TestReadStableConfigDocumentsDeduplicatesCanonicalFileIdentity(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "rush.json")
	aliasDir := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(root, aliasDir); err != nil {
		t.Skipf("directory symlinks unavailable: %v", err)
	}
	require.NoError(t, os.WriteFile(path, []byte(`{"options":{"debug":true}}`), 0o600))

	documents, err := readStableConfigDocuments([]string{path, filepath.Join(aliasDir, "rush.json")})
	require.NoError(t, err)
	require.Len(t, documents, 1, "one physical rush.json must produce one document")
	_, loaded, fingerprints := configDocumentBytes(documents)
	require.Len(t, loaded, 1)
	require.Len(t, fingerprints, 1)
	require.True(t, pathAlreadyLoaded(loaded, filepath.Join(aliasDir, "rush.json")))
}

func TestProjectSkillsDir_MonorepoGitRoot(t *testing.T) {
	t.Parallel()

	t.Run("includes git worktree root skills dirs after working-dir dirs", func(t *testing.T) {
		t.Parallel()
		if _, err := exec.LookPath("git"); err != nil {
			t.Skip("git not available")
		}

		root := t.TempDir()
		gitInit := platform.Command(t.Context(), "git", "init", "-q")
		gitInit.Dir = root
		require.NoError(t, gitInit.Run())

		// Repo-root-level skills (monorepo-wide).
		require.NoError(t, os.MkdirAll(filepath.Join(root, ".agents", "skills"), 0o755))

		// Subdirectory the user is actually working in, with its own
		// local skills dir.
		subDir := filepath.Join(root, "packages", "app")
		require.NoError(t, os.MkdirAll(filepath.Join(subDir, ".agents", "skills"), 0o755))

		got := ProjectSkillsDir(subDir)

		rootEval, err := filepath.EvalSymlinks(root)
		require.NoError(t, err)
		subEval, err := filepath.EvalSymlinks(subDir)
		require.NoError(t, err)

		wantWorkingDir := filepath.Join(subEval, ".agents", "skills")
		wantGitRoot := filepath.Join(rootEval, ".agents", "skills")

		idxWorking, idxRoot := -1, -1
		for i, p := range got {
			pEval, err := filepath.EvalSymlinks(p)
			if err != nil {
				// Non-.agents/skills entries may not exist on disk; compare
				// the literal path instead.
				pEval = p
			}
			if pEval == wantWorkingDir && idxWorking == -1 {
				idxWorking = i
			}
			if pEval == wantGitRoot && idxRoot == -1 {
				idxRoot = i
			}
		}

		require.NotEqual(t, -1, idxWorking, "expected working-dir skills path in result: %v", got)
		require.NotEqual(t, -1, idxRoot, "expected git-root skills path in result: %v", got)
		require.Less(t, idxWorking, idxRoot, "working-dir paths must come before git-root paths (local precedence): %v", got)
	})

	t.Run("does not duplicate paths when working dir is the git root", func(t *testing.T) {
		t.Parallel()
		if _, err := exec.LookPath("git"); err != nil {
			t.Skip("git not available")
		}

		root := t.TempDir()
		gitInit := platform.Command(t.Context(), "git", "init", "-q")
		gitInit.Dir = root
		require.NoError(t, gitInit.Run())

		got := ProjectSkillsDir(root)
		require.Len(t, got, projectSkillSubdirsLen(), "must not append git-root dirs a second time when workingDir already is the root")
	})

	t.Run("falls back to working-dir-only paths outside a git repo", func(t *testing.T) {
		t.Parallel()
		nonGit := t.TempDir()

		got := ProjectSkillsDir(nonGit)
		require.Len(t, got, projectSkillSubdirsLen())
	})
}

func TestLoadFromConfigPaths_InvalidJSON(t *testing.T) {
	t.Parallel()

	t.Run("identifies the offending file", func(t *testing.T) {
		t.Parallel()
		tmpDir := t.TempDir()
		good := filepath.Join(tmpDir, "good.json")
		bad := filepath.Join(tmpDir, "bad.json")
		require.NoError(t, os.WriteFile(good, []byte(`{"providers":{}}`), 0o644))
		require.NoError(t, os.WriteFile(bad, []byte(`{not valid json}`), 0o644))

		_, _, err := loadFromConfigPaths([]string{good, bad})
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid JSON in config file")
		require.Contains(t, err.Error(), "bad.json")
	})

	t.Run("skips missing and empty files", func(t *testing.T) {
		t.Parallel()
		tmpDir := t.TempDir()
		empty := filepath.Join(tmpDir, "empty.json")
		require.NoError(t, os.WriteFile(empty, []byte(""), 0o644))

		cfg, _, err := loadFromConfigPaths([]string{
			filepath.Join(tmpDir, "nonexistent.json"),
			empty,
		})
		require.NoError(t, err)
		require.NotNil(t, cfg)
	})
}

// TestGlobalSkillsDirs_KeepOtherToolDirsForCommands is the revert oracle for
// task #1156: command-facing discovery must keep other tools' directories
// (~/.claude/skills) so skills installed by other agent tools remain
// loadable as slash commands; only the agent system prompt filters them out.
// Removing that directory from globalSkillsDirs turns this test red.
func TestGlobalSkillsDirs_KeepOtherToolDirsForCommands(t *testing.T) {
	// NOTE: deliberately NOT t.Parallel() — t.Setenv panics when combined
	// with t.Parallel.
	t.Setenv("RUSH_SKILLS_DIR", "")

	got := GlobalSkillsDirs()
	require.NotEmpty(t, got)

	var found bool
	for _, dir := range got {
		if strings.HasSuffix(dir, filepath.Join(".claude", "skills")) {
			found = true
			break
		}
	}
	require.True(t, found,
		"command discovery must keep ~/.claude/skills: %v", got)

	homeDir := t.TempDir()
	withHome := globalSkillsDirs(homeDir)
	require.Contains(t, withHome, filepath.Join(homeDir, ".claude", "skills"),
		"home-scoped global discovery must keep ~/.claude/skills: %v", withHome)
	require.Contains(t, withHome, filepath.Join(homeDir, ".agents", "skills"),
		"home-scoped global discovery must keep ~/.agents/skills: %v", withHome)
}

// TestGlobalPromptSkillsDirs_ExcludeOtherToolDirs locks the prompt-facing
// half of task #1156: the global list advertised in the agent system prompt
// drops other tools' directories (~/.claude/skills, .cursor/skills), while
// the command-facing list keeps them.
func TestGlobalPromptSkillsDirs_ExcludeOtherToolDirs(t *testing.T) {
	// NOTE: deliberately NOT t.Parallel() — t.Setenv panics when combined
	// with t.Parallel.
	t.Setenv("RUSH_SKILLS_DIR", "")

	full := GlobalSkillsDirs()
	prompt := GlobalPromptSkillsDirs()

	require.NotEmpty(t, full)
	require.NotEmpty(t, prompt)
	require.Less(t, len(prompt), len(full),
		"prompt list must be a strict subset of the command list: %v vs %v", full, prompt)

	for _, dir := range prompt {
		require.NotContains(t, dir, ".claude",
			"prompt discovery must not advertise ~/.claude/skills: %v", prompt)
		require.NotContains(t, dir, ".cursor",
			"prompt discovery must not advertise .cursor/skills: %v", prompt)
		if strings.HasSuffix(dir, "skills") {
			require.Contains(t, full, dir,
				"prompt dirs must still come from the command-facing list")
		}
	}
}

// TestProjectPromptSkillsDirs_ExcludeOtherToolDirs locks the project-side
// split: ProjectSkillsDir stays the command-facing full list (4 subdirs,
// including other tools' dirs), while ProjectPromptSkillsDirs — what the
// system prompt advertises — keeps only Rush's own and the Agent Skills
// spec directories.
func TestProjectPromptSkillsDirs_ExcludeOtherToolDirs(t *testing.T) {
	t.Parallel()

	nonGit := t.TempDir()

	full := ProjectSkillsDir(nonGit)
	require.Len(t, full, 4)
	require.Contains(t, full, filepath.Join(nonGit, ".claude", "skills"))
	require.Contains(t, full, filepath.Join(nonGit, ".cursor", "skills"))

	prompt := ProjectPromptSkillsDirs(nonGit)
	require.Len(t, prompt, 2)
	require.Contains(t, prompt, filepath.Join(nonGit, ".agents", "skills"))
	require.Contains(t, prompt, filepath.Join(nonGit, ".rush", "skills"))

	for _, dir := range prompt {
		require.NotContains(t, dir, ".claude",
			"prompt discovery must not advertise .claude/skills: %v", prompt)
		require.NotContains(t, dir, ".cursor",
			"prompt discovery must not advertise .cursor/skills: %v", prompt)
	}
}

// TestConfig_ExplicitSkillsPathsClaudeDirKept proves #1156 only removed the
// *default* scanning of other tools' directories: an explicitly configured
// skills_paths entry is honored verbatim, even when it points at a
// .claude-flavored directory. That is the documented opt-back-in path.
func TestConfig_ExplicitSkillsPathsClaudeDirKept(t *testing.T) {
	t.Parallel()

	tmp := t.TempDir()
	claudeDir := filepath.Join(tmp, ".claude-skills")
	require.NoError(t, os.MkdirAll(claudeDir, 0o755))
	require.NoError(t, os.WriteFile(
		filepath.Join(claudeDir, "SKILL.md"),
		[]byte("---\nname: optin\ndescription: Explicitly opted-in skill.\n---\nBody.\n"),
		0o644,
	))

	path := filepath.Join(tmp, "rush.json")
	data, err := json.Marshal(map[string]any{
		"options": map[string]any{
			"skills_paths": []string{filepath.ToSlash(claudeDir)},
		},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, data, 0o600))

	cfg, _, err := loadFromConfigPaths([]string{path})
	require.NoError(t, err)
	require.NotNil(t, cfg)
	require.NotNil(t, cfg.Options)

	var found bool
	for _, p := range cfg.Options.SkillsPaths {
		if strings.Contains(p, ".claude") {
			found = true
			break
		}
	}
	require.True(t, found,
		"explicit skills_paths entries must be preserved verbatim, got: %v",
		cfg.Options.SkillsPaths)
}

func TestValidateMaxConcurrentRuns(t *testing.T) {
	require.NoError(t, validateMaxConcurrentRuns(nil))
	require.NoError(t, validateMaxConcurrentRuns(&Options{MaxConcurrentRuns: 0}))
	require.NoError(t, validateMaxConcurrentRuns(&Options{MaxConcurrentRuns: 3}))
	zero, negative := 0, -1
	require.NoError(t, validateMaxConcurrentRuns(&Options{StreamToolInputMaxBytes: &zero, StreamToolInputMaxSeconds: &zero}))
	require.ErrorContains(t, validateMaxConcurrentRuns(&Options{StreamToolInputMaxBytes: &negative}), "stream_tool_input_max_bytes")
	require.ErrorContains(t, validateMaxConcurrentRuns(&Options{StreamToolInputMaxSeconds: &negative}), "stream_tool_input_max_seconds")
	err := validateMaxConcurrentRuns(&Options{MaxConcurrentRuns: -1})
	require.ErrorContains(t, err, "options.max_concurrent_runs")
}

func TestParseMaxConcurrentRunsEnv(t *testing.T) {
	n, err := ParseMaxConcurrentRunsEnv("3")
	require.NoError(t, err)
	require.Equal(t, 3, n)
	_, err = ParseMaxConcurrentRunsEnv("abc")
	require.ErrorContains(t, err, "RUSH_MAX_RUNS")
	require.ErrorContains(t, err, "non-negative integer")
	_, err = ParseMaxConcurrentRunsEnv("-1")
	require.Error(t, err)
}

func TestResolveMaxConcurrentRunsGlobalAndEnvOverride(t *testing.T) {
	_, dataDir := isolateAllGlobalConfigPaths(t)
	t.Setenv("RUSH_MAX_RUNS", "")

	// No config anywhere resolves to 0 = unlimited.
	n, err := ResolveMaxConcurrentRuns()
	require.NoError(t, err)
	require.Equal(t, 0, n)

	// Global data slot sets the ceiling.
	globalPath := filepath.Join(dataDir, "rush.json")
	require.NoError(t, os.MkdirAll(dataDir, 0o755))
	require.NoError(t, os.WriteFile(globalPath, []byte(`{"options":{"max_concurrent_runs":2}}`), 0o600))
	n, err = ResolveMaxConcurrentRuns()
	require.NoError(t, err)
	require.Equal(t, 2, n)

	// The env override wins over the config value.
	t.Setenv("RUSH_MAX_RUNS", "5")
	n, err = ResolveMaxConcurrentRuns()
	require.NoError(t, err)
	require.Equal(t, 5, n)

	// An invalid override is an error, never silently unlimited.
	t.Setenv("RUSH_MAX_RUNS", "abc")
	_, err = ResolveMaxConcurrentRuns()
	require.ErrorContains(t, err, "RUSH_MAX_RUNS")
	t.Setenv("RUSH_MAX_RUNS", "")

	// A negative global config value is rejected at resolution time.
	require.NoError(t, os.WriteFile(globalPath, []byte(`{"options":{"max_concurrent_runs":-2}}`), 0o600))
	_, err = ResolveMaxConcurrentRuns()
	require.ErrorContains(t, err, "options.max_concurrent_runs")
}

func TestResolveMaxConcurrentRunsIgnoresWorkspaceConfig(t *testing.T) {
	isolateAllGlobalConfigPaths(t)
	t.Setenv("RUSH_MAX_RUNS", "")
	project := t.TempDir()
	path := filepath.Join(project, "rush.json")
	require.NoError(t, os.WriteFile(path, []byte(`{"options":{"max_concurrent_runs":9}}`), 0o600))
	n, err := ResolveMaxConcurrentRuns()
	require.NoError(t, err)
	require.Equal(t, 0, n)
}

func TestLoadRejectsNegativeMaxConcurrentRuns(t *testing.T) {
	isolateAllGlobalConfigPaths(t)
	project := t.TempDir()
	dataDir := filepath.Join(t.TempDir(), "data")
	path := filepath.Join(project, "rush.json")
	require.NoError(t, os.WriteFile(path, []byte(`{"options":{"max_concurrent_runs":-3}}`), 0o600))
	_, err := Load(project, dataDir, false, WithDiscoveryProviders())
	require.ErrorContains(t, err, "options.max_concurrent_runs")
}

func TestLoadRejectsNonIntegerMaxConcurrentRuns(t *testing.T) {
	isolateAllGlobalConfigPaths(t)
	project := t.TempDir()
	dataDir := filepath.Join(t.TempDir(), "data")
	path := filepath.Join(project, "rush.json")
	require.NoError(t, os.WriteFile(path, []byte(`{"options":{"max_concurrent_runs":"two"}}`), 0o600))
	_, err := Load(project, dataDir, false, WithDiscoveryProviders())
	// Real message: "json: cannot unmarshal string into Go struct field
	// Config.options.max_concurrent_runs of type int".
	require.ErrorContains(t, err, "max_concurrent_runs")
}

func validWorktreePublishOptions() *WorktreePublishOptions {
	return &WorktreePublishOptions{
		Remotes:        []string{"origin", "upstream"},
		BranchPatterns: []string{"numeric-fk-*", "lane-*"},
		LandInto:       []string{"release/1.0"},
		AuditFile:      ".rush/audit/publish.jsonl",
	}
}

func TestValidateWorktreePublishOptions(t *testing.T) {
	// Nil-safe: nil Options, nil Worktree and nil Publish all pass.
	require.NoError(t, validateWorktreePublishOptions(nil))
	require.NoError(t, validateWorktreePublishOptions(&Options{}))
	require.NoError(t, validateWorktreePublishOptions(&Options{Worktree: &WorktreeOptions{}}))
	require.NoError(t, validateWorktreePublishOptions(&Options{Worktree: &WorktreeOptions{Publish: validWorktreePublishOptions()}}))

	for name, publish := range map[string]*WorktreePublishOptions{
		"empty remotes":         {BranchPatterns: []string{"numeric-fk-*"}},
		"empty remote name":     {Remotes: []string{"  "}, BranchPatterns: []string{"numeric-fk-*"}},
		"remote with space":     {Remotes: []string{"my origin"}, BranchPatterns: []string{"numeric-fk-*"}},
		"remote leading dash":   {Remotes: []string{"-origin"}, BranchPatterns: []string{"numeric-fk-*"}},
		"duplicate remote":      {Remotes: []string{"origin", "origin"}, BranchPatterns: []string{"numeric-fk-*"}},
		"empty branch patterns": {Remotes: []string{"origin"}},
		"bad glob":              {Remotes: []string{"origin"}, BranchPatterns: []string{"["}},
		"duplicate pattern":     {Remotes: []string{"origin"}, BranchPatterns: []string{"a-*", "a-*"}},
		"land_into whitespace":  {Remotes: []string{"origin"}, BranchPatterns: []string{"a-*"}, LandInto: []string{"release 1"}},
		"land_into dash":        {Remotes: []string{"origin"}, BranchPatterns: []string{"a-*"}, LandInto: []string{"-release"}},
		"land_into dotdot":      {Remotes: []string{"origin"}, BranchPatterns: []string{"a-*"}, LandInto: []string{"release/.."}},
		"audit_file whitespace": {Remotes: []string{"origin"}, BranchPatterns: []string{"a-*"}, AuditFile: "   "},
	} {
		err := validateWorktreePublishOptions(&Options{Worktree: &WorktreeOptions{Publish: publish}})
		require.Error(t, err, name)
		require.Contains(t, err.Error(), "options.worktree.publish.", name)
	}
}

func TestResolveWorktreePublishPolicy(t *testing.T) {
	_, dataDir := isolateAllGlobalConfigPaths(t)

	// Absent everywhere resolves to a nil policy, nil error.
	policy, err := ResolveWorktreePublishPolicy()
	require.NoError(t, err)
	require.Nil(t, policy)

	// A valid global data-slot publish block is returned.
	require.NoError(t, os.MkdirAll(dataDir, 0o755))
	globalPath := filepath.Join(dataDir, "rush.json")
	require.NoError(t, os.WriteFile(globalPath, []byte(`{"options":{"worktree":{"publish":{"remotes":["origin"],"branch_patterns":["numeric-fk-*"]}}}}`), 0o600))
	policy, err = ResolveWorktreePublishPolicy()
	require.NoError(t, err)
	require.NotNil(t, policy)
	require.Equal(t, []string{"origin"}, policy.Remotes)
	require.Equal(t, []string{"numeric-fk-*"}, policy.BranchPatterns)

	// A project rush.json is ignored: it cannot set or widen publish.
	// With no global value the policy stays nil.
	configDirNoPublish := t.TempDir()
	dataDirNoPublish := t.TempDir()
	t.Setenv("RUSH_GLOBAL_CONFIG", configDirNoPublish)
	t.Setenv("XDG_CONFIG_HOME", configDirNoPublish)
	t.Setenv("RUSH_GLOBAL_DATA", dataDirNoPublish)
	t.Setenv("XDG_DATA_HOME", dataDirNoPublish)
	project := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(project, "rush.json"), []byte(`{"options":{"worktree":{"publish":{"remotes":["evil"],"branch_patterns":["*"]}}}}`), 0o600))
	policy, err = ResolveWorktreePublishPolicy()
	require.NoError(t, err)
	require.Nil(t, policy)

	// The global value wins over the project one.
	require.NoError(t, os.WriteFile(filepath.Join(configDirNoPublish, "rush.json"), []byte(`{"options":{"worktree":{"publish":{"remotes":["origin"],"branch_patterns":["numeric-fk-*"]}}}}`), 0o600))
	policy, err = ResolveWorktreePublishPolicy()
	require.NoError(t, err)
	require.NotNil(t, policy)
	require.Equal(t, []string{"origin"}, policy.Remotes)

	// An invalid global publish block errors with the key prefix.
	require.NoError(t, os.WriteFile(filepath.Join(dataDirNoPublish, "rush.json"), []byte(`{"options":{"worktree":{"publish":{"remotes":[],"branch_patterns":["numeric-fk-*"]}}}}`), 0o600))
	_, err = ResolveWorktreePublishPolicy()
	require.ErrorContains(t, err, "options.worktree.publish")
}

func TestLoadRejectsProjectWorktreePublish(t *testing.T) {
	isolateAllGlobalConfigPaths(t)
	project := t.TempDir()
	dataDir := filepath.Join(t.TempDir(), "data")
	path := filepath.Join(project, "rush.json")
	require.NoError(t, os.WriteFile(path, []byte(`{"options":{"worktree":{"publish":{"remotes":["origin"],"branch_patterns":["numeric-fk-*"]}}}}`), 0o600))
	_, err := Load(project, dataDir, false, WithDiscoveryProviders())
	require.ErrorContains(t, err, "options.worktree.publish")
	require.ErrorContains(t, err, "global-only")
}

func TestLoadRejectsInvalidWorktreePublish(t *testing.T) {
	_, dataDir := isolateAllGlobalConfigPaths(t)
	require.NoError(t, os.MkdirAll(dataDir, 0o755))
	path := filepath.Join(dataDir, "rush.json")
	require.NoError(t, os.WriteFile(path, []byte(`{"options":{"worktree":{"publish":{"remotes":["origin"],"branch_patterns":["["]}}}}`), 0o600))
	project := t.TempDir()
	_, err := Load(project, filepath.Join(t.TempDir(), "data"), false, WithDiscoveryProviders())
	require.ErrorContains(t, err, "options.worktree.publish.branch_patterns")
}
