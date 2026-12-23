package config

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"charm.land/catwalk/pkg/catwalk"
	"github.com/PHPCraftdream/rush/internal/config/domains/datadir"
	"github.com/PHPCraftdream/rush/internal/config/io/docread"
	"github.com/PHPCraftdream/rush/internal/config/io/slotmigrate"
	cfgmodel "github.com/PHPCraftdream/rush/internal/config/model"
	"github.com/PHPCraftdream/rush/internal/config/providers/catalog"
	"github.com/PHPCraftdream/rush/internal/config/providers/provresolve"
	"github.com/PHPCraftdream/rush/internal/kit/fs/filepathext"
	"github.com/PHPCraftdream/rush/internal/kit/fs/fsext"
	"github.com/PHPCraftdream/rush/internal/kit/sync/csync"
	"github.com/PHPCraftdream/rush/internal/kit/sys/env"
)

var loadAfterProviderConfigTestHook struct {
	sync.RWMutex
	fn func(string)
}

func runLoadAfterProviderConfigTestHook(workingDir string) {
	loadAfterProviderConfigTestHook.RLock()
	hook := loadAfterProviderConfigTestHook.fn
	loadAfterProviderConfigTestHook.RUnlock()
	if hook != nil {
		hook(workingDir)
	}
}

// Load loads the configuration from the default paths and returns a
// ConfigStore that owns both the pure-data Config and all runtime state.
//
// Everything that belongs to one generation (config, workspacePath,
// resolver, knownProviders, loadedPaths) is prepared entirely on local
// variables and only published to the store's snapshot once, at the very
// end, after every step that can mutate the config (setDefaults, workspace
// merge, provider/model configuration, SetupAgents) has already run to
// completion. This mirrors reloadFromDiskLocked's "build fully, then swap
// once" shape so the store never has a window where a reader could observe
// a half-configured config (e.g. providers set but SetupAgents not yet
// run).
// loadOptions carries the optional construction-time inputs of Load.
type loadOptions struct {
	cliModels func() []catalog.LocalCLIModel

	// discoveryProviders restricts network model-catalog discovery (Codex
	// account catalog, stepfun/zai live catalogs, Z.AI effort docs) to the
	// named provider ids. Nil means every provider, exactly as before.
	discoveryProviders map[string]bool
}

// LoadOption customizes Load. Options are applied once, before any disk
// or network work starts.
type LoadOption func(*loadOptions)

// WithCLIModels supplies the locally-available CLI model descriptors used
// to synthesize the built-in local-cli provider during configureProviders.
// Composition roots pass the agent-side detection function here (today
// cliprovider.AvailableCLIModels); passing nil, or not passing the option
// at all, behaves exactly like a machine with no CLI installed. The value
// is stored on the returned ConfigStore and reused by every later reload.
func WithCLIModels(fn func() []catalog.LocalCLIModel) LoadOption {
	return func(o *loadOptions) { o.cliModels = fn }
}

// WithDiscoveryProviders scopes network model-catalog discovery to the
// listed provider ids; a reload of the returned store reuses the same
// scope. Without this option every enabled provider is discovered, as
// before. Calling it with no ids disables network discovery entirely.
func WithDiscoveryProviders(ids ...string) LoadOption {
	return func(o *loadOptions) {
		if o.discoveryProviders == nil {
			o.discoveryProviders = make(map[string]bool, len(ids))
		}
		for _, id := range ids {
			o.discoveryProviders[id] = true
		}
	}
}

func Load(workingDir, dataDir string, debug bool, opts ...LoadOption) (*ConfigStore, error) {
	var options loadOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&options)
		}
	}
	var lastErr error
	// ONE shared migration deadline for every slot and every load attempt.
	ktavCtx, ktavCancel := context.WithTimeout(context.Background(), slotmigrate.KtavMigrationBudget())
	defer ktavCancel()
	for attempt := 0; attempt < reloadMaxAttempts; attempt++ {
		store, err := loadOnce(ktavCtx, workingDir, dataDir, debug, options.cliModels, options.discoveryProviders)
		if !errors.Is(err, errReloadDiskChanged) && !errors.Is(err, errStableReadUnstable) {
			if err == nil {
				store.RecoverOAuthJournalsAtLoad()
			}
			return store, err
		}
		lastErr = err
	}
	return nil, fmt.Errorf("%w after %d attempts: %v", docread.ErrConfigReloadUnstable, reloadMaxAttempts, lastErr)
}

func loadOnce(ktavCtx context.Context, workingDir, dataDir string, debug bool, cliModels func() []catalog.LocalCLIModel, discoveryProviders map[string]bool) (*ConfigStore, error) {
	if err := docread.CheckAuthoritativeBackupOnly(workingDir); err != nil {
		return nil, err
	}
	// Migrate initial discovery sources before constructing the candidate
	// snapshot. Gated by ktavAutoMigrate (false in this change).
	if err := slotmigrate.KtavMigrateStartupSlots(ktavCtx, workingDir); err != nil {
		return nil, err
	}
	// Read every deterministic candidate, including absent paths. This closes
	// the create-after-discovery gap for project and workspace configuration.
	groups := docread.LookupConfigCandidateGroups(workingDir)
	configPaths := append(groups.Global, groups.Project...)

	cfg, loadedPaths, fingerprints, configDocuments, err := loadConfigCandidateStableForWorkingDir(configPaths, workingDir)
	if err != nil {
		return nil, fmt.Errorf("failed to load config from paths %v: %w", configPaths, err)
	}

	// Data-directory selection (SD-D #1143, WS-3): the ordered resolution
	// below runs exactly once here, never in setDefaults and never again
	// on reload (reloadFromDiskLocked seeds the previous DataDirectory, so
	// setDefaults keeps it). dataDirFromConfig is only meaningful when the
	// merged config FILES named a directory -- the pre-merge cfg value is
	// exactly that (setDefaults has not run yet).
	configuredDataDir := ""
	if cfg.Options != nil {
		configuredDataDir = cfg.Options.DataDirectory
	}
	dataDirResolved, dataDirSource := resolveDataDirectory(workingDir, dataDir, configuredDataDir)
	setDefaults(cfg, workingDir, dataDirResolved)
	if err := validateAutoPurgeOptions(cfg.Options); err != nil {
		return nil, err
	}
	if err := cfg.Options.Store.Validate(); err != nil {
		return nil, err
	}
	if err := validateMaxConcurrentRuns(cfg.Options); err != nil {
		return nil, err
	}
	sharedDataDir := dataDirIsSharedOfLinkedWorktree(workingDir, dataDirResolved, dataDirSource)
	datadir.SetWorkspaceHome(!sharedDataDir)

	globalDataPath := docread.NormalizeReloadPath(docread.SelectConfigSlot(GlobalConfigData()))
	workspaceDiscoveryPath := docread.NormalizeDiscoveryPath(docread.WorkspaceConfigPath(cfg.Options.DataDirectory))
	workspacePath := docread.NormalizeReloadPath(workspaceDiscoveryPath)
	if err := docread.CheckBackupOnlySlot(filepath.Join(cfg.Options.DataDirectory, appName+".json")); err != nil {
		return nil, err
	}
	if err := slotmigrate.KtavMigrateWorkspaceIfNeeded(ktavCtx, workingDir, cfg.Options.DataDirectory); err != nil {
		return nil, err
	}
	if docread.FileExists(docread.KtavSiblingOf(filepath.Join(cfg.Options.DataDirectory, appName+".json"))) {
		workspaceDiscoveryPath = docread.NormalizeDiscoveryPath(docread.WorkspaceConfigPath(cfg.Options.DataDirectory))
		workspacePath = docread.NormalizeReloadPath(workspaceDiscoveryPath)
	}
	// KTAV-4b (plan 4.2): convert legacy OAuth recovery journals for the
	// slots the recovery workers are about to use, strictly BEFORE any
	// worker starts (recoverOAuthJournalsAtLoad runs after loadOnce
	// succeeds), under the same shared startup deadline. Gated on
	// ktavAutoMigrate; failures defer with a warning and the JSON journal
	// stays active. Library mode (sdk.ModeLibrary) never reaches Load, so
	// it never runs any of this.
	slotmigrate.KtavMigrateOAuthJournalsAtStartup(ktavCtx, []string{
		GlobalConfigData(),
		filepath.Join(cfg.Options.DataDirectory, appName+".json"),
	}, workingDir)

	if debug {
		cfg.Options.Debug = true
	}

	// Load workspace config last so it has highest priority.
	if !docread.PathAlreadyLoaded(loadedPaths, workspacePath) && workingDir != "" {
		expectedOwner, enforceOwner, ownerErr := docread.ConfigOwnerForWorkingDir(workingDir)
		if ownerErr != nil {
			return nil, fmt.Errorf("failed to determine workspace config owner: %w", ownerErr)
		}
		wsData, fingerprint, readErr := docread.ReadStableConfigFileOwned(workspaceDiscoveryPath, expectedOwner, enforceOwner)
		if readErr == nil {
			var decodeErr error
			wsData, decodeErr = docread.DecodeConfigDocument(workspaceDiscoveryPath, wsData)
			if decodeErr != nil {
				return nil, fmt.Errorf("failed to decode workspace config %s: %w", workspacePath, decodeErr)
			}
		}
		if readErr == nil {
			fingerprints[workspaceDiscoveryPath] = fingerprint
			configDocuments = append(configDocuments, docread.StableConfigDocument{
				Path: workspaceDiscoveryPath, Data: wsData,
				Fingerprint: fingerprint, Present: fingerprint.Exists,
				Aliases: []docread.StableConfigAlias{{Path: workspaceDiscoveryPath, Fingerprint: fingerprint}},
			})
		} else if !os.IsNotExist(readErr) {
			return nil, fmt.Errorf("failed to read workspace config %s: %w", workspacePath, readErr)
		}
		if readErr != nil {
			fingerprints[workspaceDiscoveryPath] = fingerprint
			configDocuments = append(configDocuments, docread.StableConfigDocument{
				Path:    workspaceDiscoveryPath,
				Aliases: []docread.StableConfigAlias{{Path: workspaceDiscoveryPath, Fingerprint: fingerprint}},
			})
		}
		if readErr == nil && len(wsData) > 0 {
			if !json.Valid(wsData) {
				return nil, fmt.Errorf("invalid JSON in config file %s", workspacePath)
			}
			merged, mergeErr := loadFromBytes(append([][]byte{mustMarshalConfig(cfg)}, wsData))
			if mergeErr != nil {
				return nil, fmt.Errorf("failed to merge workspace config %s: %w", workspacePath, mergeErr)
			}
			// Preserve defaults that setDefaults already applied.
			dataDir := cfg.Options.DataDirectory
			*cfg = *merged
			setDefaults(cfg, workingDir, dataDir)
			if err := validateAutoPurgeOptions(cfg.Options); err != nil {
				return nil, err
			}
			if err := validateMaxConcurrentRuns(cfg.Options); err != nil {
				return nil, err
			}
			loadedPaths = append(loadedPaths, docread.NormalizeReloadPath(workspacePath))
		}
	}
	if err := validateWorktreePublishOptions(cfg.Options); err != nil {
		return nil, err
	}
	if err := rejectNonGlobalWorktreePublish(configDocuments, groups.Global); err != nil {
		return nil, err
	}
	// store is constructed with a placeholder snapshot only because
	// configureProviders and mergeExternalMCPServers need a *ConfigStore to
	// call scope-aware helpers (RemoveConfigField, HasConfigField) that
	// read/write disk paths, not the in-memory config. Its real,
	// fully-prepared snapshot is published in one shot inside InitialLoad's
	// build callback below, once every step that can mutate the config has
	// run to completion.
	store := NewStore(workingDir, globalDataPath, dataDirSource, sharedDataDir, cliModels, discoveryProviders, &InitialSnapshot{
		Config:        cfg,
		MCPRevisions:  initialMCPRevisions(cfg),
		WorkspacePath: workspacePath,
		LoadedPaths:   loadedPaths,
	})

	// Load MCP servers from .mcp.json files (Claude Code format) and merge
	// them into the config. Servers defined in rush.json take precedence;
	// the disabled state for external servers is read from rush's own config.
	externalPaths := docread.McpJSONCandidatePaths(workingDir)
	externalDocuments, _, err := docread.LoadExternalMCPDocumentsStableForWorkingDir(externalPaths, fingerprints, workingDir)
	if err != nil {
		if errors.Is(err, errStableReadUnstable) {
			return nil, err
		}
		return nil, fmt.Errorf("failed to load external MCP config: %w", err)
	}
	docread.MergeExternalMCPServersFromDocuments(cfg, configDocuments, externalDocuments)
	if candidateInputsChanged(workingDir, configPaths, externalPaths, fingerprints) {
		return nil, errReloadDiskChanged
	}

	// Validate hooks after all config merging is complete so workspace
	// hooks also get their matcher regexes compiled.
	if err := cfg.ValidateHooks(); err != nil {
		return nil, fmt.Errorf("invalid hook configuration: %w", err)
	}

	if err := cfgmodel.ValidateRunWriteScope(cfg.Permissions); err != nil {
		return nil, fmt.Errorf("invalid permissions.run write scope: %w", err)
	}

	if cfg.Options != nil && cfg.Options.Worktree != nil {
		if err := cfg.Options.Worktree.Validate(); err != nil {
			return nil, err
		}
	}

	// The no-repo walk limits must key on the working directory Load was
	// given, not the process CWD: an SDK host (sdk.Open +
	// Options.WorkingDir) runs with its process CWD somewhere else
	// entirely, and the historical process-wide
	// `git rev-parse --is-inside-work-tree` probe answered that wrong
	// question once and froze the answer for the whole process lifetime.
	// worktreeRoot targets workingDir via cmd.Dir and memoizes per
	// directory (worktreeRootCache), so this keeps the per-directory
	// caching that motivated the old probe and adds no uncached git
	// spawn per call.
	if worktreeRoot(workingDir) == "" {
		const depth = 2
		const items = 100
		// Fork patch (orchestrator UX): gate on cfg.Options.Debug (which
		// already folds in the --debug flag AND options.debug from the
		// config file) rather than the raw flag, so config-file debug users
		// still see the notice. See logStartupNotice.
		logStartupNotice(cfg.Options.Debug, "No git repository detected in working directory, will limit file walk operations", "depth", depth, "items", items)
		assignIfNil(&cfg.Tools.Ls.MaxDepth, depth)
		assignIfNil(&cfg.Tools.Ls.MaxItems, items)
		assignIfNil(&cfg.Options.TUI.Completions.MaxDepth, depth)
		assignIfNil(&cfg.Options.TUI.Completions.MaxItems, items)
	}

	if isAppleTerminal() {
		// Fork patch (orchestrator UX): see the git-repo notice above.
		logStartupNotice(cfg.Options.Debug, "Detected Apple Terminal, enabling transparent mode")
		assignIfNil(&cfg.Options.TUI.Transparent, true)
	}

	// Load known providers, this loads the config from catwalk
	knownProviders, err := Providers(cfg)
	if err != nil {
		return nil, err
	}

	env := env.New()
	// Configure providers
	valueResolver := NewShellVariableResolver(env)

	if err := store.InitialLoad(fingerprints, func(publish func(*InitialSnapshot) error) error {
		publishSnapshot := func() *InitialSnapshot {
			return &InitialSnapshot{
				Config:              cfg,
				Resolver:            valueResolver,
				MCPRevisions:        initialMCPRevisions(cfg),
				MCPInputs:           mcpInputFingerprints(configDocuments, externalDocuments),
				ResolverFingerprint: resolverInputFingerprint(env.Env()),
				ResolverDynamic:     configHasDynamicMCPResolution(cfg),
				KnownProviders:      knownProviders,
				LoadedPaths:         loadedPaths,
				WorkspacePath:       workspacePath,
				ConfigPaths:         configPaths,
				ExternalPaths:       externalPaths,
			}
		}

		if err := provresolve.ConfigureProvidersWithScope(context.Background(), cfg, env, valueResolver, knownProviders, store.RemoveConfigFieldBestEffort, cliModels, discoveryProviders); err != nil {
			return fmt.Errorf("failed to configure providers: %w", err)
		}

		if !cfg.IsConfigured() {
			slog.Warn("No providers configured")
			runLoadAfterProviderConfigTestHook(workingDir)
			if err := publish(publishSnapshot()); err != nil {
				return err
			}
			store.VerifyModelsIntegrityAtLoad()
			return nil
		}

		if err := ConfigureSelectedModels(cfg, knownProviders); err != nil {
			return fmt.Errorf("failed to configure selected models: %w", err)
		}
		cfg.SetupAgents()

		// Verify and publish the fully-prepared generation together with the
		// exact-byte staleness snapshot. publish holds diskWriteMu across the
		// final verification and swap.
		runLoadAfterProviderConfigTestHook(workingDir)
		if err := publish(publishSnapshot()); err != nil {
			return err
		}
		store.VerifyModelsIntegrityAtLoad()
		return nil
	}); err != nil {
		return nil, err
	}
	return store, nil
}

// ResolveDataDirectory resolves the effective data directory (honoring
// --data-dir / the project's configured data_directory, defaulting to
// <workingDir>/.rush) WITHOUT the network/provider-fetch/persist side
// effects Load performs — safe for rescue commands (sessions kill/reset
// --force) that must keep working even when the network or DB is
// unreachable.
//
// This intentionally stops after the same pure, local, filesystem-only
// steps Load itself performs before its first network call (Providers):
// load the config files, then setDefaults, which fully resolves
// cfg.Options.DataDirectory. Everything after that in Load — Providers
// (network fetch under a 45s timeout), configureProviders,
// configureSelectedModels (which can persist a corrected model selection
// to the operator's real global config) — never runs here.
//
// Does NOT apply Load's workspace-config-merge step (Load's "Load
// workspace config last" block) — but this is not actually a gap:
// Load's own merge snapshots cfg.Options.DataDirectory BEFORE merging in
// the workspace file, then re-runs setDefaults with that pre-merge value
// afterward (see the "Preserve defaults that setDefaults already
// applied" comment above), which unconditionally restores the pre-merge
// DataDirectory. Load itself can never honor a workspace-scoped
// data_directory override either — the two resolutions are equivalent
// for this field, not an approximation.
func ResolveDataDirectory(workingDir, dataDir string) (string, error) {
	groups := docread.LookupConfigCandidateGroups(workingDir)
	configPaths := append(groups.Global, groups.Project...)

	cfg, _, err := loadFromConfigPaths(configPaths)
	if err != nil {
		return "", fmt.Errorf("failed to load config from paths %v: %w", configPaths, err)
	}

	// Same ordered resolution Load performs (SD-D #1143 WS-3 parity), so
	// rescue commands always land on the data directory Load would pick.
	configuredDataDir := ""
	if cfg.Options != nil {
		configuredDataDir = cfg.Options.DataDirectory
	}
	dataDirResolved, _ := resolveDataDirectory(workingDir, dataDir, configuredDataDir)
	return dataDirResolved, nil
}

// ResolveWorktreeDefaultBase resolves options.worktree.default_base by
// replaying the pure, local, pre-network part of Load: the global and
// project/local candidates, then the workspace config merged last with
// the same precedence. No provider discovery, no network, no ktav
// migration, no disk writes. Empty string means the default: the main
// checkout's HEAD.
func ResolveWorktreeDefaultBase(workingDir, dataDir string) (string, error) {
	wo, err := ResolveWorktreeOptions(workingDir, dataDir)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(wo.DefaultBase), nil
}

// ResolveWorktreeOptions resolves the whole options.worktree block by
// replaying the pure, local, pre-network part of Load (see
// ResolveWorktreeDefaultBase).
func ResolveWorktreeOptions(workingDir, dataDir string) (cfgmodel.WorktreeOptions, error) {
	cfg, err := loadLocalConfig(workingDir, dataDir)
	if err != nil {
		return cfgmodel.WorktreeOptions{}, err
	}
	if cfg.Options == nil || cfg.Options.Worktree == nil {
		return cfgmodel.WorktreeOptions{}, nil
	}
	if err := cfg.Options.Worktree.Validate(); err != nil {
		return cfgmodel.WorktreeOptions{}, err
	}
	return *cfg.Options.Worktree, nil
}

// ReviewerModelConfigured reports whether models.reviewer names a model in
// the resolved config (global + project candidates plus the workspace
// config merge). It replays the pure, local, pre-network part of Load: no
// provider discovery, no network, no ktav migration, no disk writes. Used
// by `rush run --until-review-pass` and `rush queue add --until-review-pass`
// to refuse before anything runs when no reviewer is configured.
func ReviewerModelConfigured(workingDir, dataDir string) (bool, error) {
	cfg, err := loadLocalConfig(workingDir, dataDir)
	if err != nil {
		return false, err
	}
	reviewer, ok := cfg.Models[SelectedModelTypeReviewer]
	return ok && reviewer.Model != "", nil
}

// loadLocalConfig loads the global + project config candidates, applies
// setDefaults and merges the workspace config, without any network or
// persist side effect. Shared by the pure resolvers above; it contains
// exactly the loading logic ResolveWorktreeOptions used to inline.
func loadLocalConfig(workingDir, dataDir string) (*Config, error) {
	groups := docread.LookupConfigCandidateGroups(workingDir)
	configPaths := append(groups.Global, groups.Project...)

	cfg, loadedPaths, _, _, err := loadConfigCandidateStableForWorkingDir(configPaths, workingDir)
	if err != nil {
		return nil, fmt.Errorf("failed to load config from paths %v: %w", configPaths, err)
	}

	// Same ordered data-directory resolution Load performs, so the
	// workspace file we merge below is the one Load would pick.
	configuredDataDir := ""
	if cfg.Options != nil {
		configuredDataDir = cfg.Options.DataDirectory
	}
	dataDirResolved, _ := resolveDataDirectory(workingDir, dataDir, configuredDataDir)
	setDefaults(cfg, workingDir, dataDirResolved)

	workspaceDiscoveryPath := docread.NormalizeDiscoveryPath(docread.WorkspaceConfigPath(cfg.Options.DataDirectory))
	workspacePath := docread.NormalizeReloadPath(workspaceDiscoveryPath)
	if !docread.PathAlreadyLoaded(loadedPaths, workspacePath) && workingDir != "" {
		expectedOwner, enforceOwner, ownerErr := docread.ConfigOwnerForWorkingDir(workingDir)
		if ownerErr != nil {
			return nil, fmt.Errorf("failed to determine workspace config owner: %w", ownerErr)
		}
		wsData, _, readErr := docread.ReadStableConfigFileOwned(workspaceDiscoveryPath, expectedOwner, enforceOwner)
		if readErr == nil {
			wsData, err = docread.DecodeConfigDocument(workspaceDiscoveryPath, wsData)
			if err != nil {
				return nil, fmt.Errorf("failed to decode workspace config %s: %w", workspacePath, err)
			}
		}
		if readErr == nil && len(wsData) > 0 {
			if !json.Valid(wsData) {
				return nil, fmt.Errorf("invalid JSON in config file %s", workspacePath)
			}
			merged, mergeErr := loadFromBytes(append([][]byte{mustMarshalConfig(cfg)}, wsData))
			if mergeErr != nil {
				return nil, fmt.Errorf("failed to merge workspace config %s: %w", workspacePath, mergeErr)
			}
			// Preserve defaults that setDefaults already applied.
			setDefaults(merged, workingDir, cfg.Options.DataDirectory)
			cfg = merged
		}
	}

	return cfg, nil
}

// mustMarshalConfig marshals the config to JSON bytes, returning empty JSON on
// error.
func mustMarshalConfig(cfg *Config) []byte {
	data, err := json.Marshal(cfg)
	if err != nil {
		return []byte("{}")
	}
	return data
}

func assignIfNil[T any](ptr **T, val T) {
	if *ptr == nil {
		*ptr = &val
	}
}

func isAppleTerminal() bool { return os.Getenv("TERM_PROGRAM") == "Apple_Terminal" }

// logStartupNotice emits a non-actionable startup diagnostic at Warn
// level only when debug mode is enabled. These notices describe an
// environment-derived default the user cannot act on from a scripted
// invocation ("no git repo means limited walk depth", "Apple Terminal
// means transparent mode"); the config adjustment itself still applies.
// They fired unconditionally on every invocation, including `rush run
// --json` and the `logs`/`sessions`/`mcp` scripting commands,
// polluting stderr that orchestrators capture.
//
// Fork patch (orchestrator UX): callers pass cfg.Options.Debug (which
// folds in both the --debug flag and options.debug from the config
// file), so the verbose path — `rush --debug`, `rush run --debug`,
// OR `"options": {"debug": true}` — still surfaces them while default
// and scripted paths stay quiet. Real provider/config/auth warnings
// elsewhere in Load are unaffected.
func logStartupNotice(debug bool, msg string, args ...any) {
	if !debug {
		return
	}
	slog.Warn(msg, args...)
}

func configureProviders(ctx context.Context, cfg *Config, baseEnv env.Env, resolver VariableResolver, knownProviders []catwalk.Provider, dropField func(Scope, string), cliModels func() []catalog.LocalCLIModel) error {
	return provresolve.ConfigureProvidersWithScope(ctx, cfg, baseEnv, resolver, knownProviders, dropField, cliModels, nil)
}

func validateAutoPurgeOptions(options *Options) error {
	if options == nil {
		return nil
	}
	value := strings.TrimSpace(options.AutoPurgeMaxAge)
	if value == "" {
		if options.AutoPurgeMaxAge != "" {
			return fmt.Errorf("options.auto_purge_max_age: value must not be whitespace-only")
		}
		return nil
	}
	age, err := parseAutoPurgeDuration(value)
	if err != nil || age < 24*time.Hour {
		return fmt.Errorf("options.auto_purge_max_age: invalid duration %q; must be a valid duration of at least 1d (for example 30d)", value)
	}
	return nil
}

// validateMaxConcurrentRuns checks the numeric run and stream limits.
func validateMaxConcurrentRuns(options *Options) error {
	if options == nil {
		return nil
	}
	if err := options.ValidateToolInputLimits(); err != nil {
		return err
	}
	if options.MaxConcurrentRuns < 0 {
		return fmt.Errorf("options.max_concurrent_runs: must be a non-negative integer (got %d)", options.MaxConcurrentRuns)
	}
	return nil
}

const maxConcurrentRunsEnv = "RUSH_MAX_RUNS"

// ParseMaxConcurrentRunsEnv parses one RUSH_MAX_RUNS value. Invalid values
// are a clear error, never silently unlimited.
func ParseMaxConcurrentRunsEnv(raw string) (int, error) {
	n, err := strconv.Atoi(raw)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%s: invalid value %q: must be a non-negative integer", maxConcurrentRunsEnv, raw)
	}
	return n, nil
}

// ResolveMaxConcurrentRuns resolves the machine-wide run ceiling: the
// global config slots only (the key is global-only, so a workspace config
// can never raise or lower the ceiling), then the RUSH_MAX_RUNS override.
// Unset everywhere resolves to 0 = unlimited.
func ResolveMaxConcurrentRuns() (int, error) {
	groups := docread.LookupConfigCandidateGroups("")
	cfg, _, _, _, err := loadConfigCandidateStableForWorkingDir(groups.Global, "")
	if err != nil {
		return 0, fmt.Errorf("failed to load global config for options.max_concurrent_runs: %w", err)
	}
	value := 0
	if cfg.Options != nil {
		if err := validateMaxConcurrentRuns(cfg.Options); err != nil {
			return 0, err
		}
		value = cfg.Options.MaxConcurrentRuns
	}
	if raw := strings.TrimSpace(os.Getenv(maxConcurrentRunsEnv)); raw != "" {
		return ParseMaxConcurrentRunsEnv(raw)
	}
	return value, nil
}

// GlobalMaxConcurrentRuns reads the raw global-only key: the configured
// value and a validation error for an invalid one. Set reports a non-zero
// configured value; an explicit 0 and an absent key are indistinguishable
// after decoding and both mean unlimited.
func GlobalMaxConcurrentRuns() (value int, set bool, err error) {
	groups := docread.LookupConfigCandidateGroups("")
	cfg, _, _, _, err := loadConfigCandidateStableForWorkingDir(groups.Global, "")
	if err != nil {
		return 0, false, fmt.Errorf("failed to load global config for options.max_concurrent_runs: %w", err)
	}
	if cfg.Options == nil {
		return 0, false, nil
	}
	if err := validateMaxConcurrentRuns(cfg.Options); err != nil {
		return 0, true, err
	}
	return cfg.Options.MaxConcurrentRuns, cfg.Options.MaxConcurrentRuns != 0, nil
}

func ParseAutoPurgeDuration(value string) (time.Duration, error) {
	return parseAutoPurgeDuration(value)
}

func parseAutoPurgeDuration(value string) (time.Duration, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, fmt.Errorf("empty duration")
	}
	lower := strings.ToLower(value)
	index := 0
	for index < len(lower) && (lower[index] >= '0' && lower[index] <= '9' || lower[index] == '.') {
		index++
	}
	if index > 0 {
		number, err := strconv.ParseFloat(lower[:index], 64)
		if err != nil || number <= 0 || math.IsInf(number, 0) || math.IsNaN(number) {
			return 0, fmt.Errorf("invalid positive duration %q", value)
		}
		var unit time.Duration
		switch lower[index:] {
		case "s", "sec":
			unit = time.Second
		case "min":
			unit = time.Minute
		case "h":
			unit = time.Hour
		case "d":
			unit = 24 * time.Hour
		case "w":
			unit = 7 * 24 * time.Hour
		case "m", "mo", "mon":
			unit = 30 * 24 * time.Hour
		case "y":
			unit = 365 * 24 * time.Hour
		default:
			unit = 0
		}
		if unit > 0 {
			nanos := number * float64(unit)
			if nanos < 1 || nanos > float64(math.MaxInt64) {
				return 0, fmt.Errorf("duration out of range %q", value)
			}
			return time.Duration(nanos), nil
		}
	}
	// Preserve compound and sub-second time.ParseDuration forms, while
	// keeping the established session-age meanings for d/w/month/year.
	duration, err := time.ParseDuration(lower)
	if err != nil || duration <= 0 {
		return 0, fmt.Errorf("invalid positive duration %q", value)
	}
	return duration, nil
}

// Default-value application: setDefaults fills in every option, path, and
// model-map field that the merged config files left unset.
func setDefaults(c *Config, workingDir, dataDir string) {
	if c.Options == nil {
		c.Options = &Options{}
	}
	if c.Options.AutoPurgeMaxAge == "" {
		c.Options.AutoPurgeMaxAge = "30d"
	}
	if c.Options.TUI == nil {
		c.Options.TUI = &TUIOptions{}
	}
	if len(c.Options.GlobalContextPaths) == 0 {
		rushConfigDir := filepath.Dir(GlobalConfig())
		c.Options.GlobalContextPaths = []string{
			filepath.Join(rushConfigDir, "RUSH.md"),
			filepath.Join(filepath.Dir(rushConfigDir), "AGENTS.md"),
		}
	}
	slices.Sort(c.Options.GlobalContextPaths)
	c.Options.GlobalContextPaths = slices.Compact(c.Options.GlobalContextPaths)

	if dataDir != "" {
		c.Options.DataDirectory = dataDir
	} else if c.Options.DataDirectory == "" {
		if path, ok := fsext.LookupClosestBounded(workingDir, projectBoundary(workingDir), defaultDataDirectory); ok {
			c.Options.DataDirectory = path
		} else {
			c.Options.DataDirectory = filepath.Join(workingDir, defaultDataDirectory)
		}
	}
	c.Options.DataDirectory = filepath.Clean(filepathext.SmartJoin(workingDir, c.Options.DataDirectory))
	if c.Providers == nil {
		c.Providers = csync.NewMap[string, ProviderConfig]()
	}
	if c.Models == nil {
		c.Models = make(map[SelectedModelType]SelectedModel)
	}
	if c.RecentModels == nil {
		c.RecentModels = make(map[SelectedModelType][]SelectedModel)
	}
	if c.MCP == nil {
		c.MCP = make(map[string]MCPConfig)
	}

	// Add the default context paths if they are not already present
	c.Options.ContextPaths = append(slices.Clone(defaultContextPaths), c.Options.ContextPaths...)
	slices.Sort(c.Options.ContextPaths)
	c.Options.ContextPaths = slices.Compact(c.Options.ContextPaths)

	// Add the prompt-advertised default skills directories if not already
	// present. These are the prompt-facing lists: other tools' directories
	// (~/.claude/skills, .claude/skills, .cursor/skills) are excluded, while
	// command loading still discovers the full set (see load_skills.go).
	for _, dir := range GlobalPromptSkillsDirs() {
		if !slices.Contains(c.Options.SkillsPaths, dir) {
			c.Options.SkillsPaths = append(c.Options.SkillsPaths, dir)
		}
	}

	// Project specific skills dirs, prompt-advertised subset.
	c.Options.SkillsPaths = append(c.Options.SkillsPaths, ProjectPromptSkillsDirs(workingDir)...)

	if str, ok := os.LookupEnv("RUSH_DISABLE_PROVIDER_AUTO_UPDATE"); ok {
		c.Options.DisableProviderAutoUpdate, _ = strconv.ParseBool(str)
	}

	if str, ok := os.LookupEnv("RUSH_DISABLE_DEFAULT_PROVIDERS"); ok {
		c.Options.DisableDefaultProviders, _ = strconv.ParseBool(str)
	}

	if c.Options.Attribution == nil {
		c.Options.Attribution = &Attribution{
			TrailerStyle:  TrailerStyleAssistedBy,
			GeneratedWith: true,
		}
	} else if c.Options.Attribution.TrailerStyle == "" {
		// Migrate deprecated co_authored_by or apply default
		if c.Options.Attribution.CoAuthoredBy != nil {
			if *c.Options.Attribution.CoAuthoredBy {
				c.Options.Attribution.TrailerStyle = TrailerStyleCoAuthoredBy
			} else {
				c.Options.Attribution.TrailerStyle = TrailerStyleNone
			}
		} else {
			c.Options.Attribution.TrailerStyle = TrailerStyleAssistedBy
		}
	}
	c.Options.InitializeAs = cmp.Or(c.Options.InitializeAs, defaultInitializeAs)
}

// Config-file discovery and merging: the bounded upward search for
// rush.json files, duplicate-workspace-config detection, and the JSON
// merge that folds every loaded document into one Config.
// lookupConfigs searches config files starting at cwd and walking up
// through the current project. The upward walk stops at the git
// working tree root when one can be detected, otherwise at cwd itself,
// so an unrelated rush.json placed above the project is never picked
// up. Global user-level config locations are always included
// regardless of the boundary.
func lookupConfigs(cwd string) []string {
	candidates := docread.LookupConfigCandidateGroups(cwd)
	// Keep global provenance separate from project provenance. The old
	// first-three rule silently classified a project file as global whenever a
	// global candidate was rejected by the owner policy.
	result := slices.Clone(candidates.Global)
	for _, path := range candidates.Project {
		if info, err := os.Stat(path); err == nil && !info.IsDir() {
			result = append(result, path)
		}
	}
	return result
}

func loadFromConfigPaths(configPaths []string) (*Config, []string, error) {
	cfg, loaded, _, err := loadFromConfigPathsStable(configPaths)
	return cfg, loaded, err
}

// loadFromConfigPathsStable loads each path from a bounded stable byte read.
// The returned fingerprints describe the exact bytes supplied to the JSON
// merge, rather than a separate stat taken before the read. That distinction
// is what rejects an ABA edit (A -> B -> A) when B was the candidate parsed.
func loadFromConfigPathsStable(configPaths []string) (*Config, []string, map[string]reloadFileFingerprint, error) {
	cfg, loaded, fingerprints, _, err := loadConfigCandidateStableForWorkingDir(configPaths, "")
	return cfg, loaded, fingerprints, err
}

func loadConfigCandidateStable(configPaths []string) (*Config, []string, map[string]reloadFileFingerprint, []stableConfigDocument, error) {
	return loadConfigCandidateStableForWorkingDir(configPaths, "")
}

func loadConfigCandidateStableForWorkingDir(configPaths []string, workingDir string) (*Config, []string, map[string]reloadFileFingerprint, []stableConfigDocument, error) {
	documents, err := docread.ReadStableConfigDocumentsWithOwner(configPaths, func(path string) (int, bool, error) {
		return docread.ConfigOwnerPolicyForPath(path, workingDir)
	})
	if err != nil {
		return nil, nil, nil, nil, err
	}
	for _, document := range documents {
		if document.Present && len(document.Data) > 0 && !json.Valid(document.Data) {
			return nil, nil, nil, nil, fmt.Errorf("invalid JSON in config file %s", document.Path)
		}
		if document.Present {
			if err := validateMCPDisabledOverlays(document.Data); err != nil {
				return nil, nil, nil, nil, fmt.Errorf("invalid MCP configuration in config file %s: %w", document.Path, err)
			}
		}
	}
	configs, loaded, fingerprints := docread.ConfigDocumentBytes(documents)
	docread.AddDocumentAliasFingerprints(fingerprints, documents)

	cfg, err := loadFromBytes(configs)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	return cfg, loaded, fingerprints, documents, nil
}
