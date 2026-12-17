// Package cfgstore: the config store engine (snapshots, reload, disk sync,
// MCP/OAuth write paths, settings staleness). Formed by a pure byte-preserving
// merge of the original 16 leaf files; see docs/plans/2026-11-26-cfgstore-ledger.tsv.

package cfgstore

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/config/domains/datadir"
	"github.com/PHPCraftdream/rush/internal/config/io/docread"
	"github.com/PHPCraftdream/rush/internal/config/io/slots"
	cfgmodel "github.com/PHPCraftdream/rush/internal/config/model"
	"github.com/PHPCraftdream/rush/internal/config/providers/provresolve"
)

// ReadModelsAtScope reads the per-scope `models.smart` / `models.fast` entries
// directly from the on-disk file for the given scope, ignoring any merge with
// the other scope. Returns (nil, nil) for a slot that the scope's file does not
// define; returns an error only on read/parse failure. Used by `rush models
// state` to show "what each scope says" alongside the effective merged view.
//
// Fork patch: batch 11 — `rush models state` needs per-scope visibility.
func (s *ConfigStore) ReadModelsAtScope(scope Scope) (smart, fast *SelectedModel, err error) {
	all, err := s.ReadAllModelsAtScope(scope)
	if err != nil {
		return nil, nil, err
	}
	return all[SelectedModelTypeSmart], all[SelectedModelTypeFast], nil
}

// ReadAllModelsAtScope reads the per-scope `models.*` entries for all four
// slots (smart, fast, worker, reviewer) directly from the on-disk file for
// the given scope, ignoring any merge with the other scope. Missing slots are
// absent from the returned map; returns an error only on read/parse failure.
//
// Fork patch: worker/reviewer CLI settability — `rush models state` needs
// per-scope visibility into all four slots, not just smart/fast.
func (s *ConfigStore) ReadAllModelsAtScope(scope Scope) (map[SelectedModelType]*SelectedModel, error) {
	path, perr := s.configPath(scope)
	if perr != nil {
		// No path for this scope (e.g. workspace not initialised) — treat as
		// "nothing set". Not an error.
		return map[SelectedModelType]*SelectedModel{}, nil
	}
	// Read through the format-aware document layer: under Ktav activation
	// the slot's active file may be rush.ktav (raw Ktav bytes are NOT JSON),
	// and a legacy rush.json may have been archived as rush.json.bak during
	// migration. ReadConfigDocumentLight selects the active slot and decodes
	// Ktav to JSON-shaped bytes; JSON documents come back byte-identical.
	// An os.IsNotExist still means "the slot has no document".
	data, rerr := slots.ReadConfigDocumentLight(path)
	if rerr != nil {
		if os.IsNotExist(rerr) {
			return map[SelectedModelType]*SelectedModel{}, nil
		}
		return nil, fmt.Errorf("read %s: %w", path, rerr)
	}
	var sm struct {
		Models map[SelectedModelType]SelectedModel `json:"models"`
	}
	if err := json.Unmarshal(data, &sm); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	out := make(map[SelectedModelType]*SelectedModel, len(sm.Models))
	for _, slot := range []SelectedModelType{SelectedModelTypeSmart, SelectedModelTypeFast, SelectedModelTypeWorker, SelectedModelTypeReviewer} {
		if v, ok := sm.Models[slot]; ok {
			v := v
			out[slot] = &v
		}
	}
	return out, nil
}

// ReadContextWindowsAtScope reads the per-scope context_windows overrides
// directly from the on-disk file for the given scope, ignoring the other
// scope. Missing files or keys return an empty map.
func (s *ConfigStore) ReadContextWindowsAtScope(scope Scope) (map[string]int64, error) {
	path, perr := s.configPath(scope)
	if perr != nil {
		return map[string]int64{}, nil
	}
	data, rerr := slots.ReadConfigDocumentLight(path)
	if rerr != nil {
		if os.IsNotExist(rerr) {
			return map[string]int64{}, nil
		}
		return nil, fmt.Errorf("read %s: %w", path, rerr)
	}
	var doc struct {
		ContextWindows map[string]int64 `json:"context_windows"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	if doc.ContextWindows == nil {
		return map[string]int64{}, nil
	}
	return doc.ContextWindows, nil
}

// ResolveModelContextWindow resolves one model's effective context window
// from user overrides, provider-discovered cache, and catalog default.
func (s *ConfigStore) ResolveModelContextWindow(providerID, modelID string) (int64, string, time.Time, error) {
	global, err := s.ReadContextWindowsAtScope(cfgmodel.ScopeGlobal)
	if err != nil {
		return 0, "", time.Time{}, fmt.Errorf("read global scope: %w", err)
	}
	local, err := s.ReadContextWindowsAtScope(ScopeWorkspace)
	if err != nil {
		return 0, "", time.Time{}, fmt.Errorf("read local scope: %w", err)
	}
	cfg := s.Config()
	key := cfgmodel.ModelContextWindowKey(providerID, modelID)
	if local[key] <= 0 && cfg != nil {
		// The display resolves from the same files the loader merged
		// (LoadedPaths is root-first, nearest-last): the nearest project
		// file with a positive value wins. The workspace path was already
		// folded into `local` above; the global path is not a project
		// override. The loader reads THREE global slots (system, home config,
		// home data); none of them is a project file.
		notProject := map[string]bool{datadir.CanonicalConfigPath(s.loadSnapshot().workspacePath): true}
		for _, slot := range []string{datadir.SystemConfigSlot(), datadir.GlobalConfig(), datadir.GlobalConfigData()} {
			notProject[datadir.CanonicalConfigPath(slots.ActiveConfigFileName(slot))] = true
		}
		for _, path := range s.LoadedPaths() {
			if notProject[datadir.CanonicalConfigPath(path)] {
				continue
			}
			data, readErr := slots.ReadConfigDocumentLight(path)
			if readErr != nil {
				continue
			}
			var doc struct {
				ContextWindows map[string]int64 `json:"context_windows"`
			}
			if json.Unmarshal(data, &doc) == nil && doc.ContextWindows[key] > 0 {
				local[key] = doc.ContextWindows[key]
			}
		}
	}
	window, source, fetchedAt := provresolve.ResolveModelContextWindow(cfg, s.Resolver(), providerID, modelID, global, local)
	return window, source, fetchedAt, nil
}

// UpdatePreferredModel updates the preferred model for the given type and
// persists it to the config file at the given scope.
func (s *ConfigStore) UpdatePreferredModel(scope Scope, modelType SelectedModelType, model SelectedModel) error {
	return s.UpdatePreferredModelWithAuthority(scope, modelType, model, SettingsAuthorityGuarded)
}

// UpdatePreferredModelWithAuthority is UpdatePreferredModel with an explicit
// per-call write authority; see UpdatePreferredModelsWithAuthority for the
// trusted-UI exception contract.
func (s *ConfigStore) UpdatePreferredModelWithAuthority(scope Scope, modelType SelectedModelType, model SelectedModel, authority SettingsWriteAuthority) error {
	return s.UpdatePreferredModelsWithAuthority(scope, map[SelectedModelType]SelectedModel{modelType: model}, authority)
}

// UpdatePreferredModels updates and persists multiple model slots (e.g.
// smart/fast/worker/reviewer) in a single write via SetConfigFields, so
// callers that need to set several slots at once (like `rush models use`)
// get one atomic on-disk write instead of one write per slot. Callers are
// responsible for validating every entry in models BEFORE calling this —
// this function assumes all inputs are already valid and only performs
// writes; it does not partially apply on error, but nor does it need to,
// since validation is expected to have already happened.
func (s *ConfigStore) UpdatePreferredModels(scope Scope, models map[SelectedModelType]SelectedModel) error {
	return s.UpdatePreferredModelsWithAuthority(scope, models, SettingsAuthorityGuarded)
}

// UpdatePreferredModelsWithAuthority is UpdatePreferredModels with an
// explicit per-call write authority; see SetConfigFieldsWithAuthority for
// the trusted-UI exception contract. Only the password/settings-lock veto
// is lifted for this single write; model-integrity signing and recent-model
// bookkeeping are unchanged.
func (s *ConfigStore) UpdatePreferredModelsWithAuthority(scope Scope, models map[SelectedModelType]SelectedModel, authority SettingsWriteAuthority) error {
	if len(models) == 0 {
		return nil
	}
	fields := make(map[string]any, len(models))
	for modelType, model := range models {
		fields[fmt.Sprintf("models.%s", modelType)] = model
	}
	if err := s.SetConfigFieldsWithAuthority(scope, fields, authority); err != nil {
		if errors.Is(err, ErrSettingsLocked) || errors.Is(err, ErrWrongPassword) {
			return err
		}
		return fmt.Errorf("failed to update preferred models: %w", err)
	}
	s.updateConfig(func(cfgCopy *Config) {
		cfgCopy.Models = maps.Clone(cfgCopy.Models)
		if cfgCopy.Models == nil {
			cfgCopy.Models = make(map[SelectedModelType]SelectedModel, len(models))
		}
		for modelType, model := range models {
			cfgCopy.Models[modelType] = model
		}
	})
	for modelType, model := range models {
		if err := s.recordRecentModel(scope, modelType, model); err != nil {
			return err
		}
	}
	return nil
}

// SetSelectedModelRuntime overrides a single model slot (smart/fast/
// worker/reviewer) in memory ONLY — no disk write, no autoReload, no
// recent-models bookkeeping. It exists for callers that need a
// process-lifetime override rather than a persisted preference, e.g.
// `rush run --model=...`/--fast-model=...`, which temporarily swaps the
// active model for one non-interactive invocation and must NOT leave that
// override sitting in rush.json for the next run to inherit.
//
// Before this method existed, that one-shot CLI override went through
// app.config.Config().Models[...] = ... — mutating the map returned by
// Config() directly from a different package, bypassing ConfigStore
// entirely and racing any concurrent reader of the same map. Now it goes
// through the same copy-on-write path (updateConfig) as every other
// mutator, just without the SetConfigFields disk round-trip.
func (s *ConfigStore) SetSelectedModelRuntime(modelType SelectedModelType, model SelectedModel) {
	s.updateConfig(func(cfgCopy *Config) {
		cfgCopy.Models = maps.Clone(cfgCopy.Models)
		if cfgCopy.Models == nil {
			cfgCopy.Models = make(map[SelectedModelType]SelectedModel, 1)
		}
		cfgCopy.Models[modelType] = model
	})
}

// UpdateAgentAllowedTools replaces the given agent's AllowedTools in memory
// ONLY (not persisted to disk), via the same copy-on-write publish path as
// every other in-memory-only mutator (see SetSelectedModelRuntime,
// SetProviderRuntimeConfig). The change is published as a new generation
// instead of mutating whatever *Config a concurrent reader currently holds
// via Config() in place.
//
// It exists for callers like app.disableToolsInConfig (`rush run`'s
// sub-agent ban / smart+worker bypass), which used to do
// cfg := app.config.Config(); cfg.Agents[id] = agent — writing straight into
// the map backing the currently-published snapshot. Config() is documented
// as read-only after load; any reader that captured a *Config pointer before
// that write (e.g. a concurrent goroutine mid-turn) would see the mutated
// AllowedTools retroactively, and any reader that captures one after would
// see it too even though no new generation was actually published. Routing
// through updateConfig instead clones Agents (a map, so updateConfig's
// shallow top-level *Config copy alone does not protect it — mutate is
// responsible for cloning nested maps, see updateConfig's doc comment)
// before writing the single entry, so old snapshots are left untouched.
func (s *ConfigStore) UpdateAgentAllowedTools(agentID string, tools []string) {
	s.updateConfig(func(cfgCopy *Config) {
		cfgCopy.Agents = maps.Clone(cfgCopy.Agents)
		agent := cfgCopy.Agents[agentID]
		agent.AllowedTools = tools
		cfgCopy.Agents[agentID] = agent
	})
}

// recordRecentModel records a model in the recent models list.
func (s *ConfigStore) recordRecentModel(scope Scope, modelType SelectedModelType, model SelectedModel) error {
	if model.Provider == "" || model.Model == "" {
		return nil
	}

	eq := func(a, b SelectedModel) bool {
		return a.Provider == b.Provider && a.Model == b.Model
	}

	entry := SelectedModel{
		Provider: model.Provider,
		Model:    model.Model,
	}

	current := s.loadSnapshot().config.RecentModels[modelType]
	withoutCurrent := slices.DeleteFunc(slices.Clone(current), func(existing SelectedModel) bool {
		return eq(existing, entry)
	})

	updated := append([]SelectedModel{entry}, withoutCurrent...)
	if len(updated) > maxRecentModelsPerType {
		updated = updated[:maxRecentModelsPerType]
	}

	if slices.EqualFunc(current, updated, eq) {
		return nil
	}

	s.updateConfig(func(cfgCopy *Config) {
		cfgCopy.RecentModels = maps.Clone(cfgCopy.RecentModels)
		if cfgCopy.RecentModels == nil {
			cfgCopy.RecentModels = make(map[SelectedModelType][]SelectedModel)
		}
		cfgCopy.RecentModels[modelType] = updated
	})

	if err := s.SetConfigField(scope, fmt.Sprintf("recent_models.%s", modelType), updated); err != nil {
		return fmt.Errorf("failed to persist recent models: %w", err)
	}

	return nil
}

// RecordRecentModel records the given model as recently used and persists to disk.
func (s *ConfigStore) RecordRecentModel(scope Scope, modelType SelectedModelType, model SelectedModel) error {
	return s.recordRecentModel(scope, modelType, model)
}

// RemoveRecentModel removes a model from the recent list and persists to disk.
func (s *ConfigStore) RemoveRecentModel(scope Scope, modelType SelectedModelType, model SelectedModel) error {
	current := s.loadSnapshot().config.RecentModels[modelType]
	if current == nil {
		return nil
	}
	updated := slices.DeleteFunc(slices.Clone(current), func(m SelectedModel) bool {
		return m.Provider == model.Provider && m.Model == model.Model
	})
	if len(updated) == len(current) {
		return nil
	}
	s.updateConfig(func(cfgCopy *Config) {
		cfgCopy.RecentModels = maps.Clone(cfgCopy.RecentModels)
		cfgCopy.RecentModels[modelType] = updated
	})
	if err := s.SetConfigField(scope, fmt.Sprintf("recent_models.%s", modelType), updated); err != nil {
		return fmt.Errorf("failed to persist recent models: %w", err)
	}
	return nil
}

// anySettingsLockExists reports whether any settings lock file is present.
// A read error counts as "lock exists" and fails closed. The check itself
// lives in the settings component (settings.Store.AnyLockExists).
// Moved verbatim from the root package's models_integrity.go.
func (s *ConfigStore) anySettingsLockExists() bool {
	return s.settings.AnyLockExists()
}

// verifyModelsIntegrityAtLoad performs the one-time startup check. It never
// fails Load and never writes anything; it only records the result.
// Moved verbatim from the root package's models_integrity.go.
func (s *ConfigStore) verifyModelsIntegrityAtLoad() {
	s.settings.VerifyModelsIntegrityAtLoad()
}

// ModelsIntegrity returns the one-time startup check result. It is computed
// only during Load and never recomputed by reload.
// Moved verbatim from the root package's models_integrity.go.
func (s *ConfigStore) ModelsIntegrity() error {
	return s.settings.ModelsIntegrity()
}

// configFieldRemoval is internal to typed atomic set-and-remove operations.
type configFieldRemoval struct{}

// CustomRoleUpdate changes a model without implicitly resetting its tool ceiling.
type CustomRoleUpdate struct {
	Model        SelectedModel
	Tools        *[]string
	InheritTools bool
}

func customRoleConfigKey(name string) string {
	// The colon forces an object key even for a numeric role name.
	return "roles.:" + strings.ReplaceAll(name, ".", `\.`)
}

func (s *ConfigStore) SetCustomRole(scope Scope, name string, update CustomRoleUpdate) error {
	return s.SetCustomRoleWithAuthority(scope, name, update, SettingsAuthorityGuarded)
}

func (s *ConfigStore) SetCustomRoleWithAuthority(scope Scope, name string, update CustomRoleUpdate, authority SettingsWriteAuthority) error {
	if err := ValidateCustomRoleName(name); err != nil {
		return err
	}
	if update.Tools != nil && update.InheritTools {
		return fmt.Errorf("tools and inherit-tools are mutually exclusive")
	}
	if err := (CustomRole{SelectedModel: update.Model, Tools: update.Tools}).Validate(); err != nil {
		return err
	}
	encoded, err := json.Marshal(update.Model)
	if err != nil {
		return err
	}
	var profile map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &profile); err != nil {
		return err
	}
	prefix := customRoleConfigKey(name)
	fields := make(map[string]any)
	for field, value := range profile {
		fields[prefix+"."+field] = value
	}
	fields[prefix+".reasoning_effort"] = update.Model.ReasoningEffort
	fields[prefix+".service_tier"] = update.Model.ServiceTier
	fields[prefix+".think"] = update.Model.Think
	if update.Tools != nil {
		patterns := append([]string{}, (*update.Tools)...)
		fields[prefix+".tools"] = patterns
	} else if update.InheritTools {
		fields[prefix+".tools"] = configFieldRemoval{}
	}
	return s.SetConfigFieldsWithAuthority(scope, fields, authority)
}

func (s *ConfigStore) RemoveCustomRole(scope Scope, name string) error {
	return s.RemoveCustomRoleWithAuthority(scope, name, SettingsAuthorityGuarded)
}

func (s *ConfigStore) RemoveCustomRoleWithAuthority(scope Scope, name string, authority SettingsWriteAuthority) error {
	if err := ValidateCustomRoleName(name); err != nil {
		return err
	}
	return s.RemoveConfigFieldWithAuthority(scope, customRoleConfigKey(name), authority)
}

// CustomRolesForScope reads only the selected document, not the effective merge.
func (s *ConfigStore) CustomRolesForScope(scope Scope) (map[string]CustomRole, error) {
	path, err := s.configPath(scope)
	if err != nil {
		return nil, err
	}
	doc, err := docread.ReadSettingsDocument(path)
	if os.IsNotExist(err) {
		return map[string]CustomRole{}, nil
	}
	if err != nil {
		return nil, err
	}
	_, roles, err := stripCustomRoleOverlays([][]byte{doc.JSONBytes})
	return roles, err
}
