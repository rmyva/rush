// Provider credential management: setting and removing API keys, runtime
// (in-memory-only) provider config updates, OAuth token refresh with
// cross-session disk recovery, and the GitHub Copilot import path.
package oauthcred

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"time"

	"charm.land/catwalk/pkg/catwalk"
	"github.com/PHPCraftdream/rush/internal/config/domains/oauth"
	"github.com/PHPCraftdream/rush/internal/config/domains/oauth/copilot"
	"github.com/PHPCraftdream/rush/internal/config/io/cfgcommit"
	"github.com/PHPCraftdream/rush/internal/config/io/docread"
	"github.com/PHPCraftdream/rush/internal/config/io/slots"
	cfgmodel "github.com/PHPCraftdream/rush/internal/config/model"
	"github.com/PHPCraftdream/rush/internal/config/store/oauthjournal"
	"github.com/PHPCraftdream/rush/internal/kit/sync/csync"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// SetProviderAPIKey sets the API key for a provider and persists it. It
// always writes with the guarded authority: the settings-lock veto applies
// as before the authority parameter existed.
func (s *Store) SetProviderAPIKey(scope cfgmodel.Scope, providerID string, apiKey any) error {
	return s.SetProviderAPIKeyWithAuthority(scope, providerID, apiKey, cfgmodel.SettingsAuthorityGuarded)
}

// SetProviderAPIKeyWithAuthority is SetProviderAPIKey with an explicit
// per-call write authority; see SetConfigFieldsWithAuthority for the
// trusted-UI exception contract. Only the password/settings-lock veto is
// lifted for the persisted writes in this single call.
func (s *Store) SetProviderAPIKeyWithAuthority(scope cfgmodel.Scope, providerID string, apiKey any, authority cfgmodel.SettingsWriteAuthority) error {
	s.credentialWriteMu.Lock()
	defer s.credentialWriteMu.Unlock()

	var providerConfig cfgmodel.ProviderConfig
	var exists bool
	var setKeyOrToken func()

	switch v := apiKey.(type) {
	case string:
		if err := s.port.SetConfigFieldWithAuthority(scope, fmt.Sprintf("providers.%s.api_key", providerID), v, authority); err != nil {
			return fmt.Errorf("failed to save api key to config file: %w", err)
		}
		setKeyOrToken = func() { providerConfig.APIKey = v }
	case *oauth.Token:
		if err := s.port.SetConfigFieldsWithAuthority(scope, map[string]any{
			fmt.Sprintf("providers.%s.api_key", providerID): v.AccessToken,
			fmt.Sprintf("providers.%s.oauth", providerID):   v,
		}, authority); err != nil {
			return err
		}
		setKeyOrToken = func() {
			providerConfig.APIKey = v.AccessToken
			providerConfig.OAuthToken = v
			switch providerID {
			case string(catwalk.InferenceProviderCopilot):
				providerConfig.SetupGitHubCopilot()
			}
		}
	}

	if hook := s.credentialSetBeforePublish; hook != nil {
		hook()
	}

	// publishMu is held for the whole read-modify-publish cycle below, and
	// the update is published as a genuinely new *Config/generation (via
	// publishLocked) rather than mutated in place on the currently-published
	// snapshot's Providers map. Mutating sn.config.Providers directly (the
	// old behavior here) is memory-safe on its own (Providers has its own
	// RWMutex) but breaks the immutable-snapshot contract: it silently
	// changes what any snapshot captured earlier (e.g. via Snapshot(), or a
	// *Config a concurrent reader is mid-read on) sees for providerID, with
	// no generation bump and no cache invalidation — exactly the torn-read
	// hazard Snapshot() exists to prevent. This mirrors the bug fixed in
	// SetProviderRuntimeConfig (task #341, P1-3) and RemoveProviderAPIKey
	// (task #437, P1-2); SetProviderAPIKey itself was missed by that pass.
	s.port.LockPublish()
	defer s.port.UnlockPublish()

	sn := s.port.LoadSnapshot()
	providerConfig, exists = sn.Config().Providers.Get(providerID)
	if !exists {
		var foundProvider *catwalk.Provider
		for _, p := range sn.KnownProviders() {
			if string(p.ID) == providerID {
				foundProvider = &p
				break
			}
		}
		if foundProvider == nil {
			return fmt.Errorf("provider with ID %s not found in known providers", providerID)
		}
		providerConfig = cfgmodel.ProviderConfig{
			ID:           providerID,
			Name:         foundProvider.Name,
			BaseURL:      foundProvider.APIEndpoint,
			Type:         foundProvider.Type,
			Disable:      false,
			ExtraHeaders: make(map[string]string),
			ExtraParams:  make(map[string]string),
			Models:       foundProvider.Models,
		}
	}
	setKeyOrToken()

	next := sn.Clone()
	var cfgCopy cfgmodel.Config
	if sn.Config() != nil {
		cfgCopy = *sn.Config()
	}
	var providersCopy map[string]cfgmodel.ProviderConfig
	if sn.Config() != nil && sn.Config().Providers != nil {
		providersCopy = sn.Config().Providers.Copy()
	} else {
		providersCopy = make(map[string]cfgmodel.ProviderConfig)
	}
	newProviders := csync.NewMapFrom(providersCopy)
	newProviders.Set(providerID, providerConfig)
	cfgCopy.Providers = newProviders
	next.SetConfig(&cfgCopy)

	s.port.PublishSnapshot(next)
	return nil
}

// SetProviderRuntimeConfig updates a provider's config and increments the
// generation, publishing a new snapshot. It is for in-memory-only provider
// updates that are NOT persisted to disk — e.g. re-resolving an API key
// template after a 401 error in the coordinator. A subsequent reload will
// rebuild Providers from disk (re-resolving the template), discarding this
// change by design.
//
// publishMu is held so no concurrent reload can swap the Providers
// *csync.Map between loadSnapshot() and .Set(). Each reload creates a brand
// new *csync.Map (confirmed: loadFromBytes → json.Unmarshal calls
// Map.UnmarshalJSON which allocates a fresh inner map; setDefaults creates a
// fresh NewMap if unmarshal left it nil), so without this lock the .Set()
// could land in an already-orphaned map that no reader sees.
//
// Unlike the old implementation that mutated in-place without incrementing
// generation, this now publishes a new snapshot with an incremented generation,
// ensuring the cache key contract is honored (task #341, P1-3).
func (s *Store) SetProviderRuntimeConfig(providerID string, pc cfgmodel.ProviderConfig) {
	s.port.LockPublish()
	defer s.port.UnlockPublish()
	cur := s.port.LoadSnapshot()
	next := cur.Clone()

	// clone() is a SHALLOW copy of the snapshot struct — next.config is
	// still the SAME *Config pointer cur.config is, so mutating its
	// Providers map in place (the old behavior here) would also mutate
	// what any older, already-loaded snapshot sees, defeating the whole
	// point of a "new snapshot, new generation". Build a genuinely
	// independent *Config with its own Providers map instead: copy the
	// struct by value, then replace Providers with a fresh csync.Map
	// seeded from the old one's contents plus this update, so the old
	// snapshot's Providers map is never touched.
	var cfgCopy cfgmodel.Config
	if cur.Config() != nil {
		cfgCopy = *cur.Config()
	}
	var providersCopy map[string]cfgmodel.ProviderConfig
	if cur.Config() != nil && cur.Config().Providers != nil {
		providersCopy = cur.Config().Providers.Copy()
	} else {
		providersCopy = make(map[string]cfgmodel.ProviderConfig)
	}
	newProviders := csync.NewMapFrom(providersCopy)
	newProviders.Set(providerID, pc)
	cfgCopy.Providers = newProviders
	next.SetConfig(&cfgCopy)

	s.port.PublishSnapshot(next)
}

// SetProviderRuntimeAPIKeyIfTemplate updates a resolved key only if neither
// its source template nor the currently published resolved value changed.
func (s *Store) SetProviderRuntimeAPIKeyIfTemplate(providerID, template, expectedAPIKey, apiKey string) bool {
	s.port.LockPublish()
	defer s.port.UnlockPublish()
	cur := s.port.LoadSnapshot()
	if cur.Config() == nil || cur.Config().Providers == nil {
		return false
	}
	pc, ok := cur.Config().Providers.Get(providerID)
	if !ok || pc.APIKeyTemplate != template || pc.APIKey != expectedAPIKey {
		return false
	}
	pc.APIKey = apiKey
	next := cur.Clone()
	cfgCopy := *cur.Config()
	providersCopy := cur.Config().Providers.Copy()
	providersCopy[providerID] = pc
	cfgCopy.Providers = csync.NewMapFrom(providersCopy)
	next.SetConfig(&cfgCopy)
	s.port.PublishSnapshot(next)
	return true
}

// RefreshOAuthToken refreshes the OAuth token for the given provider on
// the default network route. The provider entry is read from one atomic
// snapshot read so the token and the (nil, default-route) client are
// consistent by construction. See RefreshOAuthTokenWithClient.
func (s *Store) RefreshOAuthToken(ctx context.Context, scope cfgmodel.Scope, providerID string) error {
	providerConfig, ok := s.port.LoadSnapshot().Config().Providers.Get(providerID)
	if !ok {
		return fmt.Errorf("provider %s not found", providerID)
	}
	return s.RefreshOAuthTokenWithClient(ctx, scope, providerConfig, nil)
}

// RefreshOAuthTokenWithClient refreshes the OAuth token for the given
// provider. providerConfig MUST be the entry resolved from the SAME
// config snapshot generation client was built from (F6 round-12
// residual): the refresh token sent to the exchange and the network
// route carrying it must come from one generation. This function
// deliberately does NOT re-resolve the provider with a second, fresh
// loadSnapshot of its own — that independently-timed read used to pair
// the caller's generation-A client with a generation-B token when a
// reload landed between the caller's snapshot and this call, sending
// the exchange over a route the token's generation never required
// (silently bypassing a just-configured proxy, or failing against an
// endpoint only the new route can reach). Handing in an entry from a
// superseded generation is fine: the publish-time CAS below
// (setOAuthTokenIfCurrent / applyOAuthToken) still refuses the result
// if the credentials moved on meanwhile, and the disk preflight still
// adopts a token another session refreshed.
//
// client carries the network policy the refresh request must ride
// (R5-2): the coordinator passes the provider's resolved proxy/DNS
// HTTP client so auth lifecycle traffic follows the same route as
// inference; nil keeps the helpers' default-route client.
// Before making an external refresh request, it checks the config file on
// disk to see if another Rush session has already refreshed the token. If
// a newer, unexpired token is found, it is used instead of refreshing. If
// the exchange fails (e.g. because another session already rotated the
// refresh token), the disk is re-checked to recover the other session's
// token.
//
// A provider whose descriptor is rotating (openai-codex; store_oauth_provider.go)
// is routed to refreshCodexOAuthToken (store_oauth_refresh.go): one
// refresh at a time per provider, in-process and across processes; the rotated
// token is published to memory before disk; after a rejected exchange the disk
// is polled for a bounded time. A different valid current token skips the exchange.
// The other providers (copilot, hyper) keep this legacy path, serialized the same
// way (in-process and across processes) by refreshLegacyOAuthToken.
func (s *Store) RefreshOAuthTokenWithClient(ctx context.Context, scope cfgmodel.Scope, providerConfig cfgmodel.ProviderConfig, client *http.Client) error {
	if providerConfig.ID == "" {
		return fmt.Errorf("provider config for OAuth refresh has no ID")
	}
	providerID := providerConfig.ID

	if providerConfig.OAuthToken == nil {
		return fmt.Errorf("provider %s does not have an OAuth token", providerID)
	}
	descriptor, ok := s.oauthProvider(providerID)
	if !ok {
		return fmt.Errorf("OAuth refresh not supported for provider %s", providerID)
	}
	if descriptor.rotating {
		return s.refreshCodexOAuthToken(ctx, scope, providerConfig, client)
	}
	return s.refreshLegacyOAuthToken(ctx, scope, providerConfig, client)
}

func (s *Store) refreshLegacyOAuthLeader(ctx context.Context, scope cfgmodel.Scope, providerConfig cfgmodel.ProviderConfig, client *http.Client) error {
	providerID := providerConfig.ID
	expectedToken := providerConfig.OAuthToken

	// Check if another session refreshed the token recently by reading
	// the current token from the config file on disk.
	newToken, err := s.loadTokenFromDisk(scope, providerID)
	if err != nil {
		slog.Warn("Failed to read token from config file, proceeding with refresh", "provider", providerID, "error", err)
	} else if legacyDiskTokenAdoptable(providerID, expectedToken, newToken) {
		slog.Info("Using token refreshed by another session", "provider", providerID)
		return s.applyToken(providerConfig, newToken, providerID)
	}

	descriptor, _ := s.oauthProvider(providerID)
	refreshedToken, refreshErr := descriptor.exchange(ctx, client, expectedToken.RefreshToken)
	if refreshErr != nil {
		// The exchange may have failed because another session already
		// rotated the refresh token. Re-read the config file and use the
		// other session's token if available.
		if diskToken, diskErr := s.loadTokenFromDisk(scope, providerID); diskErr == nil &&
			legacyDiskTokenAdoptable(providerID, expectedToken, diskToken) {
			slog.Info("Using token refreshed by another session after exchange failure", "provider", providerID)
			return s.applyToken(providerConfig, diskToken, providerID)
		}
		return fmt.Errorf("failed to refresh OAuth token for provider %s: %w", providerID, refreshErr)
	}
	if refreshedToken == nil {
		return fmt.Errorf("OAuth refresh for provider %s returned no token", providerID)
	}

	slog.Info("Successfully refreshed OAuth token", "provider", providerID)
	committed, err := s.setOAuthTokenIfCurrent(scope, providerID, expectedToken, refreshedToken)
	if !committed {
		if err != nil {
			return fmt.Errorf("failed to persist refreshed token: %w", err)
		}
		if providerID == "openai-codex" {
			if diskToken, diskErr := s.loadTokenFromDisk(scope, providerID); diskErr == nil &&
				diskToken != nil && !diskToken.IsExpired() && !reflect.DeepEqual(diskToken, expectedToken) {
				return s.applyOAuthToken(providerID, expectedToken, diskToken)
			}
		}
		return fmt.Errorf("provider %s credentials changed during OAuth refresh", providerID)
	}
	if err != nil {
		outcome, ok := cfgcommit.CommitOutcomeFromError(err)
		if !ok || !outcome.Committed {
			return fmt.Errorf("failed to persist refreshed token: %w", err)
		}
	}
	tokenToApply := refreshedToken
	if err != nil {
		// A later process may already have replaced the committed bytes.
		// Prefer the token currently on disk when it can be read; the
		// in-memory CAS below still protects a newer in-process credential.
		if diskToken, diskErr := s.loadTokenFromDisk(scope, providerID); diskErr == nil && diskToken != nil {
			tokenToApply = diskToken
		}
	}
	applyErr := s.applyOAuthToken(providerID, expectedToken, tokenToApply)
	if applyErr != nil {
		if err != nil {
			return errors.Join(fmt.Errorf("failed to persist refreshed token: %w", err), applyErr)
		}
		return applyErr
	}
	if err != nil {
		return fmt.Errorf("refreshed token committed but durability is uncertain: %w", err)
	}
	if err := s.port.AutoReload(context.Background()); err != nil {
		slog.Warn("Refreshed OAuth token committed but in-memory reconciliation was incomplete", "provider", providerID, "error", err)
	}

	return nil
}

func legacyDiskTokenAdoptable(provider string, expected, disk *oauth.Token) bool {
	return disk != nil && !disk.IsExpired() &&
		(disk.AccessToken != expected.AccessToken ||
			provider == "openai-codex" && !reflect.DeepEqual(disk, expected))
}

var errOAuthCredentialCAS = errors.New("OAuth credentials changed on disk")

// Settings-lock exempt: this CAS writer only touches providers.<id>.oauth/api_key.
func (s *Store) setOAuthTokenIfCurrent(scope cfgmodel.Scope, providerID string, expected, token *oauth.Token) (bool, error) {
	return s.setOAuthTokenIfCurrentWithLock(scope, providerID, expected, token, s.port.WithFileWriteLock)
}

func (s *Store) setOAuthTokenIfCurrentWithLock(scope cfgmodel.Scope, providerID string, expected, token *oauth.Token, withLock func(string, func(WriteTarget) error) error) (bool, error) {
	path, err := s.port.ScopePath(scope)
	if err != nil {
		return false, err
	}
	if err := docread.CheckBackupOnlySlot(docread.LegacySlotOf(path)); err != nil {
		return false, err
	}
	path = slots.WriteTargetSlot(path)
	isCodex := s.rotatingOAuthProvider(providerID)
	keys := []string{fmt.Sprintf("providers.%s.oauth", providerID)}
	if !isCodex {
		keys = append(keys, fmt.Sprintf("providers.%s.api_key", providerID))
	}
	slices.Sort(keys)
	var committedErr error
	err = withLock(path, func(target WriteTarget) error {
		raw, fingerprint, readErr := docread.ReadStableConfigFileOwned(target.SelectedPath, target.Owner, target.Enforce)
		if readErr != nil {
			return fmt.Errorf("failed to read config file: %w", readErr)
		}
		doc, decodeErr := docread.DecodeSettingsDocument(target.SelectedPath, raw, fingerprint)
		if decodeErr != nil {
			return decodeErr
		}
		var current oauth.Token
		if decodeErr := json.Unmarshal([]byte(gjson.Get(string(doc.JSONBytes), fmt.Sprintf("providers.%s.oauth", providerID)).Raw), &current); decodeErr != nil || expected == nil || !reflect.DeepEqual(&current, expected) || (!isCodex && gjson.Get(string(doc.JSONBytes), fmt.Sprintf("providers.%s.api_key", providerID)).String() != expected.AccessToken) {
			return errOAuthCredentialCAS
		}
		newValue := string(doc.JSONBytes)
		var setValueErr error
		for _, key := range keys {
			var value any = token
			if key == fmt.Sprintf("providers.%s.api_key", providerID) {
				value = token.AccessToken
			}
			newValue, setValueErr = sjson.Set(newValue, key, value)
			if setValueErr != nil {
				return fmt.Errorf("failed to set config field %s: %w", key, setValueErr)
			}
		}
		if isCodex {
			newValue, setValueErr = sjson.Delete(newValue, fmt.Sprintf("providers.%s.api_key", providerID))
			if setValueErr != nil {
				return fmt.Errorf("failed to delete stale provider API key: %w", setValueErr)
			}
		}
		if err := os.MkdirAll(filepath.Dir(target.Path), 0o755); err != nil {
			return fmt.Errorf("failed to create config directory %q: %w", path, err)
		}
		written, encErr := doc.EncodeUpdate([]byte(newValue))
		if encErr != nil {
			return encErr
		}
		_, commitErr := cfgcommit.CommitConfigFile(target.SelectedPath, target.Path, written, 0o600, doc.RawFingerprint, target.Owner, target.Enforce)
		if commitErr != nil {
			if outcome, ok := cfgcommit.CommitOutcomeFromError(commitErr); ok && outcome.Committed {
				s.port.NoteInitialLoadWrite(path, written)
				committedErr = commitErr
				return nil
			}
			return fmt.Errorf("failed to write config file: %w", commitErr)
		}
		s.port.NoteInitialLoadWrite(path, written)
		return nil
	})
	if errors.Is(err, errOAuthCredentialCAS) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if committedErr != nil {
		return true, committedErr
	}
	return true, nil
}

// applyToken updates the in-memory provider config with the given token
// and publishes a new snapshot with incremented generation (task #341, P1-3).
func (s *Store) applyToken(providerConfig cfgmodel.ProviderConfig, token *oauth.Token, providerID string) error {
	return s.applyOAuthToken(providerID, providerConfig.OAuthToken, token)
}

func (s *Store) applyOAuthToken(providerID string, expected *oauth.Token, token *oauth.Token) error {
	return s.applyOAuthTokenWithPending(providerID, expected, token, false)
}

func (s *Store) applyOAuthTokenWithPending(providerID string, expected, token *oauth.Token, pending bool) error {
	return s.applyOAuthTokenWithPendingPredecessor(providerID, expected, token, expected, pending)
}

// Memory CAS and pending predecessor selection share one publication lock.
func (s *Store) applyOAuthTokenWithPendingPredecessor(providerID string, expected, token, predecessor *oauth.Token, pending bool, records ...*docread.OAuthJournalRecord) error {
	s.port.LockPublish()
	defer s.port.UnlockPublish()
	cur := s.port.LoadSnapshot()
	if cur.Config() == nil || cur.Config().Providers == nil {
		return fmt.Errorf("provider %s disappeared during OAuth refresh", providerID)
	}
	providerConfig, exists := cur.Config().Providers.Get(providerID)
	apiKeyMatches := providerConfig.APIKey == token.AccessToken
	if s.rotatingOAuthProvider(providerID) {
		apiKeyMatches = true
	}
	if exists && providerConfig.OAuthToken != nil && reflect.DeepEqual(providerConfig.OAuthToken, token) && apiKeyMatches {
		if pending && predecessor != nil {
			entry, ok := s.pendingOAuth[providerID]
			if !ok || !reflect.DeepEqual(&entry.Token, token) {
				s.recordPendingOAuthLocked(providerID, predecessor, token, records...)
			}
		}
		return nil
	}
	expectedAPIKeyMatches := expected != nil && providerConfig.APIKey == expected.AccessToken
	if s.rotatingOAuthProvider(providerID) {
		expectedAPIKeyMatches = true
	}
	if !exists || providerConfig.OAuthToken == nil || expected == nil || !expectedAPIKeyMatches || !reflect.DeepEqual(providerConfig.OAuthToken, expected) {
		return fmt.Errorf("provider %s credentials changed during OAuth refresh", providerID)
	}
	providerConfig = s.oauthTokenProviderConfig(providerID, providerConfig, token)
	next := cur.Clone()
	cfgCopy := *cur.Config()
	providersCopy := cur.Config().Providers.Copy()
	providersCopy[providerID] = providerConfig
	cfgCopy.Providers = csync.NewMapFrom(providersCopy)
	next.SetConfig(&cfgCopy)
	if pending && predecessor != nil {
		if len(records) > 0 && records[0] != nil {
			copyRecord := oauthjournal.WithBurned(records[0], oauthjournal.RotationDigest(expected, token))
			records = []*docread.OAuthJournalRecord{&copyRecord}
		}
		s.recordPendingOAuthLocked(providerID, predecessor, token, records...)
	}
	s.port.PublishSnapshot(next)
	return nil
}

// loadTokenFromDisk reads the OAuth token for the given provider from the
// config file on disk. Returns nil if the token is not found or matches the
// current in-memory token.
func (s *Store) loadTokenFromDisk(scope cfgmodel.Scope, providerID string) (*oauth.Token, error) {
	path, err := s.port.ScopePath(scope)
	if err != nil {
		return nil, err
	}

	doc, err := docread.ReadSettingsDocument(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}

	oauthKey := fmt.Sprintf("providers.%s.oauth", providerID)
	oauthResult := gjson.Get(string(doc.JSONBytes), oauthKey)
	if !oauthResult.Exists() {
		return nil, nil
	}

	var token oauth.Token
	if err := json.Unmarshal([]byte(oauthResult.Raw), &token); err != nil {
		return nil, err
	}

	if token.AccessToken == "" {
		return nil, nil
	}

	return &token, nil
}

// ImportCopilot attempts to import a GitHub Copilot token from disk.
func (s *Store) ImportCopilot() (*oauth.Token, bool) {
	if s.port.HasConfigField(cfgmodel.ScopeGlobal, "providers.copilot.api_key") || s.port.HasConfigField(cfgmodel.ScopeGlobal, "providers.copilot.oauth") {
		return nil, false
	}

	diskToken, hasDiskToken := copilot.RefreshTokenFromDisk()
	if !hasDiskToken {
		return nil, false
	}

	slog.Info("Found existing GitHub Copilot token on disk. Authenticating...")
	refreshCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	token, err := copilot.RefreshToken(refreshCtx, diskToken)
	if err != nil {
		slog.Error("Unable to import GitHub Copilot token", "error", err)
		return nil, false
	}

	if err := s.SetProviderAPIKey(cfgmodel.ScopeGlobal, string(catwalk.InferenceProviderCopilot), token); err != nil {
		return token, false
	}

	if err := s.port.SetConfigFields(cfgmodel.ScopeGlobal, map[string]any{
		"providers.copilot.api_key": token.AccessToken,
		"providers.copilot.oauth":   token,
	}); err != nil {
		slog.Error("Unable to save GitHub Copilot token to disk", "error", err)
	}

	slog.Info("GitHub Copilot successfully imported")
	return token, true
}

// RemoveProviderAPIKey removes the API key for the given provider from disk
// and removes it from the in-memory enabled providers list, publishing a new
// snapshot with an incremented generation.
//
// Providers being a *csync.Map (its own internal RWMutex) only makes a
// direct Del call MEMORY-safe — it does nothing to preserve the logical
// immutability of an already-published snapshot. RemoveConfigField above
// reloads from disk and publishes its own new snapshot; calling
// loadSnapshot().config.Providers.Del(providerID) straight afterwards would
// mutate that freshly published snapshot's Providers map in place, with no
// generation bump and no cache invalidation, and would also retroactively
// change what any snapshot captured earlier (e.g. via Snapshot()) sees for
// providerID — exactly the torn-read hazard Snapshot() exists to prevent.
// This mirrors the bug fixed in SetProviderRuntimeConfig (task #341, P1-3):
// build an independent *Config with its own fresh Providers map (via
// csync.NewMapFrom + Copy, NOT storeSnapshot.clone() alone — clone() is a
// SHALLOW copy whose .config still points at the SAME *Config the current
// snapshot uses) and publish it under publishMu so the old snapshot's
// Providers map is never touched.
func (s *Store) RemoveProviderAPIKey(scope cfgmodel.Scope, providerID string) error {
	return s.RemoveProviderAPIKeyWithAuthority(scope, providerID, cfgmodel.SettingsAuthorityGuarded)
}

// RemoveProviderAPIKeyWithAuthority is RemoveProviderAPIKey with an
// explicit per-call write authority; see SetConfigFieldsWithAuthority for
// the trusted-UI exception contract. Only the password/settings-lock veto
// is lifted for this single removal.
func (s *Store) RemoveProviderAPIKeyWithAuthority(scope cfgmodel.Scope, providerID string, authority cfgmodel.SettingsWriteAuthority) error {
	s.credentialWriteMu.Lock()
	defer s.credentialWriteMu.Unlock()

	if err := s.port.RemoveConfigFieldWithAuthority(scope, fmt.Sprintf("providers.%s.api_key", providerID), authority); err != nil {
		return fmt.Errorf("failed to remove provider API key: %w", err)
	}

	s.port.LockPublish()
	defer s.port.UnlockPublish()
	cur := s.port.LoadSnapshot()
	next := cur.Clone()

	var cfgCopy cfgmodel.Config
	if cur.Config() != nil {
		cfgCopy = *cur.Config()
	}
	var providersCopy map[string]cfgmodel.ProviderConfig
	if cur.Config() != nil && cur.Config().Providers != nil {
		providersCopy = cur.Config().Providers.Copy()
	} else {
		providersCopy = make(map[string]cfgmodel.ProviderConfig)
	}
	newProviders := csync.NewMapFrom(providersCopy)
	newProviders.Del(providerID)
	cfgCopy.Providers = newProviders
	next.SetConfig(&cfgCopy)

	s.port.PublishSnapshot(next)
	return nil
}
