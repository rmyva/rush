// OAuth credential flows against a rush.ktav config slot: the store API
// must round-trip Ktav documents losslessly, refuse stale credential
// writes, and keep journals and refresh sidecars anchored on their
// documented spellings. Serial discipline mirrors the refresh-race
// tests: global seams are saved and restored via t.Cleanup, and journal
// workers are joined before the TempDir goes away (open handles break
// Windows cleanup).
package config

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/config/domains/oauth"
	"github.com/PHPCraftdream/rush/internal/config/domains/oauth/codex"
	"github.com/PHPCraftdream/rush/internal/config/store/oauthcred"
	"github.com/PHPCraftdream/rush/internal/kit/fs/filelock"
	"github.com/PHPCraftdream/rush/internal/kit/sync/csync"
	"github.com/PHPCraftdream/rush/internal/kit/text/ktavcodec"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// ktavIsolateHomePoints keeps home-dependent lookups inside the test's
// temporary directory.
func ktavIsolateHomePoints(t *testing.T) {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
}

// writeKtavFixture converts doc to Ktav with the production converter and
// writes it to path, returning the raw bytes on disk.
func writeKtavFixture(t *testing.T, path string, doc map[string]any) []byte {
	t.Helper()
	jsonBytes, err := json.Marshal(doc)
	require.NoError(t, err)
	ktavBytes, err := ktavcodec.ConvertJSONToKtav(jsonBytes)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, ktavBytes, 0o600))
	return ktavBytes
}

// decodeKtavFixtureRaw reads the raw on-disk bytes of a rush.ktav file.
func decodeKtavFixtureRaw(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	return raw
}

// decodeKtavFixtureJSON reads a rush.ktav file and returns the JSON-shaped
// bytes the production decode layer would produce.
func decodeKtavFixtureJSON(t *testing.T, path string) []byte {
	t.Helper()
	tree, err := ktavcodec.DecodeKtav(decodeKtavFixtureRaw(t, path))
	require.NoError(t, err)
	jsonBytes, err := ktavcodec.ToJSON(tree)
	require.NoError(t, err)
	return jsonBytes
}

// The credential set/delete API must persist into the active rush.ktav via
// the settings-document layer while every unknown field survives verbatim,
// and must never materialize a legacy rush.json sibling.
func TestOAuthKtavCredentialSetAndDeleteOnKtavConfig(t *testing.T) {
	ktavIsolateGlobals(t)
	ktavIsolateHomePoints(t)
	dir, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	configPath := filepath.Join(dir, "rush.ktav")
	writeKtavFixture(t, configPath, map[string]any{
		"providers": map[string]any{
			"custom-x": map[string]any{"id": "custom-x"},
			"custom-t": map[string]any{"id": "custom-t"},
		},
		"mcpServers": map[string]any{"srv": map[string]any{"url": "u"}},
		"custom_top": []string{"a"},
	})
	raw, err := os.ReadFile(configPath)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(configPath, append([]byte("## OAuth settings note\n\n"), raw...), 0o600))

	providers := csync.NewMap[string, ProviderConfig]()
	providers.Set("custom-x", ProviderConfig{ID: "custom-x"})
	providers.Set("custom-t", ProviderConfig{ID: "custom-t"})
	store := newTestConfigStore(testStoreOpts{
		config:         &Config{Providers: providers},
		globalDataPath: configPath,
	})
	trackOAuthJournalTestStore(t, store)

	require.NoError(t, store.SetProviderAPIKey(ScopeGlobal, "custom-x", "key-1"))
	require.Contains(t, string(decodeKtavFixtureRaw(t, configPath)), "## OAuth settings note\n\n")
	jsonBytes := decodeKtavFixtureJSON(t, configPath)
	require.Equal(t, "key-1", gjson.Get(string(jsonBytes), "providers.custom-x.api_key").String())
	want := `{"custom_top":["a"],"mcpServers":{"srv":{"url":"u"}},` +
		`"providers":{"custom-t":{"id":"custom-t"},` +
		`"custom-x":{"api_key":"key-1","id":"custom-x"}}}`
	wantTree, err := ktavcodec.ParseJSONLossless([]byte(want))
	require.NoError(t, err)
	gotTree, err := ktavcodec.DecodeKtav(decodeKtavFixtureRaw(t, configPath))
	require.NoError(t, err)
	require.NoError(t, ktavcodec.Equivalent(wantTree, gotTree), "known fields plus unknown extras must survive the write")

	token := &oauth.Token{
		AccessToken:  "tok-access",
		RefreshToken: "tok-refresh",
		ExpiresIn:    3600,
		ExpiresAt:    time.Now().Add(time.Hour).Unix(),
		AccountID:    "tok-account",
	}
	require.NoError(t, store.SetProviderAPIKey(ScopeGlobal, "custom-t", token))
	jsonBytes = decodeKtavFixtureJSON(t, configPath)
	require.Equal(t, "tok-access", gjson.Get(string(jsonBytes), "providers.custom-t.api_key").String())
	require.Equal(t, "tok-access", gjson.Get(string(jsonBytes), "providers.custom-t.oauth.access_token").String())
	require.Equal(t, "tok-refresh", gjson.Get(string(jsonBytes), "providers.custom-t.oauth.refresh_token").String())
	require.Equal(t, "u", gjson.Get(string(jsonBytes), "mcpServers.srv.url").String())
	require.Equal(t, "a", gjson.Get(string(jsonBytes), "custom_top.0").String())

	require.NoError(t, store.RemoveProviderAPIKey(ScopeGlobal, "custom-x"))
	jsonBytes = decodeKtavFixtureJSON(t, configPath)
	require.False(t, gjson.Get(string(jsonBytes), "providers.custom-x.api_key").Exists())
	require.True(t, gjson.Get(string(jsonBytes), "providers.custom-x.id").Exists())
	require.Equal(t, "u", gjson.Get(string(jsonBytes), "mcpServers.srv.url").String())
	_, statErr := os.Stat(filepath.Join(dir, "rush.json"))
	require.True(t, os.IsNotExist(statErr), "a rush.ktav slot must never grow a legacy rush.json sibling")
}

// A CAS write whose expected token no longer matches the Ktav document must
// be refused cleanly (committed=false, err=nil) and leave the raw bytes
// byte-for-byte unchanged, while the same call with the CURRENT token
// succeeds — proving the changed-token guard is the only refusal reason.
func TestOAuthKtavStaleCredentialCASRefusalOnKtavConfig(t *testing.T) {
	ktavIsolateGlobals(t)
	ktavIsolateHomePoints(t)
	dir, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	configPath := filepath.Join(dir, "rush.ktav")
	tokenA := &oauth.Token{
		AccessToken:  "stale-old-access",
		RefreshToken: "stale-old-refresh",
		ExpiresIn:    3600,
		ExpiresAt:    time.Now().Add(time.Hour).Unix(),
		AccountID:    "stale-account",
	}
	writeKtavFixture(t, configPath, map[string]any{
		"providers": map[string]any{
			"p1": map[string]any{"oauth": tokenA, "api_key": tokenA.AccessToken},
		},
	})
	tokenB := *tokenA
	tokenB.AccessToken = "stale-other-access"
	tokenB.RefreshToken = "stale-other-refresh"
	writeKtavFixture(t, configPath, map[string]any{
		"providers": map[string]any{
			"p1": map[string]any{"oauth": &tokenB, "api_key": tokenB.AccessToken},
		},
	})
	withNote, err := os.ReadFile(configPath)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(configPath, append([]byte("## OAuth CAS note\n\n"), withNote...), 0o600))
	rawExpected, err := os.ReadFile(configPath)
	require.NoError(t, err)

	providers := csync.NewMap[string, ProviderConfig]()
	providers.Set("p1", ProviderConfig{ID: "p1", OAuthToken: tokenA})
	store := newTestConfigStore(testStoreOpts{
		config:         &Config{Providers: providers},
		globalDataPath: configPath,
	})
	trackOAuthJournalTestStore(t, store)
	tokenC := &oauth.Token{
		AccessToken:  "stale-new-access",
		RefreshToken: "stale-new-refresh",
		ExpiresIn:    3600,
		ExpiresAt:    time.Now().Add(2 * time.Hour).Unix(),
		AccountID:    "stale-account",
	}
	committed, err := store.SetOAuthTokenIfCurrent(ScopeGlobal, "p1", tokenA, tokenC)
	require.False(t, committed)
	require.NoError(t, err, "a lost CAS race is a clean refusal, not an error")
	raw, err := os.ReadFile(configPath)
	require.NoError(t, err)
	require.Equal(t, rawExpected, raw, "a refused CAS write must not touch the raw bytes")

	// Positive control: with the CURRENT token every guard passes, so the
	// refusal above can only have come from expected-vs-disk comparison.
	committed2, err2 := store.SetOAuthTokenIfCurrent(ScopeGlobal, "p1", &tokenB, tokenC)
	require.NoError(t, err2)
	require.True(t, committed2)
	jsonBytes := decodeKtavFixtureJSON(t, configPath)
	require.Equal(t, tokenC.RefreshToken, gjson.Get(string(jsonBytes), "providers.p1.oauth.refresh_token").String())
	require.Equal(t, tokenC.AccessToken, gjson.Get(string(jsonBytes), "providers.p1.api_key").String())
	written, err := os.ReadFile(configPath)
	require.NoError(t, err)
	require.Contains(t, string(written), "## OAuth CAS note\n\n", "the credential rewrite keeps the hand-written comment")
}

// Two stores rotating one single-use refresh token through ONE rush.ktav
// file: exactly one exchange wins, both stores converge on the new token,
// the file stays valid Ktav, and the refresh sidecar anchors on the legacy
// rush.json spelling. Ported from runOAuthRefreshSingleUseRace.
func TestOAuthKtavTwoStoreRefreshRotationOnSingleKtavFile(t *testing.T) {
	ktavIsolateGlobals(t)
	ktavIsolateHomePoints(t)
	dir, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	configPath := filepath.Join(dir, "rush.ktav")
	oldToken := &oauth.Token{
		AccessToken:  "single-use-old-access",
		RefreshToken: "single-use-old-refresh",
		ExpiresIn:    3600,
		ExpiresAt:    time.Now().Add(-time.Hour).Unix(),
		AccountID:    "test-account",
	}
	writeKtavFixture(t, configPath, map[string]any{
		"providers": map[string]any{
			"openai-codex": map[string]any{"oauth": oldToken},
		},
	})

	makeStore := func() *ConfigStore {
		providers := csync.NewMap[string, ProviderConfig]()
		providers.Set("openai-codex", ProviderConfig{ID: "openai-codex", OAuthToken: oldToken})
		return newTestConfigStore(testStoreOpts{
			config:         &Config{Providers: providers},
			globalDataPath: configPath,
		})
	}
	stores := []*ConfigStore{makeStore(), makeStore()}

	firstArrived := make(chan struct{})
	reuseObserved := make(chan struct{})
	releaseSuccess := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseSuccess) }) }
	var reuseOnce sync.Once
	var exchanges atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if parseErr := r.ParseForm(); parseErr != nil || r.Form.Get("grant_type") != "refresh_token" || r.Form.Get("refresh_token") != oldToken.RefreshToken {
			t.Errorf("unexpected OAuth refresh form")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"invalid_request"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if exchanges.Add(1) != 1 {
			reuseOnce.Do(func() { close(reuseObserved) })
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"invalid_grant"}`))
			return
		}
		close(firstArrived)
		select {
		case <-releaseSuccess:
		case <-r.Context().Done():
			return
		}
		_, _ = w.Write([]byte(`{"access_token":"single-use-new-access","refresh_token":"single-use-new-refresh","expires_in":3600}`))
	}))
	// LIFO cleanup releases a blocked handler before closing its server.
	t.Cleanup(server.Close)
	t.Cleanup(release)
	endpoint, err := url.Parse(server.URL)
	require.NoError(t, err)
	client := &http.Client{Transport: oauthRefreshLoopbackTransport{
		endpoint: endpoint,
		base:     server.Client().Transport,
	}}

	// Real exchange decoding; global seams require serial tests.
	originalRefresh := *codexRefreshTokenFn
	*codexRefreshTokenFn = codex.Refresh
	t.Cleanup(func() { *codexRefreshTokenFn = originalRefresh })
	serialized := make(chan struct{}, 2)
	restoreWaiter := oauthcred.SetCodexRefreshWaiterHookForTest(func() {
		select {
		case serialized <- struct{}{}:
		default:
		}
	})
	t.Cleanup(restoreWaiter)
	var lockAttempts atomic.Int32
	hookCodexRefreshLock(t, func(ctx context.Context, path string) (*filelock.FileLock, error) {
		if strings.Contains(path, ".oauth-refresh-") && lockAttempts.Add(1) > 1 {
			select {
			case serialized <- struct{}{}:
			default:
			}
		}
		return filelock.AcquireFileLockContext(ctx, path)
	})
	for _, store := range stores {
		trackOAuthJournalTestStore(t, store)
	}
	idle := hookOAuthJournalIdle(t, stores[0])
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	results := make(chan error, 2)
	var workers sync.WaitGroup
	t.Cleanup(workers.Wait)
	// Cancel and unblock workers before waiting or restoring the global seam.
	t.Cleanup(func() {
		cancel()
		release()
	})
	entered := make(chan struct{}, 1)
	launch := func(store *ConfigStore, signal chan<- struct{}) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			if signal != nil {
				signal <- struct{}{}
			}
			results <- store.RefreshOAuthTokenWithClient(ctx, ScopeGlobal, ProviderConfig{
				ID:         "openai-codex",
				OAuthToken: oldToken,
			}, client)
		}()
	}
	launch(stores[0], nil)
	select {
	case <-firstArrived:
	case <-ctx.Done():
		t.Fatal("first refresh never reached the loopback endpoint")
	}
	launch(stores[1], entered)
	<-entered
	select {
	case <-reuseObserved:
	case <-serialized:
	case <-ctx.Done():
		t.Fatal("refresh race exceeded its safety budget")
	}
	release()
	for i := 0; i < 2; i++ {
		select {
		case err := <-results:
			assertOAuthRefreshRaceNoError(t, err)
		case <-ctx.Done():
			t.Fatal("refresh callers did not finish")
		}
	}
	workers.Wait()
	waitOAuthJournalIdle(t, idle)
	require.Equal(t, int32(1), exchanges.Load(), "a single-use token must be exchanged exactly once")
	for _, store := range stores {
		current, ok := (*store.LoadSnapshot().SnapConfig()).Providers.Get("openai-codex")
		require.True(t, ok)
		require.NotNil(t, current.OAuthToken)
		require.Equal(t, "single-use-new-access", current.OAuthToken.AccessToken)
		require.Equal(t, "single-use-new-refresh", current.OAuthToken.RefreshToken)
		require.Equal(t, oldToken.AccountID, current.OAuthToken.AccountID)
		require.False(t, current.OAuthToken.IsExpired())
		require.Empty(t, current.APIKey)
	}
	diskToken, err := stores[0].OAuthCredStore().LoadTokenFromDiskForTest(ScopeGlobal, "openai-codex")
	require.NoError(t, err)
	require.NotNil(t, diskToken)
	require.Equal(t, "single-use-new-access", diskToken.AccessToken)
	require.Equal(t, "single-use-new-refresh", diskToken.RefreshToken)

	jsonBytes := decodeKtavFixtureJSON(t, configPath)
	require.Equal(t, "single-use-new-refresh",
		gjson.Get(string(jsonBytes), "providers.openai-codex.oauth.refresh_token").String())
	_, statErr := os.Stat(filepath.Join(dir, "rush.json"))
	require.True(t, os.IsNotExist(statErr), "the Ktav slot must not grow a legacy sibling during rotation")
	expectedLock := oauthRefreshLockPath(configPath, "openai-codex")
	_, statErr = os.Stat(expectedLock)
	require.NoError(t, statErr, "the refresh sidecar must anchor on the legacy rush.json spelling")
	staleLocks, globErr := filepath.Glob(filepath.Join(dir, "rush.ktav.oauth-refresh-*.lock"))
	require.NoError(t, globErr)
	require.Empty(t, staleLocks, "no refresh sidecar may use the Ktav spelling")
}

// A rush.ktav config must still discover journals anchored on the LEGACY
// rush.json spelling (written before migration); an existing Ktav journal
// wins selection, and gated writes follow newConfigFileIsKtav through the
// PRODUCTION selector. Serial: the package gate var is saved and restored
// via t.Cleanup.
func TestOAuthKtavJournalDiscoveryFromKtavConfigPath(t *testing.T) {
	ktavIsolateGlobals(t)
	ktavIsolateHomePoints(t)
	provider := "openai-codex"
	record := &oauthJournalRecord{Token: &oauth.Token{
		AccessToken:  "discovery-access",
		RefreshToken: "discovery-refresh",
		ExpiresIn:    3600,
		ExpiresAt:    time.Now().Add(time.Hour).Unix(),
	}}

	// Only the legacy journal exists: its on-disk name is the rush.json
	// spelling, the selector returns it, and it decodes equal.
	dir, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	configPath := filepath.Join(dir, "rush.ktav")
	legacyPath := oauthJournalLegacyPath(configPath, provider)
	require.NoError(t, writeOAuthJournalOnce(legacyPath, record))
	require.Contains(t, filepath.Base(legacyPath), "rush.json.oauth-pending-")
	require.True(t, strings.HasSuffix(legacyPath, ".json"))
	selected := selectOAuthJournalPath(configPath, provider, false)
	require.Equal(t, normalizeReloadPath(legacyPath), normalizeReloadPath(selected))
	legacyRead, err := readOAuthJournal(selected)
	require.NoError(t, err)
	require.Equal(t, record, legacyRead)

	// Both journals exist: selection returns the Ktav path and both decode
	// equal.
	ktavPath := oauthJournalKtavPath(configPath, provider)
	require.NoError(t, writeOAuthJournalOnce(ktavPath, record))
	selected = selectOAuthJournalPath(configPath, provider, false)
	require.Equal(t, normalizeReloadPath(ktavPath), normalizeReloadPath(selected))
	ktavRead, err := readOAuthJournal(selected)
	require.NoError(t, err)
	require.Equal(t, record, ktavRead)

	// Gate-off write through the production selector: the record lands on
	// the legacy plain-JSON name and no Ktav journal appears.
	restoreGate := SetKtavAutoMigrateForTest(false)
	t.Cleanup(restoreGate)
	dirOff, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	configOff := filepath.Join(dirOff, "rush.ktav")
	selectedOff := selectOAuthJournalPath(configOff, provider, true)
	require.Contains(t, filepath.Base(selectedOff), "rush.json.oauth-pending-")
	require.True(t, strings.HasSuffix(selectedOff, ".json"))
	require.NoError(t, writeOAuthJournalOnce(selectedOff, record))
	legacyRaw, err := os.ReadFile(selectedOff)
	require.NoError(t, err)
	var unused map[string]any
	require.NoError(t, json.Unmarshal(legacyRaw, &unused), "the gated-off journal must stay plain JSON")
	_, statErr := os.Stat(oauthJournalKtavPath(configOff, provider))
	require.True(t, os.IsNotExist(statErr), "a gated-off write must not create a Ktav journal")

	// Gate-on write through the production selector: the bytes are Ktav.
	SetKtavAutoMigrateForTest(true)
	dirOn, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	configOn := filepath.Join(dirOn, "rush.ktav")
	selectedOn := selectOAuthJournalPath(configOn, provider, true)
	require.Equal(t, normalizeReloadPath(oauthJournalKtavPath(configOn, provider)), normalizeReloadPath(selectedOn))
	require.NoError(t, writeOAuthJournalOnce(selectedOn, record))
	ktavRaw, err := os.ReadFile(selectedOn)
	require.NoError(t, err)
	require.Error(t, json.Unmarshal(ktavRaw, &unused), "Ktav journal bytes must not be plain JSON")
	jsonBytes, err := decodeConfigDocument(selectedOn, ktavRaw)
	require.NoError(t, err)
	var decoded oauthJournalRecord
	require.NoError(t, json.Unmarshal(jsonBytes, &decoded))
	require.Equal(t, record, &decoded)
}

// A store holding the LEGACY rush.json path must resolve its CAS writes to
// the ACTIVE rush.ktav slot and leave the legacy file untouched.
func TestOAuthKtavCASResolvesActiveSlotFromLegacyPath(t *testing.T) {
	ktavIsolateGlobals(t)
	ktavIsolateHomePoints(t)
	dir, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	legacyPath := filepath.Join(dir, "rush.json")
	ktavPath := filepath.Join(dir, "rush.ktav")
	tokenA := &oauth.Token{
		AccessToken:  "slot-ktav-access",
		RefreshToken: "slot-ktav-refresh",
		ExpiresIn:    3600,
		ExpiresAt:    time.Now().Add(time.Hour).Unix(),
		AccountID:    "slot-account",
	}
	tokenB := *tokenA
	tokenB.AccessToken = "slot-legacy-access"
	tokenB.RefreshToken = "slot-legacy-refresh"
	writeKtavFixture(t, ktavPath, map[string]any{
		"providers": map[string]any{
			"p1": map[string]any{"oauth": tokenA, "api_key": tokenA.AccessToken},
		},
	})
	writeKtavFixture(t, legacyPath, map[string]any{
		"providers": map[string]any{
			"p1": map[string]any{"oauth": &tokenB, "api_key": tokenB.AccessToken},
		},
	})
	legacyRawBefore, err := os.ReadFile(legacyPath)
	require.NoError(t, err)

	providers := csync.NewMap[string, ProviderConfig]()
	providers.Set("p1", ProviderConfig{ID: "p1", OAuthToken: tokenA})
	store := newTestConfigStore(testStoreOpts{
		config:         &Config{Providers: providers},
		globalDataPath: legacyPath,
	})
	trackOAuthJournalTestStore(t, store)
	tokenC := &oauth.Token{
		AccessToken:  "slot-new-access",
		RefreshToken: "slot-new-refresh",
		ExpiresIn:    3600,
		ExpiresAt:    time.Now().Add(2 * time.Hour).Unix(),
		AccountID:    "slot-account",
	}
	committed, err := store.SetOAuthTokenIfCurrent(ScopeGlobal, "p1", tokenA, tokenC)
	require.NoError(t, err)
	require.True(t, committed)
	jsonBytes := decodeKtavFixtureJSON(t, ktavPath)
	require.Equal(t, tokenC.RefreshToken, gjson.Get(string(jsonBytes), "providers.p1.oauth.refresh_token").String())
	require.Equal(t, tokenC.AccessToken, gjson.Get(string(jsonBytes), "providers.p1.api_key").String())
	legacyRawAfter, err := os.ReadFile(legacyPath)
	require.NoError(t, err)
	require.Equal(t, legacyRawBefore, legacyRawAfter, "the legacy slot must stay untouched")
}

// A backup-only slot must fail the CAS write closed with errKtavBackupOnly,
// create no config file, and leave no sidecar lock behind.
func TestOAuthKtavCASBackupOnlySlotFailsClosed(t *testing.T) {
	ktavIsolateGlobals(t)
	ktavIsolateHomePoints(t)
	dir, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	legacyPath := filepath.Join(dir, "rush.json")
	require.NoError(t, os.WriteFile(filepath.Join(dir, "rush.json.bak"), []byte("stale backup bytes"), 0o600))

	providers := csync.NewMap[string, ProviderConfig]()
	tokenA := &oauth.Token{AccessToken: "backup-only-access", ExpiresAt: time.Now().Add(time.Hour).Unix()}
	providers.Set("p1", ProviderConfig{ID: "p1", OAuthToken: tokenA})
	store := newTestConfigStore(testStoreOpts{
		config:         &Config{Providers: providers},
		globalDataPath: legacyPath,
	})
	trackOAuthJournalTestStore(t, store)
	tokenC := &oauth.Token{AccessToken: "backup-only-new-access", ExpiresAt: time.Now().Add(2 * time.Hour).Unix()}

	committed, err := store.SetOAuthTokenIfCurrent(ScopeGlobal, "p1", tokenA, tokenC)
	require.ErrorIs(t, err, errKtavBackupOnly)
	require.False(t, committed)
	_, statErr := os.Stat(legacyPath)
	require.True(t, os.IsNotExist(statErr), "a backup-only slot must not grow a legacy config")
	_, statErr = os.Stat(filepath.Join(dir, "rush.ktav"))
	require.True(t, os.IsNotExist(statErr), "a backup-only slot must not grow a Ktav config")
	locks, globErr := filepath.Glob(filepath.Join(dir, "*.lock"))
	require.NoError(t, globErr)
	require.Empty(t, locks, "a failed-closed CAS write must leave no lock file")
}

// A corrupt rush.ktav must fail the CAS write with a real error (never the
// clean CAS refusal), leave the bytes untouched, and fail token reads
// instead of reporting a silently empty document.
func TestOAuthKtavCorruptConfigAbortsCASAndDiskReads(t *testing.T) {
	ktavIsolateGlobals(t)
	ktavIsolateHomePoints(t)
	dir, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	configPath := filepath.Join(dir, "rush.ktav")
	corrupt := []byte("k: a\nk: b\n")
	require.NoError(t, os.WriteFile(configPath, corrupt, 0o600))

	providers := csync.NewMap[string, ProviderConfig]()
	tokenA := &oauth.Token{AccessToken: "corrupt-old-access", ExpiresAt: time.Now().Add(time.Hour).Unix()}
	providers.Set("p1", ProviderConfig{ID: "p1", OAuthToken: tokenA})
	store := newTestConfigStore(testStoreOpts{
		config:         &Config{Providers: providers},
		globalDataPath: configPath,
	})
	trackOAuthJournalTestStore(t, store)
	tokenC := &oauth.Token{AccessToken: "corrupt-new-access", ExpiresAt: time.Now().Add(2 * time.Hour).Unix()}

	committed, err := store.SetOAuthTokenIfCurrent(ScopeGlobal, "p1", tokenA, tokenC)
	require.Error(t, err, "an undecodable document must abort the write")
	require.False(t, committed)
	require.False(t, errors.Is(err, store.OAuthCredStore().ErrCredentialCAS()), "a decode failure is not a CAS refusal")
	rawAfter, err := os.ReadFile(configPath)
	require.NoError(t, err)
	require.Equal(t, corrupt, rawAfter)

	_, err = store.OAuthCredStore().LoadTokenFromDiskForTest(ScopeGlobal, "p1")
	require.Error(t, err, "a corrupt document must never read as an empty config")
	_, err = readOAuthJournalDiskToken(configPath, "p1")
	require.ErrorIs(t, err, errOAuthJournalDisk)
}

// Journal spellings follow the config slot: an existing Ktav journal wins
// over the legacy JSON one, both decode through the production reader, and
// an invalid preferred journal is refused and quarantined byte-for-byte.
func TestOAuthKtavJournalSpellingPrecedenceAndQuarantine(t *testing.T) {
	ktavIsolateGlobals(t)
	ktavIsolateHomePoints(t)
	dir, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	configPath := filepath.Join(dir, "rush.json")
	provider := "openai-codex"
	record := &oauthJournalRecord{Token: &oauth.Token{
		AccessToken:  "journal-access",
		RefreshToken: "journal-refresh",
		ExpiresIn:    3600,
		ExpiresAt:    time.Now().Add(time.Hour).Unix(),
	}}

	// Legacy journal only: it stays the target and reads back.
	legacyPath := oauthJournalPath(configPath, provider)
	require.NoError(t, writeOAuthJournalOnce(legacyPath, record))
	require.Equal(t, normalizeReloadPath(legacyPath),
		normalizeReloadPath(selectOAuthJournalPath(configPath, provider, false)))
	legacyRead, err := readOAuthJournal(legacyPath)
	require.NoError(t, err)
	require.Equal(t, record, legacyRead)

	// Ktav journal now exists too: it must win selection and decode equal.
	ktavPath := oauthJournalKtavPath(configPath, provider)
	require.NoError(t, writeOAuthJournalOnce(ktavPath, record))
	require.Equal(t, normalizeReloadPath(ktavPath),
		normalizeReloadPath(selectOAuthJournalPath(configPath, provider, false)))
	ktavRead, err := readOAuthJournal(ktavPath)
	require.NoError(t, err)
	require.Equal(t, record, ktavRead)

	// An invalid preferred journal is refused, never re-parsed as JSON, and
	// its raw bytes survive quarantine under path+".corrupt-<n>".
	garbage := []byte("garbage journal bytes")
	require.NoError(t, os.WriteFile(ktavPath, garbage, 0o600))
	_, err = readOAuthJournal(ktavPath)
	require.ErrorIs(t, err, errOAuthJournalInvalid)
	quarantineOAuthJournal(ktavPath)
	quarantined, err := filepath.Glob(ktavPath + ".corrupt-*")
	require.NoError(t, err)
	require.NotEmpty(t, quarantined)
	preserved, err := os.ReadFile(quarantined[0])
	require.NoError(t, err)
	require.Equal(t, garbage, preserved)
}

// With the auto-migrate gate on, a journal WRITE for a slot with neither
// spelling creates the Ktav document (raw bytes are not JSON); with the
// default gate off it stays the plain-JSON legacy name. Serial: the package
// gate var is saved and restored via t.Cleanup.
func TestOAuthKtavGatedJournalWriteSpelling(t *testing.T) {
	ktavIsolateGlobals(t)
	ktavIsolateHomePoints(t)
	provider := "openai-codex"
	record := &oauthJournalRecord{Token: &oauth.Token{
		AccessToken:  "gated-access",
		RefreshToken: "gated-refresh",
		ExpiresIn:    3600,
		ExpiresAt:    time.Now().Add(time.Hour).Unix(),
	}}
	restoreGate := SetKtavAutoMigrateForTest(true)
	t.Cleanup(restoreGate)

	dirOn, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	configOn := filepath.Join(dirOn, "rush.json")
	ktavPath := oauthJournalKtavPath(configOn, provider)
	require.Equal(t, normalizeReloadPath(ktavPath),
		normalizeReloadPath(selectOAuthJournalPath(configOn, provider, true)))
	require.NoError(t, writeOAuthJournalOnce(ktavPath, record))
	raw, err := os.ReadFile(ktavPath)
	require.NoError(t, err)
	var unused map[string]any
	require.Error(t, json.Unmarshal(raw, &unused), "Ktav journal bytes must not be plain JSON")
	jsonBytes, err := decodeConfigDocument(ktavPath, raw)
	require.NoError(t, err)
	var decoded oauthJournalRecord
	require.NoError(t, json.Unmarshal(jsonBytes, &decoded))
	require.Equal(t, record, &decoded)

	// Default gate off: the write targets the legacy plain-JSON name.
	SetKtavAutoMigrateForTest(false)
	dirOff, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	configOff := filepath.Join(dirOff, "rush.json")
	legacyPath := oauthJournalPath(configOff, provider)
	require.Equal(t, normalizeReloadPath(legacyPath),
		normalizeReloadPath(selectOAuthJournalPath(configOff, provider, true)))
	require.NoError(t, writeOAuthJournalOnce(legacyPath, record))
	legacyRaw, err := os.ReadFile(legacyPath)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(legacyRaw, &unused), "the legacy journal must stay plain JSON")
	_, statErr := os.Stat(oauthJournalKtavPath(configOff, provider))
	require.True(t, os.IsNotExist(statErr), "the gated-off write must not create a Ktav journal")
}

// Pure-function check: the refresh sidecar for a rush.ktav config anchors on
// the legacy rush.json spelling, with the documented hash suffix.
func TestOAuthKtavRefreshLockPathAnchorsOnLegacySpelling(t *testing.T) {
	dir := t.TempDir()
	ktavPath := filepath.Join(dir, "rush.ktav")
	legacyPath := filepath.Join(dir, "rush.json")
	fromKtav := oauthRefreshLockPath(ktavPath, "openai-codex")
	fromLegacy := oauthRefreshLockPath(legacyPath, "openai-codex")
	require.Equal(t, fromLegacy, fromKtav)
	digest := sha256.Sum256([]byte("openai-codex"))
	suffix := ".oauth-refresh-" + hex.EncodeToString(digest[:8]) + ".lock"
	require.Contains(t, fromKtav, "rush.json.oauth-refresh-")
	require.True(t, strings.HasSuffix(fromKtav, suffix),
		"lock name must end with %q, got %q", suffix, fromKtav)
}
