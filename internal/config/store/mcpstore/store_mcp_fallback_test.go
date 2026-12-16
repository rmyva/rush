package mcpstore

// Regression pins for the MCPPathData read fallback (store_mcp_transaction.go:
// the no-record branch that calls docread.ReadStableConfigFileOwned). This
// fallback is unreachable for persisted writes: withMCPWriteLocks pre-binds
// both writable ScopePath records (store_mcp_locks.go) before any mutation
// callback runs, and SetMCPData/writeMCPFileChanges only ever touch records
// bound to those writable paths. The pins below therefore fix the fallback's
// read-only binding semantics: decoded record bytes, absent RawBytes, a
// fingerprint over the RAW on-disk bytes, and the not-exist / owner-mismatch
// branches.

import (
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/PHPCraftdream/rush/internal/config/io/docread"
	"github.com/PHPCraftdream/rush/internal/config/io/fsx/fileid"
	cfgmodel "github.com/PHPCraftdream/rush/internal/config/model"
	"github.com/PHPCraftdream/rush/internal/config/store/settings"
	"github.com/PHPCraftdream/rush/internal/kit/dev/testguard"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) { testguard.Main(m) }

type fallbackTestPort struct {
	workingDir    string
	owner         int
	hasWorkingDir bool
}

func (p *fallbackTestPort) unexpected(method string) {
	panic("fallbackTestPort: unexpected call to " + method)
}

func (p *fallbackTestPort) ViewSnap(fn func(MCPView) error) error {
	p.unexpected("ViewSnap")
	return nil
}

func (p *fallbackTestPort) PublishMutation(fn func(MutationScope) error) error {
	p.unexpected("PublishMutation")
	return nil
}

func (p *fallbackTestPort) MutateConfig(fn func(*cfgmodel.Config)) {
	p.unexpected("MutateConfig")
}

func (p *fallbackTestPort) ScopePath(scope cfgmodel.Scope) (string, error) {
	p.unexpected("ScopePath")
	return "", nil
}

func (p *fallbackTestPort) GlobalDataPath() string {
	return ""
}

func (p *fallbackTestPort) WorkingDir() string {
	return p.workingDir
}

func (p *fallbackTestPort) SystemConfigPath() string {
	return ""
}

func (p *fallbackTestPort) WorkingDirOwner() (int, bool, error) {
	return p.owner, p.hasWorkingDir, nil
}

func (p *fallbackTestPort) DiskWrite(fn func(DiskWriter) error) error {
	p.unexpected("DiskWrite")
	return nil
}

func (p *fallbackTestPort) NoteInitialLoadWrite(path string, data []byte) {
	p.unexpected("NoteInitialLoadWrite")
}
func (p *fallbackTestPort) SettingsGuard() *settings.Store { return settings.NewStore(nil) }
func (p *fallbackTestPort) CommitDiskWrite()               { p.unexpected("CommitDiskWrite") }

func newFallbackLockedFiles() *LockedFiles {
	return &LockedFiles{
		Data:         make(map[string][]byte),
		Present:      make(map[string]bool),
		Changed:      make(map[string]bool),
		Fingerprints: make(map[string]docread.Fingerprint),
		PathRecords:  make(map[string]string),
		TargetKeys:   make(map[string]string),
		Records:      make(map[string]*FileRecord),
	}
}

func isolateFallbackEnv(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	t.Setenv("HOME", root)
	t.Setenv("USERPROFILE", root)
	t.Setenv("RUSH_GLOBAL_CONFIG", filepath.Join(root, "global-config"))
	t.Setenv("RUSH_GLOBAL_DATA", filepath.Join(root, "global-data"))
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(root, "global-config"))
	t.Setenv("XDG_DATA_HOME", filepath.Join(root, "global-data"))
	return root
}

const mcpFallbackKtavRaw = `## fallback fixture comment
mcp: {
    srv: {type: http, url: http://fallback.example}
}
`

func TestMCPPathDataFallbackBindsDecodedRecordWithRawFingerprint(t *testing.T) {
	root := isolateFallbackEnv(t)
	ktavPath := filepath.Join(root, "project", "rush.ktav")
	require.NoError(t, os.MkdirAll(filepath.Dir(ktavPath), 0o755))
	raw := []byte(mcpFallbackKtavRaw)
	require.NoError(t, os.WriteFile(ktavPath, raw, 0o600))

	store := NewStore(&fallbackTestPort{})
	files := newFallbackLockedFiles()
	got, present, err := store.MCPPathData(files, ktavPath)
	require.NoError(t, err)
	require.True(t, present)

	decoded, decodeErr := docread.DecodeConfigDocument(ktavPath, raw)
	require.NoError(t, decodeErr)
	require.NotEqual(t, string(raw), string(decoded), "fixture must be raw-distinct from its JSON shape")
	require.JSONEq(t, `{"mcp":{"srv":{"type":"http","url":"http://fallback.example"}}}`, string(got))
	require.Equal(t, decoded, got)

	discovery := docread.NormalizeDiscoveryPath(ktavPath)
	record := files.MCPRecord(ktavPath)
	require.NotNil(t, record)
	require.Equal(t, decoded, record.Data)
	require.Empty(t, record.RawBytes, "fallback-bound records carry no RawBytes; only the write-lock binding does")
	require.True(t, record.Expectation.Exists)
	require.Equal(t, sha256.Sum256(raw), record.Expectation.Digest, "fallback fingerprint must be the RAW bytes digest")
	require.Equal(t, record.Expectation, files.Fingerprints[discovery])
	require.Equal(t, decoded, files.Data[discovery])
	require.True(t, files.Present[discovery])
	require.Empty(t, files.Changed)
}

func TestMCPPathDataFallbackNotExistsBindsAbsentRecord(t *testing.T) {
	root := isolateFallbackEnv(t)
	missingPath := filepath.Join(root, "project", "rush.ktav")
	require.NoError(t, os.MkdirAll(filepath.Dir(missingPath), 0o755))

	store := NewStore(&fallbackTestPort{})
	files := newFallbackLockedFiles()
	got, present, err := store.MCPPathData(files, missingPath)
	require.NoError(t, err)
	require.False(t, present)
	require.Nil(t, got)

	discovery := docread.NormalizeDiscoveryPath(missingPath)
	record := files.MCPRecord(missingPath)
	require.NotNil(t, record)
	require.Nil(t, record.Data)
	require.Empty(t, record.RawBytes)
	require.False(t, record.Expectation.Exists)
	require.NotEqual(t, [sha256.Size]byte{}, record.Expectation.Discovery)
	_, wantFingerprint, readErr := docread.ReadStableConfigFileOwned(missingPath, 0, false)
	require.True(t, os.IsNotExist(readErr))
	require.Equal(t, wantFingerprint, files.Fingerprints[discovery])
	require.False(t, files.Present[discovery])
	require.Empty(t, files.Changed)
}

func TestMCPPathDataFallbackOwnerMismatchIsStaleWithoutBinding(t *testing.T) {
	root := isolateFallbackEnv(t)
	configPath := filepath.Join(root, "project", "rush.json")
	require.NoError(t, os.MkdirAll(filepath.Dir(configPath), 0o755))
	require.NoError(t, os.WriteFile(configPath, []byte(`{"mcp":{}}`), 0o600))

	// The fake port reports a working directory with an owner that can never
	// match the file's owner (fileid reports -1 on Windows, the real uid on
	// unix), so enforced ownership rejects the read.
	store := NewStore(&fallbackTestPort{owner: fileid.HomeConfigOwner() + 1, hasWorkingDir: true})
	files := newFallbackLockedFiles()
	got, present, err := store.MCPPathData(files, configPath)
	require.ErrorIs(t, err, ErrMCPStale)
	require.Contains(t, err.Error(), configPath)
	require.False(t, present)
	require.Nil(t, got)
	require.Empty(t, files.Records)
	require.Empty(t, files.PathRecords)
	require.Empty(t, files.Fingerprints)
	require.False(t, errors.Is(err, os.ErrNotExist))
}
