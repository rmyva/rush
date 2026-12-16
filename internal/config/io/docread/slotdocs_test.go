package docread

import (
	"bytes"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"

	"github.com/PHPCraftdream/rush/internal/kit/text/ktavcodec"
	"github.com/stretchr/testify/require"
)

func ktavDocument(t *testing.T, name, raw string) SettingsDocument {
	t.Helper()
	doc, err := DecodeSettingsDocument(filepath.Join(t.TempDir(), name), []byte(raw), Fingerprint{})
	require.NoError(t, err)
	return doc
}

func TestDecodeSettingsDocumentCarriesRawBytes(t *testing.T) {
	t.Parallel()
	doc := ktavDocument(t, "rush.ktav", "## note\na: 1\n")
	require.Equal(t, "## note\na: 1\n", string(doc.RawBytes))
	require.JSONEq(t, `{"a":1}`, string(doc.JSONBytes))
}

func TestEncodeUpdateEditsKtavInPlace(t *testing.T) {
	t.Parallel()
	doc := ktavDocument(t, "rush.ktav", "## note\n\nb: 2\na: 1\n")
	got, err := doc.EncodeUpdate([]byte(`{"a":5,"b":2}`))
	require.NoError(t, err)
	require.Equal(t, "## note\n\nb: 2\na: 5\n", string(got), "comment, blank line and key order survive")
}

func TestEncodeUpdateJSONFormatIsPassthrough(t *testing.T) {
	t.Parallel()
	doc := ktavDocument(t, "rush.json", `{"a": 1}`)
	got, err := doc.EncodeUpdate([]byte(`{"a":2}`))
	require.NoError(t, err)
	require.Equal(t, `{"a":2}`, string(got))
}

func TestEncodeUpdateNewFileIsCanonical(t *testing.T) {
	t.Parallel()
	doc := SettingsDocument{Path: filepath.Join(t.TempDir(), "rush.ktav"), Format: settingsDocumentKtav}
	got, err := doc.EncodeUpdate([]byte(`{"b":2,"a":1}`))
	require.NoError(t, err)
	want, err := ktavcodec.ConvertJSONToKtav([]byte(`{"b":2,"a":1}`))
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestEncodeUpdateRefusesBadJSONWithoutFallback(t *testing.T) {
	t.Parallel()
	doc := ktavDocument(t, "rush.ktav", "a: 1\n")
	got, err := doc.EncodeUpdate([]byte(`{"a":`))
	require.Error(t, err)
	require.Nil(t, got)
}

// Not parallel: it replaces the process default logger.
func TestEncodeUpdateFallbackWarnsOncePerFile(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	raw := "a: {\n    ## inner secret note\n    x: one\n}\n"
	first := ktavDocument(t, "first.ktav", raw)
	second := ktavDocument(t, "second.ktav", raw)
	want, err := ktavcodec.ConvertJSONToKtav([]byte(`{"a":"s"}`))
	require.NoError(t, err)
	for _, doc := range []SettingsDocument{first, first, second} {
		got, encodeErr := doc.EncodeUpdate([]byte(`{"a":"s"}`))
		require.NoError(t, encodeErr)
		require.Equal(t, want, got, "a refused edit regenerates the canonical document")
	}
	const message = "Ktav source edit fell back to canonical encoding"
	require.Equal(t, 2, strings.Count(logs.String(), message), logs.String())
	require.Contains(t, logs.String(), first.Path)
	require.Contains(t, logs.String(), second.Path)
	require.NotContains(t, logs.String(), "secret")
}
