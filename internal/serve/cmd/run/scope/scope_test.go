package runscope

import (
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

func TestRegisterAndParseFlagsRoundTrip(t *testing.T) {
	t.Parallel()

	cmd := newTestCmd(t)
	require.NoError(t, cmd.Flags().Set("write-scope", "a/**"))
	require.NoError(t, cmd.Flags().Set("write-scope", "b/c"))
	require.NoError(t, cmd.Flags().Set("write-deny", "a/gen/**"))
	require.NoError(t, cmd.Flags().Set("write-deny", "secret"))
	require.NoError(t, cmd.Flags().Set("scope-revert", "true"))

	cfg, err := ParseFlags(cmd)
	require.NoError(t, err)
	require.Equal(t, []string{"a/**", "b/c"}, cfg.Scope)
	require.Equal(t, []string{"a/gen/**", "secret"}, cfg.Deny)
	require.True(t, cfg.Revert)
}

func TestParseFlagsEmptyDefaults(t *testing.T) {
	t.Parallel()

	cfg, err := ParseFlags(newTestCmd(t))
	require.NoError(t, err)
	require.Empty(t, cfg.Scope)
	require.Empty(t, cfg.Deny)
	require.False(t, cfg.Revert)
}

func TestParseFlagsInvalidScopeGlobNamesFlag(t *testing.T) {
	t.Parallel()

	cmd := newTestCmd(t)
	require.NoError(t, cmd.Flags().Set("write-scope", "../x"))

	_, err := ParseFlags(cmd)
	require.Error(t, err)
	require.Contains(t, err.Error(), "--write-scope")
}

func TestParseFlagsInvalidDenyGlobNamesFlag(t *testing.T) {
	t.Parallel()

	cmd := newTestCmd(t)
	require.NoError(t, cmd.Flags().Set("write-deny", "a/**b"))

	_, err := ParseFlags(cmd)
	require.Error(t, err)
	require.Contains(t, err.Error(), "--write-deny")
}

// newTestCmd returns a throwaway command with the write-scope flags
// registered, so ParseFlags can be exercised in isolation.
func newTestCmd(t *testing.T) *cobra.Command {
	t.Helper()

	cmd := &cobra.Command{}
	Register(cmd)
	require.NotNil(t, cmd.Flags().Lookup("write-scope"))
	require.NotNil(t, cmd.Flags().Lookup("scope-revert"))
	return cmd
}
