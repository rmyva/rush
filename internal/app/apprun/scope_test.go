// Write-scope resolution, violation detection and revert tests. Pure
// unit tests over writescope/apprun helpers plus two real-git-repo cases
// for the baseline snapshot and the revert/refusal paths.
package apprun

import (
	"testing"

	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/stretchr/testify/require"
)

func TestResolveWriteScope(t *testing.T) {
	t.Parallel()
	root := t.TempDir()

	permsScope := func(paths, deny []string) *config.Permissions {
		return &config.Permissions{Run: &config.RunPermissions{WritePaths: paths, WriteDenyPaths: deny}}
	}

	// Config-only globs compile.
	scope, err := ResolveWriteScope(permsScope([]string{"src/**"}, nil), RunOverrides{}, root)
	require.NoError(t, err)
	require.NotNil(t, scope)
	require.NoError(t, scope.CheckPath("src/a.go"))
	require.Error(t, scope.CheckPath("other.txt"))

	// Override-only globs compile.
	scope, err = ResolveWriteScope(nil, RunOverrides{WriteScope: []string{"docs/**"}}, root)
	require.NoError(t, err)
	require.NotNil(t, scope)
	require.NoError(t, scope.CheckPath("docs/a.md"))
	require.Error(t, scope.CheckPath("src/a.go"))

	// Config and override globs merge.
	scope, err = ResolveWriteScope(
		permsScope([]string{"src/**"}, nil),
		RunOverrides{WriteScope: []string{"docs/**"}},
		root,
	)
	require.NoError(t, err)
	require.NoError(t, scope.CheckPath("src/a.go"))
	require.NoError(t, scope.CheckPath("docs/a.md"))
	require.Error(t, scope.CheckPath("other.txt"))

	// Deny beats scope (config deny and override deny alike).
	scope, err = ResolveWriteScope(
		permsScope([]string{"src/**"}, []string{"src/gen/**"}),
		RunOverrides{WriteScope: []string{"gen/**"}, WriteDeny: []string{"gen/secret.txt"}},
		root,
	)
	require.NoError(t, err)
	require.NoError(t, scope.CheckPath("src/a.go"))
	require.Error(t, scope.CheckPath("src/gen/x.go"))
	require.Error(t, scope.CheckPath("gen/secret.txt"))
	require.NoError(t, scope.CheckPath("gen/other.txt"))

	// Empty configuration resolves to a nil (unrestricted) scope.
	scope, err = ResolveWriteScope(nil, RunOverrides{}, root)
	require.NoError(t, err)
	require.Nil(t, scope)

	// Invalid config globs name their config key.
	_, err = ResolveWriteScope(permsScope([]string{"a**b"}, nil), RunOverrides{}, root)
	require.Error(t, err)
	require.Contains(t, err.Error(), "permissions.run.write_paths")
	_, err = ResolveWriteScope(permsScope(nil, []string{"a**b"}), RunOverrides{}, root)
	require.Error(t, err)
	require.Contains(t, err.Error(), "permissions.run.write_deny_paths")

	// Invalid override globs name their flag.
	_, err = ResolveWriteScope(nil, RunOverrides{WriteScope: []string{"a**b"}}, root)
	require.Error(t, err)
	require.Contains(t, err.Error(), "--write-scope")
	_, err = ResolveWriteScope(nil, RunOverrides{WriteDeny: []string{"a**b"}}, root)
	require.Error(t, err)
	require.Contains(t, err.Error(), "--write-deny")
}
