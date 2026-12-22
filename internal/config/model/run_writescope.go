package cfgmodel

import (
	"github.com/PHPCraftdream/rush/internal/kit/fs/writescope"
)

// ValidateRunWriteScope validates the permissions.run write-scope globs,
// naming the offending config key in the returned error.
func ValidateRunWriteScope(p *Permissions) error {
	if p == nil || p.Run == nil {
		return nil
	}
	if err := writescope.ValidateGlobs(p.Run.WritePaths, "permissions.run.write_paths"); err != nil {
		return err
	}
	return writescope.ValidateGlobs(p.Run.WriteDenyPaths, "permissions.run.write_deny_paths")
}
