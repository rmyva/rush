package dbconn

import (
	"errors"
	"path/filepath"
	"sync"

	"github.com/PHPCraftdream/rush/internal/store/db/storepath"
)

type closeHook struct{ run func() error }

var (
	closeHooksMu sync.Mutex
	closeHooks   = make(map[string]map[*closeHook]struct{})
)

// OnClose runs f once, when the pooled database of dataDir closes, so that
// other handles under dataDir close with it. remove unregisters f. f must not
// call Connect or Release for dataDir.
func OnClose(dataDir string, f func() error) (remove func()) {
	dbPath := storepath.DataDirPath(dataDir, storepath.ActiveFilename)
	absPath, err := filepath.Abs(dbPath)
	if err != nil {
		absPath = dbPath
	}
	hook := &closeHook{run: f}
	closeHooksMu.Lock()
	defer closeHooksMu.Unlock()
	if closeHooks[absPath] == nil {
		closeHooks[absPath] = make(map[*closeHook]struct{})
	}
	closeHooks[absPath][hook] = struct{}{}
	return func() {
		closeHooksMu.Lock()
		defer closeHooksMu.Unlock()
		delete(closeHooks[absPath], hook)
		if len(closeHooks[absPath]) == 0 {
			delete(closeHooks, absPath)
		}
	}
}

func runCloseHooks(absPath string) error {
	closeHooksMu.Lock()
	hooks := closeHooks[absPath]
	delete(closeHooks, absPath)
	closeHooksMu.Unlock()
	var errs []error
	for hook := range hooks {
		errs = append(errs, hook.run())
	}
	return errors.Join(errs...)
}
