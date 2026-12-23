package cfgmodel

import "fmt"

// StoreOptions selects the session store layout.
type StoreOptions struct {
	// Layout per_tree only records which tree each new session belongs to;
	// session data stays in the shared store and nothing is migrated.
	Layout string `json:"layout,omitempty" jsonschema:"description=single (default) keeps one store. per_tree also registers each new session tree under trees/ in the data directory; session data stays in the shared store and nothing is migrated.,enum=single,enum=per_tree,default=single"`
}

// Validate rejects an unknown layout. Empty means single.
func (o StoreOptions) Validate() error {
	switch o.Layout {
	case "", "single", "per_tree":
		return nil
	}
	return fmt.Errorf("options.store.layout must be single or per_tree, got %q", o.Layout)
}
