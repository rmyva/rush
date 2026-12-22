package writescope

import (
	"fmt"
	"slices"
	"strings"
)

// Spec is the JSON-serializable form of a compiled Scope: the worktree
// root plus the normalized allow and deny globs.
type Spec struct {
	Root  string   `json:"root,omitempty"`
	Allow []string `json:"allow,omitempty"`
	Deny  []string `json:"deny,omitempty"`
}

// Spec returns the serializable form of s, or nil for a nil scope.
func (s *Scope) Spec() *Spec {
	if s == nil {
		return nil
	}
	return &Spec{Root: s.root, Allow: slices.Clone(s.allowRaw), Deny: slices.Clone(s.denyRaw)}
}

// CompileSpec compiles a serialized Spec. A nil spec yields (nil, nil).
func CompileSpec(spec *Spec) (*Scope, error) {
	if spec == nil {
		return nil, nil
	}
	if strings.TrimSpace(spec.Root) == "" {
		return nil, fmt.Errorf("write scope spec: root is empty")
	}
	return Compile(spec.Root, spec.Allow, spec.Deny)
}
