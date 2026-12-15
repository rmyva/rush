package batchinst

import (
	"context"
	"errors"
	"fmt"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	session "github.com/PHPCraftdream/rush/internal/session/service"
)

// Continuation authority refusals. ErrContinuationAuthority covers policy
// changes; the two narrower sentinels classify a missing current-role source
// and a credential binding that cannot cross the durable boundary. Every
// refusal is typed and never becomes an invocation default.
// MaxContinuationDepth mirrors delegation.MaxAgentDepthForResume (importing
// that package here would close a batchcore cycle); package agent asserts the
// two stay equal.
const MaxContinuationDepth = 32

var (
	ErrContinuationAuthority   = errors.New("batch continuation authority is unavailable or changed")
	ErrContinuationCurrentRole = errors.New("batch continuation current role is unavailable")
	ErrContinuationCredentials = errors.New("batch continuation credential binding is unavailable")
)

// ContinuationIdentity is the durable question address a resumed Start must
// match exactly: owning session, bound child, root and node.
type ContinuationIdentity struct {
	Owner, ChildSessionID, RootID, NodeID string
}

// ContinuationAuthority is the pure input of the pre-consume authority
// recheck. LaunchID (engine launch node) and RegistryID (pinned leaf
// registry) are deliberately distinct identity sources, and ToolsetID is the
// fingerprint observed on the registry itself.
type ContinuationAuthority struct {
	LaunchOwner   string
	LaunchRoot    string
	LaunchID      string
	RegistryID    string
	ToolsetID     string
	Tool          string
	Depth         int
	SavedCeiling  *session.RoleContract
	SavedSelected *session.RoleContract
	CurrentRole   *session.RoleContract
	// CurrentRoleKnown is false when no current-role source was wired or
	// readable; absence is a refusal, never "no ceiling". A readable source
	// with no bound role is known with CurrentRole nil.
	CurrentRoleKnown bool
	// OwnerRole is the owner's CURRENT role contract (nil: none bound);
	// OwnerRoleKnown follows the same rule as CurrentRoleKnown.
	OwnerRole           *session.RoleContract
	OwnerRoleKnown      bool
	DiskBindingID       string
	DiskRequired        bool
	CredentialsRequired bool
	Entry               ContinuationIdentity
	ResolveRegistry     func(string) (*toolwrap.PolicyLeafRegistry, error)
	LookupDisk          func(string) error
}

// ValidateContinuationAuthority rechecks the frozen continuation against
// live registries and the current role before the answer receipt is written.
func ValidateContinuationAuthority(_ context.Context, in ContinuationAuthority) error {
	if in.Entry.Owner == "" || in.Entry.Owner != in.LaunchOwner ||
		in.Entry.ChildSessionID == "" || in.Entry.RootID == "" ||
		in.Entry.NodeID == "" || in.Entry.RootID != in.LaunchRoot || in.Entry.NodeID != in.LaunchID {
		return fmt.Errorf("%w: continuation identity mismatch", ErrContinuationAuthority)
	}
	if in.RegistryID == "" || in.ToolsetID == "" {
		return fmt.Errorf("%w: launch or registry identity missing", ErrContinuationAuthority)
	}
	// The depth ceiling is the constant trusted cap (0 < depth <= 32); the
	// payload's own value is not compared with itself.
	if in.Depth <= 0 || in.Depth > MaxContinuationDepth {
		return fmt.Errorf("%w: depth %d is outside the constant ceiling", ErrContinuationAuthority, in.Depth)
	}
	if !in.CurrentRoleKnown || !in.OwnerRoleKnown {
		return fmt.Errorf("%w: %w", ErrContinuationAuthority, ErrContinuationCurrentRole)
	}
	// Strict on purpose: any difference between the frozen ceiling and the
	// owner's current role refuses; narrowing is not arbitrated here.
	if !sameRoleContract(in.SavedCeiling, in.OwnerRole) {
		return fmt.Errorf("%w: owner role changed since the question was asked", ErrContinuationAuthority)
	}
	if in.CredentialsRequired {
		return fmt.Errorf("%w: %w", ErrContinuationAuthority, ErrContinuationCredentials)
	}
	if in.ResolveRegistry == nil {
		return fmt.Errorf("%w: registry resolver missing", ErrContinuationAuthority)
	}
	registry, err := in.ResolveRegistry(in.RegistryID)
	if err != nil || registry == nil || !registry.HasToolset(in.ToolsetID) {
		return fmt.Errorf("%w: pinned tool registry missing or changed", ErrContinuationAuthority)
	}
	if _, err := registry.Resolve(in.Tool); err != nil {
		return fmt.Errorf("%w: delegated tool removed from pinned registry", ErrContinuationAuthority)
	}
	if in.SavedSelected != nil {
		if in.SavedCeiling == nil {
			return fmt.Errorf("%w: selected role has no saved parent ceiling", ErrContinuationAuthority)
		}
		if err := ValidateSelectedRole(in.SavedSelected, in.SavedSelected.Name, in.SavedCeiling); err != nil {
			return fmt.Errorf("%w: saved selected role is invalid: %v", ErrContinuationAuthority, err)
		}
		if in.CurrentRole == nil || !in.SavedSelected.Equal(in.CurrentRole) {
			return fmt.Errorf("%w: current child role differs from the admitted role", ErrContinuationAuthority)
		}
	} else if in.CurrentRole != nil {
		return fmt.Errorf("%w: current child role was absent at admission", ErrContinuationAuthority)
	}
	if in.CurrentRole != nil && in.SavedCeiling != nil {
		if err := ValidateSelectedRole(in.CurrentRole, in.CurrentRole.Name, in.SavedCeiling); err != nil {
			return fmt.Errorf("%w: current selected role violates saved parent ceiling: %v", ErrContinuationAuthority, err)
		}
	}
	for _, contract := range []*session.RoleContract{in.SavedCeiling, in.SavedSelected, in.CurrentRole} {
		if contract == nil {
			continue
		}
		if err := contract.Validate(); err != nil || !toolwrap.RoleContractAllowsTool(contract, in.Tool) {
			return fmt.Errorf("%w: role or tool ceiling changed", ErrContinuationAuthority)
		}
	}
	if in.SavedSelected != nil && in.SavedCeiling != nil && !RoleContractInherits(in.SavedSelected, in.SavedCeiling) {
		return fmt.Errorf("%w: admitted role widened the saved parent ceiling", ErrContinuationAuthority)
	}
	if in.DiskRequired && in.DiskBindingID == "" {
		return fmt.Errorf("%w: disk capability missing", ErrContinuationAuthority)
	}
	if in.DiskBindingID != "" {
		if in.LookupDisk == nil {
			return fmt.Errorf("%w: disk capability lookup missing", ErrContinuationAuthority)
		}
		if err := in.LookupDisk(in.DiskBindingID); err != nil {
			return fmt.Errorf("%w: disk capability unavailable: %v", ErrContinuationAuthority, err)
		}
	}
	return nil
}

// sameRoleContract treats two absent contracts as equal and one absent as a
// difference.
func sameRoleContract(a, b *session.RoleContract) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Equal(b)
}
