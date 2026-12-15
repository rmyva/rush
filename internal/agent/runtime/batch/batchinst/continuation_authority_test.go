package batchinst

import (
	"context"
	"errors"
	"testing"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/stretchr/testify/require"
)

type authorityTool struct{ name string }

func (t authorityTool) Info() fantasy.ToolInfo { return fantasy.ToolInfo{Name: t.name} }

func (t authorityTool) ProviderOptions() fantasy.ProviderOptions   { return fantasy.ProviderOptions{} }
func (t authorityTool) SetProviderOptions(fantasy.ProviderOptions) {}
func (t authorityTool) Run(context.Context, fantasy.ToolCall) (fantasy.ToolResponse, error) {
	return fantasy.NewTextResponse("ok"), nil
}

func toolGroup(names ...string) *[]string { return &names }

// TestContinuationAuthorityValidationMatrix is the pure validator matrix:
// launch identity, the pinned registry/toolset observed live, the CURRENT
// child role (never the saved payload compared with itself), the constant
// depth ceiling, live disk lookup and typed credential refusal.
func TestContinuationAuthorityValidationMatrix(t *testing.T) {
	registry := toolwrap.NewPolicyToolBuild([]fantasy.AgentTool{
		authorityTool{"agent"}, authorityTool{"view"}, authorityTool{"write"},
	}).Leaves
	ceiling := &session.RoleContract{Version: session.RoleContractVersion, Model: session.ModelCfg{Provider: "p", Model: "m"}}
	selected := ceiling.Clone()
	base := ContinuationAuthority{
		LaunchOwner: "owner", LaunchRoot: "root", LaunchID: "node-1", RegistryID: "reg-a", ToolsetID: "agent,view,write",
		Tool: "agent", Depth: 1,
		SavedCeiling: ceiling, SavedSelected: selected,
		CurrentRole: selected.Clone(), CurrentRoleKnown: true,
		OwnerRole: ceiling.Clone(), OwnerRoleKnown: true,
		Entry:           ContinuationIdentity{Owner: "owner", ChildSessionID: "child", RootID: "root", NodeID: "node-1"},
		ResolveRegistry: func(string) (*toolwrap.PolicyLeafRegistry, error) { return registry, nil },
	}
	cases := []struct {
		name    string
		mutate  func(*ContinuationAuthority)
		wantErr error
	}{
		{"launch and registry identities distinct and current role equal", func(*ContinuationAuthority) {}, nil},
		{"root mismatch between launch and parked identity", func(a *ContinuationAuthority) { a.LaunchRoot = "other-root" }, ErrContinuationAuthority},
		{"tenant mismatch on the durable entry", func(a *ContinuationAuthority) { a.Entry.Owner = "other" }, ErrContinuationAuthority},
		{"current role source missing", func(a *ContinuationAuthority) { a.CurrentRoleKnown = false }, ErrContinuationCurrentRole},
		{"current role read failed", func(a *ContinuationAuthority) { a.CurrentRole, a.CurrentRoleKnown = nil, false }, ErrContinuationCurrentRole},
		{"owner role source missing", func(a *ContinuationAuthority) { a.OwnerRole, a.OwnerRoleKnown = nil, false }, ErrContinuationCurrentRole},
		{"owner role changed since the ask", func(a *ContinuationAuthority) {
			other := ceiling.Clone()
			other.Model.Model = "m-owner"
			a.OwnerRole = other
		}, ErrContinuationAuthority},
		{"owner role appeared after a roleless ask", func(a *ContinuationAuthority) {
			a.SavedCeiling, a.SavedSelected, a.CurrentRole = nil, nil, nil
		}, ErrContinuationAuthority},
		{"owner role vanished since the ask", func(a *ContinuationAuthority) { a.OwnerRole = nil }, ErrContinuationAuthority},
		{"roleless owner and child accepted", func(a *ContinuationAuthority) {
			a.SavedCeiling, a.SavedSelected, a.CurrentRole, a.OwnerRole = nil, nil, nil, nil
		}, nil},
		{"current child role changed since the ask", func(a *ContinuationAuthority) {
			other := selected.Clone()
			other.Model.Model = "m2"
			a.CurrentRole = other
		}, ErrContinuationAuthority},
		{"current child role appeared after a roleless ask", func(a *ContinuationAuthority) { a.SavedSelected = nil }, ErrContinuationAuthority},
		{"roleless ask with no current role accepted", func(a *ContinuationAuthority) { a.SavedSelected, a.CurrentRole = nil, nil }, nil},
		{"removed tool stays removed", func(a *ContinuationAuthority) {
			a.CurrentRole = &session.RoleContract{Version: session.RoleContractVersion, Model: session.ModelCfg{Provider: "p", Model: "m"}, Tools: toolGroup("view")}
		}, ErrContinuationAuthority},
		{"admitted role widened the saved parent ceiling", func(a *ContinuationAuthority) {
			tools := []string{"agent", "view"}
			a.SavedCeiling = &session.RoleContract{Version: session.RoleContractVersion, Model: session.ModelCfg{Provider: "p", Model: "m"}, Tools: &tools}
			a.SavedSelected = &session.RoleContract{Version: session.RoleContractVersion, Model: session.ModelCfg{Provider: "p", Model: "m"}}
			a.CurrentRole = a.SavedSelected.Clone()
		}, ErrContinuationAuthority},
		{"delegated tool removed from the pinned registry", func(a *ContinuationAuthority) { a.Tool = "removed" }, ErrContinuationAuthority},
		{"pinned registry changed", func(a *ContinuationAuthority) {
			a.ResolveRegistry = func(string) (*toolwrap.PolicyLeafRegistry, error) { return nil, errors.New("gone") }
		}, ErrContinuationAuthority},
		{"registry toolset fingerprint changed", func(a *ContinuationAuthority) { a.ToolsetID = "agent" }, ErrContinuationAuthority},
		{"depth zero refused", func(a *ContinuationAuthority) { a.Depth = 0 }, ErrContinuationAuthority},
		{"depth above the constant ceiling refused", func(a *ContinuationAuthority) { a.Depth = 33 }, ErrContinuationAuthority},
		{"depth at the constant ceiling accepted", func(a *ContinuationAuthority) { a.Depth = 32 }, nil},
		{"required disk binding missing", func(a *ContinuationAuthority) { a.DiskRequired = true }, ErrContinuationAuthority},
		{"wrong disk binding refused", func(a *ContinuationAuthority) {
			a.DiskBindingID = "tenant-disk"
			a.LookupDisk = func(string) error { return errors.New("wrong tenant") }
		}, ErrContinuationAuthority},
		{"valid live disk binding accepted", func(a *ContinuationAuthority) {
			a.DiskBindingID = "tenant-disk"
			a.LookupDisk = func(id string) error {
				if id != "tenant-disk" {
					return errors.New("wrong id")
				}
				return nil
			}
		}, nil},
		{"credential continuation refused typed", func(a *ContinuationAuthority) { a.CredentialsRequired = true }, ErrContinuationCredentials},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := base
			tc.mutate(&in)
			err := ValidateContinuationAuthority(t.Context(), in)
			if tc.wantErr == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, tc.wantErr)
			require.ErrorIs(t, err, ErrContinuationAuthority)
		})
	}
}
