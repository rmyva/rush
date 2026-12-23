package routed

import "context"

// Writes that are not routed yet. In the shared store an UPDATE of a tree
// session changes no row and reports success, so each one is refused.

func (s *Service) refuse(ctx context.Context, sessionIDs ...string) error {
	return s.tree.RefuseTree(ctx, s.shared, sessionIDs...)
}

// refuseNew guards an id about to be created. The service itself refuses it
// when the registry cannot be used.
func (s *Service) refuseNew(ctx context.Context, sessionIDs ...string) error {
	return s.tree.RefuseResident(ctx, sessionIDs...)
}
