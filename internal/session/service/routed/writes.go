package routed

import (
	"context"

	coresession "github.com/PHPCraftdream/rush/internal/session/service"
)

// Writes of a session row, its roles and launch requirements go to the
// database holding the session.

// write runs one write under at most one tree lease.
func (s *Service) write(ctx context.Context, sessionID string, f func(store) error) error {
	svc, release, err := s.onWrite(ctx, sessionID)
	if err != nil {
		return err
	}
	defer release()
	return f(svc)
}

// CreateTitleSession creates the title child in its parent's database.
func (s *Service) CreateTitleSession(ctx context.Context, parentID string) (out coresession.Session, err error) {
	err = s.write(ctx, parentID, func(t store) error {
		out, err = t.CreateTitleSession(ctx, parentID)
		return err
	})
	return out, err
}

func (s *Service) SetUsage(ctx context.Context, id string, promptTokens, completionTokens int64) error {
	return s.write(ctx, id, func(t store) error { return t.SetUsage(ctx, id, promptTokens, completionTokens) })
}

func (s *Service) SetSummaryAndUsage(ctx context.Context, id, summaryID string, promptTokens, completionTokens int64) error {
	return s.write(ctx, id, func(t store) error {
		return t.SetSummaryAndUsage(ctx, id, summaryID, promptTokens, completionTokens)
	})
}

func (s *Service) SetTodos(ctx context.Context, id string, todos []coresession.Todo, deleted []string) error {
	return s.write(ctx, id, func(t store) error { return t.SetTodos(ctx, id, todos, deleted) })
}

// IncrementCost with no delta is a read.
func (s *Service) IncrementCost(ctx context.Context, id string, delta float64) (out coresession.Session, err error) {
	if delta == 0 {
		return s.Get(ctx, id)
	}
	err = s.write(ctx, id, func(t store) error {
		out, err = t.IncrementCost(ctx, id, delta)
		return err
	})
	return out, err
}

func (s *Service) IncrementCostIfUnderMax(ctx context.Context, id string, delta, maxCost float64) (out coresession.Session, charged bool, err error) {
	if delta == 0 {
		out, err = s.Get(ctx, id)
		return out, err == nil, err
	}
	err = s.write(ctx, id, func(t store) error {
		out, charged, err = t.IncrementCostIfUnderMax(ctx, id, delta, maxCost)
		return err
	})
	return out, charged, err
}

func (s *Service) RequestCancel(ctx context.Context, id string) error {
	return s.write(ctx, id, func(t store) error { return t.RequestCancel(ctx, id) })
}

func (s *Service) ClearCancelRequest(ctx context.Context, id string) error {
	return s.write(ctx, id, func(t store) error { return t.ClearCancelRequest(ctx, id) })
}

// CreatePendingInject refuses an interrupt inject of a tree session: the
// ticker moves it to the run queue, which is not routed yet.
func (s *Service) CreatePendingInject(ctx context.Context, inject coresession.PendingInject) error {
	if inject.Interrupt {
		if err := s.refuse(ctx, inject.SessionID); err != nil {
			return err
		}
	}
	return s.write(ctx, inject.SessionID, func(t store) error { return t.CreatePendingInject(ctx, inject) })
}

func (s *Service) DeleteInterruptInject(ctx context.Context, sessionID, injectID string) error {
	return s.write(ctx, sessionID, func(t store) error { return t.DeleteInterruptInject(ctx, sessionID, injectID) })
}

// DrainPendingInjects consumes the session database's own rows.
func (s *Service) DrainPendingInjects(ctx context.Context, id string) (out []coresession.PendingInject, interrupt bool, err error) {
	err = s.write(ctx, id, func(t store) error {
		out, interrupt, err = t.DrainPendingInjects(ctx, id)
		return err
	})
	return out, interrupt, err
}

func (s *Service) StoreSessionCredentialRequirement(ctx context.Context, id string) error {
	return s.write(ctx, id, func(t store) error { return t.StoreSessionCredentialRequirement(ctx, id) })
}

func (s *Service) StoreSessionExecutionRequirement(ctx context.Context, id string, req coresession.SessionExecutionRequirement) error {
	return s.write(ctx, id, func(t store) error { return t.StoreSessionExecutionRequirement(ctx, id, req) })
}

func (s *Service) DeleteSessionExecutionRequirement(ctx context.Context, id string) error {
	return s.write(ctx, id, func(t store) error { return t.DeleteSessionExecutionRequirement(ctx, id) })
}

func (s *Service) UpdateModels(ctx context.Context, id string, smart, fast *coresession.ModelSlotUpdate) error {
	return s.write(ctx, id, func(t store) error { return t.UpdateModels(ctx, id, smart, fast) })
}

func (s *Service) UpdateWorkerReviewerModels(ctx context.Context, id string, worker, reviewer *coresession.ModelSlotUpdate) error {
	return s.write(ctx, id, func(t store) error { return t.UpdateWorkerReviewerModels(ctx, id, worker, reviewer) })
}

func (s *Service) UpdateReasoningEffort(ctx context.Context, id, smart, fast string) error {
	return s.write(ctx, id, func(t store) error { return t.UpdateReasoningEffort(ctx, id, smart, fast) })
}

func (s *Service) UpdateWorkerReviewerReasoningEffort(ctx context.Context, id, worker, reviewer string) error {
	return s.write(ctx, id, func(t store) error { return t.UpdateWorkerReviewerReasoningEffort(ctx, id, worker, reviewer) })
}

func (s *Service) UpdateSmartReasoningEffort(ctx context.Context, id, effort string) error {
	return s.write(ctx, id, func(t store) error { return t.UpdateSmartReasoningEffort(ctx, id, effort) })
}

func (s *Service) UpdateFastReasoningEffort(ctx context.Context, id, effort string) error {
	return s.write(ctx, id, func(t store) error { return t.UpdateFastReasoningEffort(ctx, id, effort) })
}

func (s *Service) UpdateWorkerReasoningEffort(ctx context.Context, id, effort string) error {
	return s.write(ctx, id, func(t store) error { return t.UpdateWorkerReasoningEffort(ctx, id, effort) })
}

func (s *Service) UpdateReviewerReasoningEffort(ctx context.Context, id, effort string) error {
	return s.write(ctx, id, func(t store) error { return t.UpdateReviewerReasoningEffort(ctx, id, effort) })
}

func (s *Service) UpdateSystemPrompt(ctx context.Context, id, prompt string) error {
	return s.write(ctx, id, func(t store) error { return t.UpdateSystemPrompt(ctx, id, prompt) })
}

func (s *Service) Rename(ctx context.Context, id, title string) error {
	return s.write(ctx, id, func(t store) error { return t.Rename(ctx, id, title) })
}

func (s *Service) SetEndedReason(ctx context.Context, id, reason string) error {
	return s.write(ctx, id, func(t store) error { return t.SetEndedReason(ctx, id, reason) })
}

func (s *Service) SetBudget(ctx context.Context, id string, maxCost float64, maxTokens, timeoutSec int64) error {
	return s.write(ctx, id, func(t store) error { return t.SetBudget(ctx, id, maxCost, maxTokens, timeoutSec) })
}

func (s *Service) LowerAgentDepth(ctx context.Context, id string, remaining int) error {
	return s.write(ctx, id, func(t store) error { return t.LowerAgentDepth(ctx, id, remaining) })
}

func (s *Service) BindAgentModelRole(ctx context.Context, id, role string) error {
	return s.write(ctx, id, func(t store) error { return t.BindAgentModelRole(ctx, id, role) })
}

func (s *Service) BindSessionRoleContract(ctx context.Context, id string, contract *coresession.RoleContract) error {
	return s.write(ctx, id, func(t store) error { return t.BindSessionRoleContract(ctx, id, contract) })
}

func (s *Service) BindRootRoleContract(ctx context.Context, id, logicalID string, contract *coresession.RoleContract) error {
	return s.write(ctx, id, func(t store) error { return t.BindRootRoleContract(ctx, id, logicalID, contract) })
}
