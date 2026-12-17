package resume

// intake.go is the MODE-4 intake lane: typed read/write helpers over the
// additive, dormant batch_resume_roots table (one row per tree root).
// Dormant like the rest of the resume package: nothing in the legacy flow
// writes these rows and no production reader is installed by this lane.
// Every primitive runs on the caller-provided handle inside the caller's
// transaction discipline; the package never borrows engine trees.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/PHPCraftdream/rush/internal/store/db"
)

// ErrUnknownRootMode reports a stored batch_resume_roots row whose mode is
// outside the migration CHECK vocabulary. It is a typed error so a caller
// can NEVER misread unknown storage as the private default: corruption is
// surfaced, not silently downgraded.
var ErrUnknownRootMode = errors.New("resume: unknown stored root mode")

// Root modes: private = no durable resume continuation is installed for
// the root, resumable = a continuation may be re-attached. The set matches
// the migration CHECK exactly. Absence of a row reads as private.
type RootMode string

const (
	ModePrivate   RootMode = "private"
	ModeResumable RootMode = "resumable"
)

func validRootMode(s string) bool {
	return RootMode(s) == ModePrivate || RootMode(s) == ModeResumable
}

// ReadRootMode returns the durable resume-root mode of rootID. A root with
// no batch_resume_roots row reads as ModePrivate (the zero decision); a
// stored mode outside the vocabulary is ErrUnknownRootMode, never private.
func ReadRootMode(ctx context.Context, conn *sql.DB, rootID string) (RootMode, error) {
	if rootID == "" {
		return "", fmt.Errorf("resume: root mode read: %w", ErrValidation)
	}
	if conn == nil {
		return "", fmt.Errorf("resume: root mode read: %w", ErrValidation)
	}
	row, err := db.New(conn).BatchResumeRootByRootID(ctx, rootID)
	if errors.Is(err, sql.ErrNoRows) {
		return ModePrivate, nil
	}
	if err != nil {
		return "", fmt.Errorf("resume: root mode read: %w", err)
	}
	if !validRootMode(row.Mode) {
		return "", fmt.Errorf("resume: root mode %q for root %s: %w", row.Mode, rootID, ErrUnknownRootMode)
	}
	return RootMode(row.Mode), nil
}

// RecordRootMode durably records (rootID, mode, specHash) exactly once:
// an identical existing row (same mode AND same spec_hash) is a no-op
// success, while any existing row with a different mode or a different
// spec_hash is a hard ErrConflict — the first committed winner is never
// overwritten. Absent row: inserted.
func RecordRootMode(ctx context.Context, conn *sql.DB, rootID string, mode RootMode, specHash string) error {
	if rootID == "" || !validRootMode(string(mode)) {
		return fmt.Errorf("resume: root mode record: %w", ErrValidation)
	}
	if conn == nil {
		return fmt.Errorf("resume: root mode record: %w", ErrValidation)
	}
	q := db.New(conn)
	existing, err := q.BatchResumeRootByRootID(ctx, rootID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("resume: root mode record: %w", err)
	}
	if err == nil {
		if RootMode(existing.Mode) == mode && existing.SpecHash == specHash {
			return nil
		}
		return fmt.Errorf("resume: root %s already recorded mode %q spec %q: %w",
			rootID, existing.Mode, existing.SpecHash, ErrConflict)
	}
	if err := q.BatchResumeRootInsert(ctx, db.BatchResumeRootInsertParams{
		RootID: rootID, Mode: string(mode), SpecHash: specHash, CreatedAt: time.Now().Unix(),
	}); err != nil {
		return fmt.Errorf("resume: root mode record: %w", err)
	}
	return nil
}
