package resume

// intake.go is the MODE-4 intake lane: typed read/write helpers over the
// additive, dormant batch_resume_roots table (one row per tree root).
// Dormant like the rest of the resume package: nothing in the legacy flow
// writes these rows and no production reader is installed by this lane.
// Every primitive runs on the caller-provided handle inside the caller's
// transaction discipline; the package never borrows engine trees.

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/db/migrater"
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
	return RecordRootModeTx(ctx, db.New(conn), rootID, mode, specHash)
}

// LOCAL-Q per-root local-question profile lane (phase 2, dormant): typed
// value, transaction-bound writer/reader and the attach comparator. No
// production code writes a profile row; only tests construct stamps.

// Profile vocabulary, pinned to the migration CHECKs exactly.
const (
	ProfileVersionV1               = "v1"
	ProfileEndpointInvokingProcess = "invoking_process"
	ProfilePrincipalHuman          = "human"
)

// RootProfile is the typed value of one batch_local_question_profiles row
// (and of the detached admission stamp a caller may carry onto a durable
// submission). CreatedAt is writer-supplied, never now() inside SQL.
type RootProfile struct {
	ProfileVersion string
	EndpointKind   string
	PrincipalKind  string
	PrincipalID    string
	ScopeKey       string
	CreatedAt      int64
}

// ValidateRootProfile enforces the closed vocabulary and the non-empty
// identity fields before any row is written or compared. The vocabulary rule
// is single-sourced in jobbatch.AdmissionStamp.Valid (the carrier-side gate);
// this wrapper adds only the store-local identity-length discipline.
func ValidateRootProfile(p RootProfile) error {
	stamp := jobbatch.AdmissionStamp{
		EndpointKind: p.EndpointKind, PrincipalKind: p.PrincipalKind,
		PrincipalID: p.PrincipalID, ScopeKey: p.ScopeKey,
		ProfileVersion: p.ProfileVersion, CreatedAt: p.CreatedAt,
	}
	if err := stamp.Valid(); err != nil {
		return fmt.Errorf("resume: profile: %w: %w", err, ErrValidation)
	}
	if err := validID("principal_id", p.PrincipalID, MaxIDBytes); err != nil {
		return err
	}
	if err := validID("scope_key", p.ScopeKey, MaxIDBytes); err != nil {
		return err
	}
	return nil
}

// RootProfileFromStamp converts a carrier's admission stamp into the store's
// typed root profile; a nil stamp stays nil (the historical unstamped path).
// No cycle: resume imports jobbatch, never the reverse.
func RootProfileFromStamp(stamp *jobbatch.AdmissionStamp) *RootProfile {
	if stamp == nil {
		return nil
	}
	return &RootProfile{
		ProfileVersion: stamp.ProfileVersion, EndpointKind: stamp.EndpointKind,
		PrincipalKind: stamp.PrincipalKind, PrincipalID: stamp.PrincipalID,
		ScopeKey: stamp.ScopeKey, CreatedAt: stamp.CreatedAt,
	}
}

// StampedEventSpecHash derives the input hash of one submitted event's spec
// under the stamp it carries: nil stamp is byte-identical to the historical
// unstamped rule. Reserve and probe sides MUST both derive through this.
func StampedEventSpecHash(spec jobbatch.Spec, stamp *jobbatch.AdmissionStamp) string {
	return StampedSpecHash(spec, RootProfileFromStamp(stamp))
}

// profileOf maps one stored row onto the typed value.
func profileOf(row db.BatchLocalQuestionProfile) RootProfile {
	return RootProfile{
		ProfileVersion: row.ProfileVersion, EndpointKind: row.EndpointKind,
		PrincipalKind: row.PrincipalKind, PrincipalID: row.PrincipalID,
		ScopeKey: row.ScopeKey, CreatedAt: row.CreatedAt,
	}
}

// ReadRootProfileTx reads the stored profile of one root inside the caller's
// transaction. found=false means no row exists; nothing is ever created.
func ReadRootProfileTx(ctx context.Context, q *db.Queries, rootID string) (RootProfile, bool, error) {
	if q == nil || rootID == "" {
		return RootProfile{}, false, fmt.Errorf("resume: root profile read: %w", ErrValidation)
	}
	row, err := q.BatchLocalQuestionProfileByRootID(ctx, rootID)
	if errors.Is(err, sql.ErrNoRows) {
		return RootProfile{}, false, nil
	}
	if err != nil {
		return RootProfile{}, false, fmt.Errorf("resume: root profile read: %w", err)
	}
	return profileOf(row), true, nil
}

// RecordRootProfileTx records the local-question profile of one REAL root
// inside the caller's transaction: the address must name an actual
// batch_nodes root row (node_id = root_id) and, when owner is non-empty,
// that root's owner must match. An identical existing row is a no-op
// success; any different stored row is a hard ErrConflict — the first
// committed winner is never overwritten. Absent row: inserted.
func RecordRootProfileTx(ctx context.Context, q *db.Queries, rootID, owner string, p RootProfile) error {
	if q == nil || rootID == "" {
		return fmt.Errorf("resume: root profile record: %w", ErrValidation)
	}
	if err := ValidateRootProfile(p); err != nil {
		return fmt.Errorf("resume: root profile record: %w", err)
	}
	n, err := q.CountBatchAdoptionRootNodes(ctx, rootID)
	if err != nil {
		return fmt.Errorf("resume: root profile membership: %w", err)
	}
	if n == 0 {
		return fmt.Errorf("resume: root %s is not a batch_nodes root row: %w", rootID, ErrAddressNotInTree)
	}
	if owner != "" {
		ident, err := q.GetBatchRootIdentity(ctx, rootID)
		if err != nil {
			return fmt.Errorf("resume: root profile owner: %w", err)
		}
		if ident.OwnerSessionID != owner {
			return fmt.Errorf("resume: root %s owned by %q not %q: %w",
				rootID, ident.OwnerSessionID, owner, ErrConflict)
		}
	}
	existing, found, err := ReadRootProfileTx(ctx, q, rootID)
	if err != nil {
		return fmt.Errorf("resume: root profile record: %w", err)
	}
	if found {
		if existing == p {
			return nil
		}
		return fmt.Errorf("resume: root %s already carries profile %+v: %w", rootID, existing, ErrConflict)
	}
	if err := q.BatchLocalQuestionProfileInsert(ctx, db.BatchLocalQuestionProfileInsertParams{
		RootID: rootID, ProfileVersion: p.ProfileVersion, EndpointKind: p.EndpointKind,
		PrincipalKind: p.PrincipalKind, PrincipalID: p.PrincipalID,
		ScopeKey: p.ScopeKey, CreatedAt: p.CreatedAt,
	}); err != nil {
		return fmt.Errorf("resume: root profile record: %w", err)
	}
	return nil
}

// RecordRootModeTx is the transactional core of RecordRootMode on a
// caller-supplied handle (the reservation adapter composes it).
func RecordRootModeTx(ctx context.Context, q *db.Queries, rootID string, mode RootMode, specHash string) error {
	if q == nil || rootID == "" || !validRootMode(string(mode)) {
		return fmt.Errorf("resume: root mode record: %w", ErrValidation)
	}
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
	if mode == ModeResumable {
		// From here on an older build would damage this store.
		if _, err := q.PdbBatchRawExec(ctx, migrater.FenceOlderWritersSQL); err != nil {
			return fmt.Errorf("resume: fence older writers: %w", err)
		}
	}
	return nil
}

// RootProfileMatches is the pure attach comparator. It checks BOTH
// directions across version, scope, endpoint kind, principal kind, principal
// id, root mode and spec hash: a stamped attach (stamp non-nil) requires a
// stored profile that equals it in every profile field AND a stored mode row
// equal to (mode, specHash); an unstamped attach (stamp zero-valued) against
// a stored profile, and a stamped attach against a missing profile or mode
// row, both refuse. A missing profile is never repaired here.
func RootProfileMatches(root *db.BatchResumeRoot, prof *db.BatchLocalQuestionProfile, mode RootMode, specHash string, stamp *RootProfile) bool {
	if stamp == nil {
		return prof == nil
	}
	if root == nil || prof == nil {
		return false
	}
	p := *stamp
	if RootMode(root.Mode) != mode || root.SpecHash != specHash {
		return false
	}
	return p.ProfileVersion == prof.ProfileVersion && p.ScopeKey == prof.ScopeKey &&
		p.EndpointKind == prof.EndpointKind && p.PrincipalKind == prof.PrincipalKind &&
		p.PrincipalID == prof.PrincipalID
}

// CheckRootProfileAttachTx is the attach-side read-and-compare inside the
// caller's transaction: it reads the mode row and the profile row and refuses
// via ErrConflict on any mismatch in either direction. It never writes, so a
// missing profile is never repaired on attach. Callers MUST short-circuit a
// nil stamp before calling (the no-stamp path issues zero SQL statements).
func CheckRootProfileAttachTx(ctx context.Context, q *db.Queries, rootID, specHash string, stamp *RootProfile) error {
	if q == nil || rootID == "" || stamp == nil {
		return fmt.Errorf("resume: root profile attach: %w", ErrValidation)
	}
	if err := ValidateRootProfile(*stamp); err != nil {
		return fmt.Errorf("resume: root profile attach: %w", err)
	}
	root, err := q.BatchResumeRootByRootID(ctx, rootID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("resume: root %s has no mode row: %w", rootID, ErrConflict)
		}
		return fmt.Errorf("resume: root profile attach: %w", err)
	}
	prof, err := q.BatchLocalQuestionProfileByRootID(ctx, rootID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("resume: root %s has no question profile: %w", rootID, ErrConflict)
		}
		return fmt.Errorf("resume: root profile attach: %w", err)
	}
	if !RootProfileMatches(&root, &prof, ModeResumable, specHash, stamp) {
		return fmt.Errorf("resume: root %s profile/mode does not match the admission stamp: %w", rootID, ErrConflict)
	}
	return nil
}

// ReserveRootProfileTx is the SINGLE transaction-bound admission adapter of
// the reservation path: stamp == nil short-circuits with ZERO SQL statements
// (byte-for-byte the pre-stamp behavior); with a stamp it records the root
// mode AND the profile in the caller's transaction, so any failure rolls the
// whole reservation back. Must be called only on a freshly inserted tree.
func ReserveRootProfileTx(ctx context.Context, q *db.Queries, rootID, owner, specHash string, stamp *RootProfile) error {
	if stamp == nil {
		return nil
	}
	if err := RecordRootModeTx(ctx, q, rootID, ModeResumable, specHash); err != nil {
		return fmt.Errorf("resume: reservation profile: %w", err)
	}
	if err := RecordRootProfileTx(ctx, q, rootID, owner, *stamp); err != nil {
		return fmt.Errorf("resume: reservation profile: %w", err)
	}
	return nil
}

// StampedSpecHash is THE canonical hash rule of a durable request: the
// SHA-256 of the canonical spec JSON when unstamped (byte-identical to the
// historical rule), and of a spec-plus-identity envelope when a stamp is
// carried. Only the IDENTITY fields take part: two stamps differing only in
// the writer-supplied CreatedAt hash identically, so a retry carrying a
// fresh commit timestamp still attaches to the same root. Both the reserve
// and the probe/replay sides MUST derive their input hash through this one
// function.
func StampedSpecHash(s jobbatch.Spec, stamp *RootProfile) string {
	var raw []byte
	if stamp == nil {
		raw, _ = json.Marshal(s)
	} else {
		raw, _ = json.Marshal(struct {
			Spec           jobbatch.Spec `json:"spec"`
			ProfileVersion string        `json:"profile_version"`
			EndpointKind   string        `json:"endpoint_kind"`
			PrincipalKind  string        `json:"principal_kind"`
			PrincipalID    string        `json:"principal_id"`
			ScopeKey       string        `json:"scope_key"`
		}{
			s, stamp.ProfileVersion, stamp.EndpointKind, stamp.PrincipalKind,
			stamp.PrincipalID, stamp.ScopeKey,
		})
	}
	if raw == nil {
		raw = []byte("unmarshalable")
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// LOCAL-Q C4 owner-process add-route inheritance (read-only): a local
// `batch add` under a durable local root inherits the root's stored
// admission profile instead of always translating with the route disabled.
// The decision reads the stored rows through this package's own primitives
// and NEVER writes, negotiates or repairs anything.

// AddRoute refusal reasons. THE single vocabulary of the add-route
// inheritance gate: every typed refusal carries exactly one of these
// stable strings.
const (
	AddRouteProfileMissing      = "profile_missing"
	AddRouteProfileUnsupported  = "profile_unsupported"
	AddRoutePrincipalMismatch   = "principal_mismatch"
	AddRouteScopeMismatch       = "scope_mismatch"
	AddRouteIdentityUnavailable = "identity_unavailable"
	AddRouteStoreUnavailable    = "store_unavailable"
)

// AddRouteRefusal is the typed refusal of the add-route inheritance gate: a
// stable reason from the vocabulary above plus the underlying cause.
type AddRouteRefusal struct {
	Reason string
	Cause  error
}

func (r *AddRouteRefusal) Error() string {
	if r == nil {
		return ""
	}
	if r.Cause != nil {
		return "add route " + r.Reason + ": " + r.Cause.Error()
	}
	return "add route " + r.Reason
}

func (r *AddRouteRefusal) Unwrap() error {
	if r == nil {
		return nil
	}
	return r.Cause
}

// CurrentProfile is the caller's live local-operator identity the stored
// profile must match before the route may be inherited.
type CurrentProfile struct {
	PrincipalKind string
	PrincipalID   string
	ScopeKey      string
}

// CurrentProfileFunc resolves the caller's live identity lazily: it runs only
// for a resumable root with a valid stored profile, so a legacy root never
// needs (or fails on) the local identity.
type CurrentProfileFunc func() (CurrentProfile, *AddRouteRefusal)

// InheritAddRoute decides whether an owner-process add under rootID may use
// the question route. A root with no durable row reads exactly like today:
// (false, nil) without ever resolving the identity. A resumable root inherits
// the route only when its stored profile is present, in the pinned v1
// vocabulary, and matches the current principal and scope; every other state
// is a typed refusal. The function issues reads only and never writes.
func InheritAddRoute(ctx context.Context, conn *sql.DB, rootID string, current CurrentProfileFunc) (bool, *AddRouteRefusal) {
	if conn == nil || rootID == "" {
		return false, &AddRouteRefusal{Reason: AddRouteStoreUnavailable}
	}
	mode, err := ReadRootMode(ctx, conn, rootID)
	if err != nil {
		if errors.Is(err, ErrUnknownRootMode) {
			return false, &AddRouteRefusal{Reason: AddRouteProfileUnsupported, Cause: err}
		}
		return false, &AddRouteRefusal{Reason: AddRouteStoreUnavailable, Cause: err}
	}
	if mode == ModePrivate {
		return false, nil
	}
	prof, found, err := ReadRootProfileTx(ctx, db.New(conn), rootID)
	if err != nil {
		return false, &AddRouteRefusal{Reason: AddRouteStoreUnavailable, Cause: err}
	}
	if !found {
		return false, &AddRouteRefusal{Reason: AddRouteProfileMissing}
	}
	if ValidateRootProfile(prof) != nil || prof.ProfileVersion != ProfileVersionV1 ||
		prof.EndpointKind != ProfileEndpointInvokingProcess || prof.PrincipalKind != ProfilePrincipalHuman {
		return false, &AddRouteRefusal{Reason: AddRouteProfileUnsupported}
	}
	cur, ref := current()
	if ref != nil {
		return false, ref
	}
	if prof.PrincipalID != cur.PrincipalID {
		return false, &AddRouteRefusal{Reason: AddRoutePrincipalMismatch}
	}
	if prof.ScopeKey != cur.ScopeKey {
		return false, &AddRouteRefusal{Reason: AddRouteScopeMismatch}
	}
	return true, nil
}

// ProbeTaskFallbackMatch is THE stamp-aware task-fallback probe match of the
// reservation hash rule (LOCAL-Q phase 2, dormant): it reconstructs the
// one-item TASK child of a live root exactly like the store's historical
// fallback (single TASK child of the root, fail-closed otherwise) and matches
// the probe hash against the reconstructed spec under the root's recorded
// admission state — unstamped rule when no profile row exists, stamped rule
// when one does. An unstamped probe of a stamped root therefore never
// attaches, and a stamped probe of a stamped root attaches to the same root.
func ProbeTaskFallbackMatch(ctx context.Context, q *db.Queries, rootID string, children []db.BatchNode, probeHash string) bool {
	if q == nil || rootID == "" {
		return false
	}
	var task *db.BatchNode
	for i := range children {
		n := children[i]
		if n.ParentID.Valid && n.ParentID.String == rootID && n.NodeID != rootID {
			if n.Kind != "task" || task != nil {
				return false
			}
			task = &children[i]
		}
	}
	if task == nil || !task.TaskKind.Valid || !task.TaskPayload.Valid {
		return false
	}
	spec := jobbatch.Spec{Task: &jobbatch.TaskSpec{
		Kind:    task.TaskKind.String,
		Group:   task.TaskGroup,
		Payload: json.RawMessage(task.TaskPayload.String),
		Timeout: time.Duration(task.TimeoutNs),
	}}
	prof, found, err := ReadRootProfileTx(ctx, q, rootID)
	if err != nil {
		return false
	}
	if found {
		return StampedSpecHash(spec, &prof) == probeHash
	}
	return StampedSpecHash(spec, nil) == probeHash
}
