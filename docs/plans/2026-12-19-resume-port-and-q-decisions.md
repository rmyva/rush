# Resume port and question-answer chain: decisions (2026-12-19)

Decisions taken for the resume port (PORT-C to PORT-F) and the question
chain (HTTP-Q, WEB-Q, SDK-Q) after the read-only cuts of 2026-12-19. They
bind the lane briefs that follow. Everything below stays dormant until its
enabling step; a decision can still be revised before that step.

## Resume port

1. **Handoff record.** A handed-off root is one `batch_adoptions` row
   `(root, epoch, claim_host_id = "portable-handoff", state = "claimed")`.
   No new table and no migration: every binary since the adoption fences
   honours an active adoption row, so an older binary never interrupts a
   handed-off root. `portable-handoff` is never a real host id (those are
   UUIDs), so the row always means "handed off, not yet taken". A writer
   version fence against older binaries is still required before RELEASE.
2. **Which roots are portable (revised 2026-12-22).** The root carries the
   root profile stamp (it was started as resumable), at least one live task
   leaf of its subtree is parked on a question with a quiesced, uncharged
   park image, and every other live task leaf is parked the same way or never
   started (state pending, no attempts, no token, no child session). A leaf
   that started and is not parked forbids the handoff. A running host also
   refuses while a never-started leaf could still start without an answer
   (only capacity holds it). After the answer the resuming host starts the
   never-started leaves by the ordinary rules: sequential order, `needs` and
   `if` are evaluated then. Anything else keeps the legacy behaviour on host
   loss (interrupt the live nodes).
3. **Question deadlines.** Deadlines stay wall-clock and keep running while
   a root is handed off. A question whose deadline passed is reported as
   `expired` on resume and the ordinary timeout policy applies. No pause.
   Reconciliation belongs to PORT-D.
4. **Expiry of an unclaimed handoff (revised 2026-12-22).** A root handed off
   and not taken for the ordinary retention period (7 days), counted from
   `batch_adoptions.updated_at`, is expired by the maintenance pass: deadlines
   are reconciled, then the driverless stop and projection run in one
   transaction fenced on the observed epoch and `updated_at`, so exactly one of
   a claim and the expiry wins. Nodes end `cancelled` with cause `stop` and
   outcome code `handoff_expired`; no paid turn is woken. An accepted, unused
   answer is never written off, so such a root stays until manual cleanup.
   `rush batch show` marks a root as handed off and unclaimed;
   `rush batch stop ROOT --remove` is the manual cleanup. PORT-D4.
5. **What blocks a handoff.** Only the root's own subtree: a node that is
   starting, running a non-parked step, cancelling, a live delegated child,
   or a pending control request. Other roots of the same owner session do
   not block it.
6. **Who resumes.** A process never resumes a root it handed off itself
   (host identity is process-wide), so `resume ROOT` runs in another process
   and probes the old host itself.
7. **Answer writers.** Writers of answers, joins and controls fence on
   question or control identity, not on root ownership. Route reassignment
   on claim belongs to the command port (PORT-E/F), not to PORT-C.

## Question chain

8. **One switch.** The REST routes and the web question form ride the same
   App option `app.WithBatchExactQuestions`; the enabling step turns all
   clients on together.
9. **App service.** HTTP-Q-B owns the one App-level exact-answer method; the
   WebSocket handler and the SDK call it, they do not re-implement it.
10. **SDK identity.** The host passes an explicit question scope (the owner
    session); the SDK never derives one from the OS user, a root or a node.
11. **SDK names.** `ListBatchQuestions`, `AnswerBatchQuestion`,
    `ResumeBatch` and the `BatchQuestion…` types, matching the REST client.
    The SDK has no switch, so each method's comment says it is a preview
    and may change until the enabling step.
12. **Forward control in the web.** Not in WEB-Q; forwarding stays a store
    and model capability until there is a need for a button.
13. **Browser tests.** WEB-Q lanes attach a local Playwright run as
    evidence; Playwright joins the full CI tier (`full=true`), not the
    affected tier.

## Enabling step (HTTP-Q-D)

14. **Exit codes.** The remote CLI adds 7 and 8 with the same meaning as
    the local batch commands (8 = park unavailable), so a script sees the
    same codes locally and remotely.
15. **OpenAPI.** Status 428 is documented on each route that can return it.
16. **Legacy text-only answer route.** Two steps: the enabling step keeps it
    working and adds a `Deprecation` header with a link to the exact route;
    RELEASE turns it into 428.
17. **Token identity.** A token acts as its hidden service session (as the
    served question list already does).
18. **Wording.** `saved, not delivered: the batch cannot be resumed (its
    process ended and it was not started as resumable)`.
