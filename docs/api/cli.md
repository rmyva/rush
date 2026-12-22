# Remote API CLI

## Local verification

`rush verify guards [path] [--json]` runs the existing seven repository guards. `rush verify tree <directory> [--json]` reports directory capacity without running that suite.

Tree inventory uses only `git ls-files` index membership; counts are based on those tracked paths, while line counts read current working-tree bytes. Untracked files are excluded and require headroom if later tracked. The tree command reports direct non-generated source/file counts, child code directories, both directory ratchets (held debt, growth or cleanup), remaining slots, and per-file line counts with an 880-line planning margin. Directory exclusions (`testdata`, `node_modules`, `dist`) apply to capacity metrics, not file line counts. Missing targets, tracked files or malformed allowance inputs are errors; it does not walk directories, stage files or edit ratchets.

`rush api` talks to a Rush server started with `rush serve`. It never opens the local database, never creates `.rush/` and has no `--token` flag: credentials come from a profile (`--token-env`, `--token-file`, `--token-stdin`). Any argument or flag value that looks like a token is refused with exit 2 and the advice to rotate it; the value is never echoed. Local `rush batch add` is separate from `rush api`: it resolves a root or nested batch-parent target using the local batch store and can append only in the owner process; it is not a remote API operation.

Quick start:

```sh
rush api remote add staging --url https://rush.example --token-stdin --default
rush api sessions create --title review --json
rush api run SESSION "Review the change" --stream
rush api events SESSION --after 17 --follow --json
rush api permissions allow PERMISSION_ID
```

## Local `rush result --check-capture`

`rush result <full-session-id> --check-capture <attempt.out> [--json]` strictly reads the supplied regular capture file once and validates its report/session binding. The session argument is an ID, never a path or prefix. The shared session mirror is compared only for diagnosis (`equal`, `different`, `absent`, or `unreadable`); it never supplies text. Output includes `report`, `capture`, `mirror`, and `freshness=unverified`: arbitrary matching bytes cannot prove freshness or latest invocation. Executor `final_text`, exit reason, error, warnings, review and verbatim verdict are independent. A blank executor answer or `awaiting_answer` pause has no usable report and exits 1; readable matching reports exit 0, invalid arguments exit 2. This classifies capture readability, not run success or review outcome. Legacy `rush result` forms, including `--json` without this flag, retain their existing behavior.

## Global flags

These apply to every `rush api` command.

- `--remote`: profile name; falls back to `RUSH_REMOTE`, then the default profile. A name that looks like a token is refused.
- `--ca`: CA certificate file for this call (overrides the profile).
- `--pin`: TLS pin for this call.
- `--client-cert`: client certificate for this call.
- `--client-key`: client key for this call.
- `--allow-cleartext`: allow plain HTTP to a non-loopback host for this call.
- `--insecure-skip-verify`: skip certificate verification; loopback URLs only, warns on stderr every time, never stored.
- `--json`: machine output: one object per line for lists and streams, one object otherwise.
- `--quiet`: suppress non-error output.
- `--timeout`: bound the WHOLE command (default 60s for simple requests, none for run, events and wait); exit 5 on expiry.

## Exit codes

- `0`: success.
- `1`: failed or cancelled run, network, TLS or server error.
- `2`: usage or configuration error (including no remote selected and token-shaped input).
- `3`: authentication or scope refused.
- `4`: not found.
- `5`: timeout.
- `6`: run paused for a human decision.
- `7`: `batch answer` only: the question is stale or conflicting.
- `8`: `batch answer` only: the server cannot take the answer.
- `130`: interrupted (Ctrl+C). For `run` the remote run is cancelled best effort first.

## Commands

### rush api remote

Manage global remote profiles (stored in the user-global config, never in a project).

### rush api remote add

Add a profile. Exactly one credential source is required.

- `--url`: API base URL (`https://`, or `http://` to a loopback host).
- `--token-env`: name of the environment variable holding the token (read at every use).
- `--token-file`: absolute or home-relative token file (permissions are checked; on Windows it must sit under the user profile).
- `--token-stdin`: read the token from a hidden prompt or one line of stdin; it is validated against the token format and stored in a protected file.
- `--ca`: CA certificate file to trust.
- `--pin`: TLS pin: `sha256//BASE64` (public key) or `cert-sha256:HEX`.
- `--client-cert`: client certificate for mTLS.
- `--client-key`: client key for mTLS.
- `--allow-cleartext`: allow plain HTTP to a non-loopback host.
- `--default`: make this the default profile.
- `--replace`: replace an existing profile.

### rush api remote list

List profiles (`--json`: one object per line). The credential column shows the source, never the token.

### rush api remote show

Show one profile; the credential source only.

### rush api remote rm

Remove a profile and its managed token file.

### rush api remote test

`GET /health` and `GET /version` through the full client; prints the server version, the TLS mode and whether a pin is configured.

### rush api sessions

Session commands.

### rush api sessions list

List sessions (table, or `--json` one object per line).

- `--after`: return items after this cursor.
- `--limit`: page size (1-10000).
- `--all`: follow pagination up to the hard cap of 10000 items.

### rush api sessions get

Show one session.

### rush api sessions create

Create a session.

- `--title`: session title.

### rush api sessions fork

Fork a session.

- `--title`: title of the fork.

### rush api sessions delete

Delete a session (`--quiet` prints nothing).

### rush api messages

List the messages of a session.

- `--after`: return items after this cursor.
- `--limit`: page size (1-10000).
- `--all`: follow pagination up to the hard cap of 10000 items.

### rush api models

List the models the remote offers.

### rush api openapi

Print the raw OpenAPI document to stdout.

### rush api raw

Send a request to a path relative to `/api/v1`; the response body goes to stdout and `HTTP <status>` to stderr.

- `--data`: request body file, or `-` for stdin.

### rush api run

Create a run in a session. By default it waits and prints the final answer text. Exit 6 when the run pauses for a human: stderr names the pending permission and the exact `rush api permissions allow ID` command.

- `--role`: role for the run.
- `--model`: model override for the run.
- `--no-wait`: return without waiting — prints only the run id, or the accepted run object as JSON with `--json`.
- `--stream`: print events as they arrive; ends on the run's terminal state with the same exit codes.

### rush api task

Submit one prompt as a one-item batch (`POST /tasks`) and wait for its output by default. This is the work route of batch-bound tokens (`rush tokens create --batch`). Ctrl+C stops the remote batch and exits 130. Exit 6 when a node is held on a question: stderr names the node, the question and the exact `rush api batch answer` command; answer it and wait again with `rush api batch wait`.

- `--resume`: continue this child session of your own batches (a session of another token, an unrelated session or a missing one is refused).
- `--task-timeout`: per-task time limit; 0 takes the server default, which is also the ceiling.
- `--no-wait`: return as soon as the task is accepted; plain mode prints the batch root id only, `--json` prints the accepted object (`root_id`, `state`, optional `replayed`).

### rush api batch

Batch commands.

### rush api batch run

Read a batch spec (JSON, the external schema of `rush batch run`) from a file, or from standard input when the file is omitted or `-`, submit it through `POST /batches` and wait for it by default. Ctrl+C stops the remote batch and exits 130. Exit 1 when the root ends in a state other than completed (stderr lists the failed nodes); exit 6 when a node is held on a question.

- `--no-wait`: return as soon as the batch is accepted; plain mode prints the batch root id only, `--json` prints the accepted object (`root_id`, `state`, optional `replayed`).

### rush api batch show

Print the batch state and its nodes (id, kind, state, tool, child session, `awaiting_answer`). `--json` prints the batch object.

### rush api batch wait

Poll a batch until it is terminal and print the task output. The same exit codes as `rush api batch run`. Ctrl+C stops waiting; the remote batch keeps running.

### rush api batch stop

Ask the server to stop the whole batch, or one node of it. The stop is queued and acknowledged with `stop queued`; poll with `rush api batch show`. Exit 1 when the batch is no longer running in a live process.

### rush api batch output

Print the output of every task node of a batch, or of one node. The wire response and `--json` carry the output text unchanged for `output_status: available` (as a JSON string, so trailing newlines survive; bytes that are not valid UTF-8 are replaced); the plain text form is not byte-for-byte: with several task nodes each output gets an `== node ==` header line, trailing newlines are trimmed and one newline is written (a known-empty available output prints nothing for a single node; with several nodes only its header line appears). Expired, unavailable, not-started and running nodes are distinct stderr notices and do not fail the command; `--json` includes `output_status`.

### rush api batch answer

Answer the question a node is held on. The answer continues the node's existing execution rather than starting another one. Exit 2 when a stored question is answered without its identity (the server's `428`), exit 4 when the batch or node is unknown, exit 1 when the node has no current question, exit 7 when the question is stale or conflicting (including one that cannot be answered now), exit 8 when the server cannot take the answer (`503`).

Plain output is `answered NODE` once the node has consumed the answer, otherwise it says that the answer is saved and not delivered. `--json` prints `node_id`, the server's `delivered` and, when the answer can never be delivered, `detail`; that case is exit 8.

- `--token`, `--sequence`, `--route-revision`: the identity of one question, as `rush api batch show ROOT --json` reports it on the node. Give all three (the answer goes to exactly that question, so a late answer cannot reach a newer one of the same node); a question the server stores is refused without them. Give none only for a question that shows no identity (one asked by a sub-agent of a task, held in the running turn). A partial set is exit 2.

### rush api runs

Run commands.

### rush api runs get

Show a run.

### rush api runs wait

Wait for a run to finish or pause (bounded by the global `--timeout`).

### rush api runs cancel

Request cancellation of a run.

### rush api cancel

Short form of `runs cancel RUN`.

### rush api events

Replay and follow the session event stream (SSE with `Last-Event-ID` resume and reconnect). Without `--follow` it exits after the replay has been idle for `--idle`.

- `--after`: resume after this numeric event id.
- `--follow`: keep streaming until Ctrl+C (exit 130).
- `--idle`: idle window that ends a non-follow replay (default 1s). The server marks no end of replay, so a very slow link may be cut short.

### rush api inject

Add text to the active run of a session.

### rush api permissions

Permission requests of runs.

### rush api permissions list

List pending requests.

- `--session`: filter by session id.

### rush api permissions allow

Allow one request once (`allow_session` is not offered).

### rush api permissions deny

Deny one request.

### rush batch run

Local command (not a remote API operation): run a batch spec file or stdin in this process and wait for it. The JSON result is `{root_id, owner_session_id, state, leaves}`; each task leaf carries `node_id`, `state`, `code`, `summary`, `output`, `output_status`, and optional `details`. `output_status` is always present in JSON: `available` when the leaf's output was read (including a successful read of zero bytes), `not_started` when the leaf never ran (e.g. a sequential stop skip), or `expired` when a released leaf's cached output is gone. Text output keeps the legacy `node state code=… summary=… output=…` line and appends ` output_status=<value>` only for `not_started` and `expired` (whose output is always empty). Task leaves may declare P1 logic — an author `id`, a nonempty `needs` array of sibling ids and an `if` predicate string; an unmet predicate leaves the leaf `skipped`. A leaf with `continue_on_error: true` whose ordinary failure was covered is `completed` with `outcome_state: "failed"` and `tolerated: true`. A leaf with `timeout: "45s"` whose attempt ran that long is `timed_out`. In a durable batch an `agent` leaf may declare `exports_answer: true`, and a sibling that needs it may test `answers.<id>` in `if` ([batch spec formats](../batch-spec-formats.md)); an unattended run refuses it with `no_answer_route`. A leaf with an `id` under a parallel batch may declare `matrix` (and `matrix_bind` for `view.limit`): it runs once per combination, and `needs` on the `id` waits for all of them. This command belongs to the local batch CLI; it is documented here only as a cross-reference and is not served by `rush api`. The served intake (`rush api batch run` / `POST /batches`) does not yet accept `id`/`needs`/`if` and refuses them. A paused durable root can be stopped only when its started leaves have confirmed parked state; otherwise stop refuses rather than risk terminating a live process. After successful resume, the finished root is eligible for `rush batch stop <root-id> --remove`.

### rush batch validate

Local command (not a remote API operation): check a complete batch spec (JSON or Ktav, a positional FILE or `-` for stdin — `-f FILE` also works — with `--json` for structured output) offline — encoding, schema shape, task-leaf presence, P1 logic members, the batch `mode`/`notify`/`on_fail` fields and the sibling dependency graph — by applying the spec to an in-memory engine as a Submit event: the same structural admission as `rush batch run`/`add`, with typed diagnostics (`code`, field `path`). It never creates an App, batch database, provider binding, permission prompt or reservation, and it never attests authority: a valid result means only "structure valid; runtime admission not checked"; run and add still perform their full authenticated checks, and a standalone validate cannot certify an Add fragment against an unseen parent. See [batch spec formats](../batch-spec-formats.md) for the accepted members.

## Settings lock

`rush lock <password>` protects the chosen scope's configuration; if the password itself is spelled like a machine subcommand (`run` or `list`), separate it with `--` (`rush lock --yes -- run`; drop `--yes` on a terminal).
