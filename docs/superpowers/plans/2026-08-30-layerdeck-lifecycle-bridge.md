# Layerdeck lifecycle bridge implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use `subagent-driven-development` task by task. Leave changes uncommitted.

**Goal:** Report honest, durable printer-observed lifecycle evidence to Layerdeck without coupling it to media delivery or calling slicer estimates measured mass.

**Architecture:** Optional Layerdeck config enables a fail-closed identity pipeline. The service snapshots the job filename, retrieves an unambiguous 3MF through a bounded file-backed FTPS path, requires the exact selected plate G-code, hashes it byte-for-byte with the Material oracle, and persists identity before terminal observation. A single serialized outbox worker delivers lifecycle reports independently from preview/video work.

## Global invariants

- MQTT messages are deltas; lifecycle decisions use merged state.
- Identity is `task_id`, falling back to `lan_task_id`; archive and selected plate must be unambiguous.
- `gcode_hash` equals Material's Python oracle: SHA-256 of every raw non-comment line, with a comment line defined by `;` after left trim. Never hash a prefix.
- Parse `engine` and version from the selected G-code. Canonical values are `bambu_studio`, `orca_slicer`, and `prusa_slicer`; align Material's Python producer with these names.
- Never report slicer estimates or AMS percentages as `actual_g`; lifecycle reports contain `consumptions: []`.
- Missing identity, remote outage, and outbox failure never fail capture/encoding/upload.
- Empty `LAYERDECK_API_URL` disables the feature; a configured URL requires token and validates optional printer UUID.
- Cross-platform release builds remain valid. Run through Devbox. Do not commit.

## Task 1: Add optional configuration and deterministic seams

**Files:** `internal/config`, `.env.example`, `internal/service/service.go`, service tests.

- [ ] Add URL/token/printer ID plus bounded archive-size, G-code-size, request-timeout, and shutdown-timeout settings with safe defaults.
- [ ] Add injected clock, artifact fetcher, and report sink interfaces at their consumers. Keep `service.go` as the sole composition point required by `AGENTS.md`.
- [ ] Define disabled/configured validation and preflight text without probing the remote service.
- [ ] Fetch artifacts whenever preview or Layerdeck needs them, independent of `INTRO_HOLD`; snapshot `gcode_file` before asynchronous work.
- [ ] Coordinate fetch/persistence/finalization. Retry missing identity while the same job is active, including resumed sessions.
- [ ] Test disabled mode, invalid config, zero intro hold, stable filename snapshot, retry, and shutdown coordination.

## Task 2: Extract a trustworthy, bounded artifact identity

**Files:** `internal/ftps`, `internal/preview`, `internal/session`, `internal/service`, matching tests.

- [ ] Add file-backed or explicitly size-limited FTPS retrieval; remove unbounded whole-3MF `io.ReadAll` from the identity path.
- [ ] Require exactly one archive match for the snapshotted job and exact `Metadata/plate_N.gcode` from a successfully parsed plate number. No first-archive, plate-1, or other-plate fallback is allowed for Layerdeck identity.
- [ ] Read/hash the complete selected G-code within an explicit bound using a streaming implementation, not `bufio.Scanner`. Reject oversize/truncation; preview truncation or absence remains independent from hash success.
- [ ] Return preview plus `GCodeHash`, `PlateName`, `Engine`, and slicer version. Persist nullable identity fields and `StartObserved` in `state.json`; old states decode safely.
- [ ] Preserve true `StartObserved` across restarts. A session first created from RUNNING/PAUSE is recoverable but false; a live transition into a new job sets true.
- [ ] Use a recorded real multi-plate 3MF and a Python-generated expected digest as prerequisites. Until supplied, keep the real-fixture oracle test skipped and add synthetic ZIP unit tests that do not masquerade as recorded evidence.
- [ ] Test ambiguous/missing archive, malformed `gcode_file`, exact plate, missing plate, CRLF/no-final-newline/long lines, oversize/truncation, engine mapping, old state decode, and identity persistence.

## Task 3: Add the durable client and one serialized outbox worker

**Files:** new `internal/layerdeck` client/outbox/worker files and tests; service composition.

- [ ] Define the Material report DTO including engine, source, hash, plate, optional printer/timestamps/result/failure layer, terminal state, and a present empty consumptions array.
- [ ] Send bearer-authenticated JSON with a per-request deadline. Treat 200/201 as success without requiring a response body, 429/5xx as retryable, and other 4xx as terminal after bounded response-body capture.
- [ ] Atomically write private JSON envelopes using Windows-safe collision-resistant names. Preserve bounded terminal failure metadata in the envelope.
- [ ] Keep pending and parked entries outside the existing `failed/` media tree so session TTL cleanup cannot delete them.
- [ ] Run exactly one single-flight worker: deterministic oldest-first drain, bounded exponential retry while work remains, wake after enqueue/startup, no overlapping deliveries, and bounded shutdown.
- [ ] Test auth/URL/exact JSON, timeouts, empty success body, retry classification, modes, replay, corrupt/terminal parking, ordering, concurrent wakeups, continued retry without a new print, and shutdown bounds.

## Task 4: Emit only observed terminal lifecycles

**Files:** `internal/service`, preflight, `README.md`, tests.

- [ ] Capture `ended_at` synchronously when merged state observes a terminal transition, before drain/delay/encoding. Record the merged terminal layer for failed reports.
- [ ] Map observed `FINISH` to completed/success and `FAILED` to failed. Map `IDLE` to cancelled only after a continuously observed active transition; after an MQTT gap the outcome is unknown and no report is sent.
- [ ] Do not report startup-stale sessions or jobs replaced without an observed terminal state. Do not relabel either as FINISH.
- [ ] Enqueue before short-recording discard and independently of media finalization. Skip only the Layerdeck report when complete identity is absent and log that reason once.
- [ ] Verify reports from PAUSE-first recovery omit `started_at`; sessions whose start was truly observed retain it across restart.
- [ ] Document lifecycle-only semantics, empty consumptions, retry/parking, missing/ambiguous 3MF behavior, and canonical engine names.
- [ ] Run `devbox run -- task ci`, `devbox run -- task dist VERSION=0.0.0-test`, and `git diff --check`.

## External prerequisite

The real multi-plate archive required for cross-language evidence is not present in either repository. Implementation may complete with synthetic unit coverage, but the recorded-fixture oracle remains explicitly skipped until a real Bambu Studio or OrcaSlicer archive is supplied.
