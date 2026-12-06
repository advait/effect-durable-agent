# effect-durable-agent — Current Implementation

Status: current
Runtime: EDAGiaAgent
Last reviewed: 2026-07-15

This is the agent-facing implementation guide for EDA. It should describe what the runtime **does today**. Product-specific UI and subagent proposals belong in the downstream-consumer documents under `docs/` listed at the end.

If a claim in this document is not backed by code in this package, move it to the specific
future-state proposal that owns it or delete it.

---

## 1. One-page mental model

EDA is an Effect-native agent harness modeled as one durable state machine per session.

```text
mutating input
  -> durable command/app events
  -> pure reducers
  -> live client stream
  -> Effect workflows for model/tool/sink work
  -> deterministic replay/recovery from the durable log
```

The core idea is simple:

- **Durable events are facts.** They are persisted, sequenced, replayable, and are the crash/recovery source of truth.
- **Reducers derive state.** Framework state and app state are pure folds over the same ordered event stream.
- **`SessionState` is the live-process authority.** Every durable append, durable fold, ephemeral position allocation, active-execution mutation, and live publish flows through it.
- **Effect owns execution.** Model streams, tools, sinks, interruption, scopes, retries, finalizers, and observability are Effect workflows, not detached promises.
- **The host is pluggable.** The current production host is Cloudflare Durable Objects with Durable Object SQLite, WebSockets, alarms, and RPC, but the core runtime depends on small service boundaries.

EDA exists because callback-first agent loops do not define the hard boundaries: command admission, event ordering, reconnect, multi-client sync, stop semantics, tool lifecycle, durable side effects, and crash recovery. EDA makes those boundaries first-class.

---

## 2. Current package/API grounding

The implementation is grounded in the versions installed by this workspace. Check the root and
package manifests plus local `node_modules` before changing API-shaped docs.

| Package | Version | Current role |
| --- | --- | --- |
| `effect` | `~4.1.2` | Core Effect modules and `effect/ai`. |
| `@effect/ai-openai` | `~4.1.2` | OpenAI provider adapter. |
| `@effect/ai-anthropic` | `~4.1.2` | Anthropic provider adapter (optional peer). |

The Google Gemini adapter (`effect-durable-agent-cloudflare/google`) is EDA's own, built on
`effect/ai/LanguageModel.make`, because Effect has no v4 Google provider package.

Important version facts:

- Services use `Context.Service<Self, Shape>()("key")`, not newer `ServiceMap.Service` examples.
- Effect AI is imported from `effect/ai`; there is no separate local `@effect/ai` package.
- EDA exposes model tools through upstream `Tool` / `Toolkit` values and calls `LanguageModel.streamText(..., { disableToolCallResolution: true })` so the harness owns tool lifecycle.
- Newly minted lifecycle ids are UUIDv7; session ids also accept UUIDv4 for migrated callers.

---

## 3. Runtime map

```text
Host route / RPC / WebSocket
        |
        v
Host adapter (`effect-durable-agent-cloudflare` or `effect-durable-agent-celld`)
        |
        v
ManagedRuntime<Effect services> for one session
        |
        +--> EDARuntime public facade
        |
        +--> SessionState  <---- all writes, active execution, recovery
        |       |
        |       +--> EDASessionStore      durable event log + checkpoints
        |       +--> LiveEventBus         live fanout + active-turn ephemeral replay
        |       +--> command-control loop run/turn scheduling
        |
        +--> TurnRunner / InferenceRunner / ToolExecutor
        |
        +--> EDAReducerRegistry / EDASinkRegistry
```

### Important files

| Area | Files |
| --- | --- |
| Public runtime | `packages/effect-durable-agent/src/services/runtime.ts`, `packages/effect-durable-agent/src/services/runtime-layer.ts` |
| Durable store port + Cloudflare/celld implementation | `packages/effect-durable-agent/src/services/session-store.ts`, `packages/effect-durable-agent-cloudflare/src/durable-object-storage.ts`, `packages/effect-durable-agent-cloudflare/src/durable-object-store.ts` |
| Session authority | `packages/effect-durable-agent/src/services/session-state.ts` |
| Query/read APIs | `packages/effect-durable-agent/src/services/session-query.ts` |
| Live stream/WebSocket | `packages/effect-durable-agent/src/services/live-event-bus.ts`, `packages/effect-durable-agent/src/services/session-event-observer.ts`, `packages/effect-durable-agent/src/websocket/`, `packages/effect-durable-agent-cloudflare/src/websocket/` |
| Pure reducers/policies | `packages/effect-durable-agent/src/domain/reduced-state.ts`, `packages/effect-durable-agent/src/domain/command-queues.ts`, `packages/effect-durable-agent/src/domain/dispatch-policy.ts`, `packages/effect-durable-agent/src/domain/run-continuation-policy.ts`, `packages/effect-durable-agent/src/domain/inference-state.ts` |
| Model/turn/tool execution | `packages/effect-durable-agent/src/services/turn-runner.ts`, `packages/effect-durable-agent/src/services/inference-runner.ts`, `packages/effect-durable-agent/src/services/tool-executor.ts`, `packages/effect-durable-agent/src/services/tool-registry.ts` |
| Extension points | `packages/effect-durable-agent/src/services/reducer-registry.ts`, `packages/effect-durable-agent/src/services/sink-registry.ts` |
| Compaction | `packages/effect-durable-agent/src/services/compaction.ts`, `packages/effect-durable-agent/src/domain/context-projection.ts` |
| Cloudflare/celld host adapters | `packages/effect-durable-agent-cloudflare/src/durable-object.ts`, `packages/effect-durable-agent-cloudflare/src/session-controller.ts`, `packages/effect-durable-agent-cloudflare/src/runtime/`, `packages/effect-durable-agent-cloudflare/src/websocket/` |
| Examples | `examples/` |

---

## 4. Current terms

- **Session** — one durable agent conversation. Current production host stores one session per Durable Object.
- **Command** — mutating user/control input. Current commands include
  `SubmitMessage`, `CancelPendingMessage`, `PromotePendingMessage`, and
  `StopTurn`; `ResumePendingMessages` is framework-internal recovery work.
- **Run** — lifecycle started by a command. At most one active run per session.
- **Turn** — one scheduler unit inside a run. At most one active turn per active run.
- **Inference** — one concrete model stream execution inside a turn. In the happy path there is one inference per turn. Tool continuation, rejected-tool feedback, or later scheduler policy creates later turns rather than nesting multiple model calls under one turn.
- **Tool call** — one model-requested framework-owned tool invocation with durable lifecycle events.
- **Durable event** — persisted event with monotonic per-session `seq` and replay semantics.
- **Ephemeral event** — live-only event positioned against the latest durable head but not persisted.
- **Reducer** — pure fold over durable events. Framework and app reducers share the same log.
- **Sink** — app integration worker over durable or ephemeral events. Durable sinks have durable checkpoints and at-least-once semantics.
- **Host** — adapter that supplies ingress, storage, sockets, clock/id services, scheduler/keep-alive hooks, and provider bindings.

---

## 5. Non-negotiable invariants

These are the current implementation rules worth preserving during edits:

1. **Durable commit before live publish.** A durable event is never published live until `EDASessionStore.append` succeeds.
2. **`SessionState` is the write authority.** No runtime component writes durable events, publishes ephemerals, mutates active execution, or allocates live positions outside `SessionState` / `SessionEventSink` paths.
3. **One active run and one active turn.** This is derived from durable reduced state and enforced by `SessionState` active execution.
4. **`seq` is the only persisted ordering clock.** Durable events are `(seq, 0)`; ephemerals are `(anchorSeq, subSeq)` and live-only.
5. **Pure decisions stay pure.** Reducers, dispatch policy, run continuation policy, and inference-state transitions do not read clocks, refs, stores, services, sockets, or model streams.
6. **Effect owns resources and interruption.** Runners, tools, subscribers, sinks, and finalizers are scoped workflows.
7. **Started boundaries must terminalize.** In a live process, abnormal exits commit matching failure/interruption/cancellation terminals. Host eviction is repaired by recovery.
8. **No lifecycle events from app code.** Applications emit app events and tool results; framework lifecycle boundaries remain framework-owned. `submit` and decider drafts enforce it: a framework event other than `SessionConfigured`, `SystemMessageCommitted` or `AssistantMessageImported` is refused (§8).
9. **Durable store transactions do not suspend.** The Cloudflare SQLite append kernel is synchronous and contains no external I/O.
10. **Reducer checkpoints are caches.** Missing/stale checkpoints are repaired by replaying durable events after the checkpoint cursor.
11. **Prompt prefixes are immutable outside compaction.** After model-facing context has been sent, later turns append rather than rewrite it. Compaction creates a new context version.

---

## 6. Public runtime surface

`EDARuntime` is the host-facing facade for one session runtime.

Current methods:

- `submit(command)` — admit one command and return the committed `CommandAdmitted` event.
- `submit(items)` — commit an ordered durable batch of commands and/or app durable events.
- `decide(decider, input)` — run a registered decider: read the committed state and append its
  decision as one step (§13 "Deciders").
- `submitAndBlock(command)` — admit a command and wait for its terminal command event.
- `blockOnCommand(commandId, afterSeq?)` — wait for `CommandCompleted | CommandFailed | CommandCancelled`.
- `snapshot()` — read current framework/app reducer snapshot (`{ state, reducerStates }`).
  `state.messages` is the model's working set: `ContextRebased` prunes messages that left context
  before its cursor and keeps every message no turn has consumed, so it is not history.
  Hosts read user-visible history from the transcript (`readTranscriptWindow`, transcript sockets).
- `eventsAfter(afterSeq)` — return a reconnect-safe stream combining durable backfill, same-process active-turn ephemeral replay, buffered live prefix, and future live events.

Normal long-running ingress should prefer `submit` then observe the event stream rather than blocking a request for model completion.

---

## 7. Commands and scheduling

### Run-start resolution

`SessionState` resolves `RunScheduler` before starting each new run: an initial or
queued submit, an interrupt replacement, pending-message resumption, or a startup
recovery replacement. Steering into an active run, subsequent turns of that run,
stop/cancel/promote controls, and empty resumption commands do not resolve it.

The pure dispatch and recovery policies select eligible work from canonical
reduced state. `RunScheduler.resolve` receives existing session and command IDs
and returns `Local` or `Deferred` promptly, without outbound delivery. Domain
policy owns eligibility and invalidation; `SessionState` sequences persistence,
ID allocation, delivery, trusted grants, and execution.

All builders default to `RunScheduler.Immediate`, preserving existing event and
ID allocation. Applications can supply `runSchedulerLayer` through the core,
Cloudflare, or celld runtime options. Deferred execution first commits one
`RunSchedulingRequested` reservation, delivers it outside the control loop, and
records `RunSchedulingDelivered` only after a successful durable handoff. A host
wakeup retries failures. Waiting for permission holds no active-work lease.

`GrantRun` uses a separate trusted API, excluded from ordinary `EDACommand`
ingress. A current eligible grant and `RunStarted` commit atomically. Stop,
interrupt, and selected-message cancellation invalidate requests; stale grants
cannot revive them. The next drain or grant retires a reservation no grant can
ever satisfy, so it cannot hold the next-run slot from later messages. Dispatch,
grant, cancellation and recovery select a run's inputs through one function, in
which a paused message is an input only of the `ResumePendingMessages` that names it. Waiting survives restart with the same request ID, while a
replacement for a run that already started needs a fresh decision and request.
See [durable run authorization](run-scheduling.md) for the complete contract,
host obligations, and checkpoint compatibility.

### Commands

`SubmitMessage` fields:

- optional framework `commandId` (normal callers omit it; EDA mints UUIDv7)
- optional caller-owned `idempotencyKey`
- `disposition: "queue" | "steer" | "interrupt"`
- `content` aligned to Effect AI user message content (`TextPart | FilePart`, or string shorthand)

`StopTurn` fields:

- optional framework `commandId`
- optional caller-owned `idempotencyKey`

### Command dispositions

- **`queue`** — message starts a run when idle or waits as a durable pending
  message. Explicit stop/interrupt pauses remaining queued work.
- **`steer`** — message starts a run when idle or joins the active run at its
  next turn boundary. All eligible steers at that boundary are consumed in FIFO
  order in one continuation turn.
- **`interrupt`** — closes the active turn/run and starts replacement work from the interrupting message.

### Ingress flow

```text
host decodes command
  -> EDARuntime.submit
  -> SessionState.admitCommand
  -> mint commandId / dedupe by idempotencyKey
  -> CommandAdmitted durable event
  -> store assigns seq
  -> SessionState folds ReducedState + app reducers
  -> LiveEventBus publishes (seq, 0)
  -> command-control loop drains runnable durable work
```

The ingress signal is only a wakeup. The durable event log and authoritative in-memory reduced state decide what runs.

### Control loop ownership

`SessionState` owns the command-control loop. It starts commands, creates run/turn scopes, applies stop/steer/interrupt policy, observes active turn fibers, and terminalizes runs/commands. It does not hand state-dependent mutation to callers after `snapshot()`; decisions that mutate state happen inside the serialized session boundary. Applications get the same boundary through deciders (§13): `decide` reads the fold of the log and appends under the admission and append gates `submit` takes.

Current routing highlights:

- `SubmitMessage{queue|steer}` atomically admits the command and
  `UserMessageSubmitted`, making the pending message immediately renderable.
- Idle `SubmitMessage` starts a run and consumes that admitted message through
  `TurnStarted.inputMessageIds`.
- Idle/stale `StopTurn` commits `CommandStarted` then `CommandCancelled { reason: "no active turn" }`.
- Active `SubmitMessage{queue}` remains pending until the active run completes or is interrupted.
- Active `SubmitMessage{steer}` remains pending until the next turn boundary;
  it never mutates an in-flight provider request.
- Active `SubmitMessage{interrupt}` closes and terminalizes the active run,
  pauses remaining pending messages, then starts the replacement message.
- Active `StopTurn` commits `StopTurnRequested`, interrupts the active scope, then commits stop/run/command terminal events.
- Completed turn + pending steers consumes the entire eligible steer batch in
  another turn in the same run; otherwise the run and active command complete.

---

## 8. Event model

### Position

```ts
type Position = { seq: number; subSeq: number }
```

- Durable event: `(seq, 0)` where `seq` is a per-session monotonic durable ordinal.
- Ephemeral event: `(anchorSeq, subSeq >= 1)` where `anchorSeq` is the latest authoritative durable head in the live process.
- Reconnect resumes by durable `seq` only. `subSeq` is not persisted and has no meaning after process loss.

### Envelope

All events share an envelope:

```ts
type EventEnvelope = {
  namespace: EventNamespace
  type: EventType
  schemaVersion: number
  durability: "durable" | "ephemeral"
  eventId: EventId
  sessionId: SessionId
  createdAtMs: number
  payload: unknown
}
```

`EventFactory` is the framework construction path: it attaches session identity, mints `eventId`, and stamps `createdAtMs`. Framework-owned decoding routes by `(namespace, type, schemaVersion)`. Current framework schemas are `schemaVersion = 1`.

Durable events (`DurableEventEnvelope`, which every framework durable schema spreads) also carry an
optional `dedupeKey: EventDedupeKey`, a 1-512 character string. It is an app-owned natural key for
one occurrence of a fact, such as a webhook delivery id or a Salesforce entry id. A session log
holds at most one event per `(namespace, type, dedupeKey)`; see the append rule in §9. Ephemeral
events never carry it, and reducers never read it.

Choose the key so it names one occurrence:

- The type is part of the scope, so two different facts derived from one natural key (a form
  submission and the handoff it requests) can share the key and both land.
- A fact that can happen again for the same subject needs what distinguishes the occurrences in
  the key: an outcome tag, a due time for a recurring timer, an attempt. Otherwise the second
  occurrence collapses into the first.

### Current durable framework events

- Command: `CommandAdmitted`, `CommandStarted`, `CommandCompleted`, `CommandFailed`, `CommandCancelled`
- Message/context: `SystemMessageCommitted`, `UserMessageSubmitted`,
  `UserMessagePromoted`, `UserMessageCancelled`, `PendingMessagesPaused`,
  `UserMessageCommitted`, `AssistantMessageCommitted`,
  `AssistantPartialCommitted`. Legacy steering events remain replay-compatible.
- Run: `RunStarted`, `RunCompleted`, `RunFailed`; legacy replay also accepts deprecated `RunInterrupted`
- Turn: `TurnStarted`, `TurnCompleted`, `TurnFailed`; legacy replay also accepts deprecated `TurnStopped`
- Inference: `InferenceStarted`, `InferenceCompleted`, `InferenceFailed`
- Tool: `ToolCallCreated`, `ToolCallRejected`, `ToolCallStarted`, `ToolCallCompleted`, `ToolCallFailed`
- Stop: `StopTurnRequested`, `StopTurnApplied`
- Compaction: `CompactionRequested`, `CompactionStarted`, `SummaryCreated`, `ContextRebased`, `CompactionCompleted`, `CompactionFailed`

- Decider: `DeciderAccepted { decider, idempotencyKey, result }`, committed first in each accepted
  decision's batch with `dedupeKey` = decider name, a line feed, and the idempotency key.
  `ReducedState`, recovery and the transcript ignore it.

Reserved but not currently emitted in normal runtime paths: `ContextProjected`, `BaseStateRequested`, `BaseStateCreated`, `BaseStateFailed`.

App code may write only three framework event types, through `submit`, as decider drafts, with a
tool's `ctx.emitDurable` or with a sink's `ctx.stageDurable`: `SessionConfigured`,
`SystemMessageCommitted` and `AssistantMessageImported` (a session seed and imported history).
Any other event in the `effect-durable-agent` namespace is refused before the append: `submit`,
`emitDurable` and `stageDurable` fail with a `SessionCommandAdmissionConflict` of code
`framework_event`, a decider with `invalid_output`. Every app write path applies the rule, because
one forged `DeciderAccepted` would make a later decision with its key replay a result nobody
decided. Tests that need other framework events seed the store (`EDASessionStore.InMemorySeeded`).

### Current ephemeral framework events

- `TextDelta`
- `ReasoningDelta`
- `ToolParamsStart`
- `ToolParamsDelta`
- `ToolParamsEnd`

Ephemeral events are live-only. The current reconnect story keeps a bounded raw active-turn ephemeral replay buffer in memory for the current process; Durable Object eviction loses that buffer.

---

## 9. Durable store

`EDASessionStore` is the semantic storage port. Runtime services depend on this port, not raw SQL.

Current API:

```ts
interface EDASessionStore {
  append(batch): Effect<ReadonlyArray<CommittedDurableEvent>, EDASessionStoreError>
  eventsAfter(afterSeq): Stream<CommittedDurableEvent, EDASessionStoreError>
  loadCommittedEventsBySeq(seqs): Effect<ReadonlyArray<CommittedDurableEvent>, EDASessionStoreError>
  findCommandAdmission(input): Effect<CommittedDurableEvent | undefined, EDASessionStoreError>
  findEventByDedupeKey({ namespace, type, dedupeKey }): Effect<CommittedDurableEvent | undefined, EDASessionStoreError>
  loadSummaryArtifact(summaryId): Effect<CompactionSummaryArtifact | undefined, EDASessionStoreError>
  loadReducerCheckpoint(name): Effect<EDAReducerCheckpoint | undefined, EDASessionStoreError>
  saveReducerCheckpoint(checkpoint): Effect<void, EDASessionStoreError>
  saveReducerCheckpoints(checkpoints): Effect<void, EDASessionStoreError>
}
```

### Current production store

Production uses Cloudflare Durable Object SQLite. One Durable Object stores one EDA session.

Foundational tables:

- `_eda_schema_migrations` — applied host/store migrations.
- `_eda_event_log` — ordered durable occurrences; `seq INTEGER PRIMARY KEY AUTOINCREMENT`. Its
  nullable `dedupe_key` column (forward migration 4) has the partial unique index
  `_eda_event_log_dedupe_key_idx` on `(namespace, type, dedupe_key) WHERE dedupe_key IS NOT NULL`.
  The store writes the envelope's key there, not in `fact_json`, and puts it back on every read.
- `_eda_command_state` — command status and command idempotency lookup.
- `_eda_command_inputs` — submitted command bodies kept out of event-log JSON.
- `_eda_context_messages` — model-visible message bodies.
- `_eda_context_summaries` — compaction summaries.
- `_eda_reducer_checkpoints` — framework `_eda.framework.reduced-state` and app reducer checkpoints.
- `_eda_sink_cursors` — durable sink checkpoints (cursor plus versioned sink-owned payload).

Transcript tables (forward migration 2; see "Transcript history" in §14):

- `_eda_transcript_meta` — one row per stored transcript **slot** (one built instance of one
  version): version, role (`active`, `building` or `retired`), cursor, status and failure, and
  `slice_failures` (consecutive failed builder slices; migration 3).
- `_eda_transcript_records` — `(slot, id)` → kind, position, `updatedSeq`, flags and the stored
  record envelope. Indexes: transcript order, ordinal allocation per anchor, `updatedSeq`, pending
  users, and tools by assistant.
- `_eda_transcript_aliases` — `(slot, namespace, key)` → record id; inserts only.
- `_eda_log_incarnation` — the adapter-owned identity of this physical log.
- `_eda_alarm_wakeups` — each alarm owner's durable wakeup (`runtime`, `transcript`) and its
  consecutive `failures` (migration 3).

Logical durable events are canonical. The DO store may physically normalize large framework fields into sidecar tables, but `eventsAfter` reconstructs full logical events before returning them to reducers, sinks, query APIs, and live catch-up.

There is intentionally no separate privileged session-state table. Framework `ReducedState` is persisted through the same reducer-checkpoint mechanism as app reducers; `_eda.framework.reduced-state` is reserved for framework-owned state, while app reducers use non-`_eda.` names.

Foreign/app namespace events are currently stored as full logical payloads in `_eda_event_log.fact_json`; there is no app physical sidecar codec registration.

### Append rule

Each durable append is one synchronous store transaction. In the Cloudflare host this means `ctx.storage.transactionSync(() => { ... })` around synchronous `ctx.storage.sql.exec(...)` calls only.

Each entry, in order, resolves to exactly one event:

1. If an event with its `eventId` exists, that event.
2. Else, if the entry has a `dedupeKey` and an event with the same `(namespace, type, dedupeKey)`
   exists, that event.
3. Else a newly inserted event.

An entry that resolves to an existing event, including one earlier in the same batch, returns that
event's own `eventId`, payload, `createdAtMs` and position. First write wins: the entry's bytes are
discarded, nothing is written, the durable head does not move, and the entry is not folded or
published again. A caller can tell that an entry collapsed because the returned `eventId` differs
from the one it submitted. `SessionState` folds and publishes each returned position once, so a
batch that repeats an event leaves live state equal to a replay of the log.

Inside append:

1. Insert event-log rows for new entries; SQLite allocates `seq`.
2. Write framework sidecar bodies/projections.
3. Update synchronous command metadata.
4. Maintain the transcript once for the batch (only newly inserted events), when the store was
   given transcript definitions (§14 "Transcript history").
5. Return committed logical events with positions.

No `await`, model/tool calls, publishing, or external I/O may occur inside the transaction. Live publish happens after append succeeds and is owned by `SessionState`.

### Current limits

- Event facts above 1,000,000 UTF-8 bytes span multiple SQLite rows. Framework sidecars and reducer checkpoint values have a 1,500,000-byte cap.
- Every app-written durable event (`submit`, decider drafts, `ctx.emitDurable`, `ctx.stageDurable`)
  passes the same checks before the append, none of them a store error, so a refusal leaves the
  runtime usable. The store keeps the payload's JSON form, `JSON.parse(JSON.stringify(payload))`,
  so admission first replaces the payload with that form, runs every later check on it, and
  appends exactly the event it checked:
  - the payload is JSON-native: the round trip changes nothing except dropping an object property
    whose value is `undefined` (no `Redacted`, `Option`, `Date` or class instance, no `undefined`
    in an array, no non-finite number). Anything else would be written as whatever
    `JSON.stringify` makes of it. Code `payload_not_json`;
  - the JSON payload is at most `maxAppEventBytes` (16,000,000 UTF-8 bytes for app events, 1 MiB for framework submissions). Code
    `event_too_large`;
  - the event with its JSON payload decodes with the `appEvents` schema when its namespace is
    registered, and with its framework schema when it is an allowlisted framework event. A
    required field left `undefined` is absent from the JSON, so it is refused here rather than by
    the store. Code `invalid_event`.

  `submit`, `ctx.emitDurable` and `ctx.stageDurable` fail with a
  `SessionCommandAdmissionConflict` of that code (or `framework_event`, §8), and a decider with
  `EDADeciderError` `invalid_output`. A sink that lets a `stageDurable` refusal escape stops its
  runner without acknowledging the batch (§10, Sinks). A store that still refuses a row is a
  storage fault and is fatal for the live runtime.
- Oversized command inputs, messages, summaries, and tool/app results fail before commit; callers should store large data by reference.
- Storage pruning/BaseState is not implemented. Compaction changes model context; it does not delete retained event/body rows.

---

## 10. Live delivery and reconnect

`LiveEventBus` is in-memory fanout. It is downstream of `SessionState` and never defines durable truth.

Durable write path:

```text
EventFactory durable event
  -> SessionState.appendDurable / appendDurableBatch
  -> EDASessionStore.append
  -> fold ReducedState + app reducers
  -> write reducer checkpoints
  -> LiveEventBus.publish (seq, 0)
```

Ephemeral path:

```text
EventFactory ephemeral event
  -> SessionState.publishEphemeral
  -> anchor on ReducedState.lastSeq
  -> allocate subSeq
  -> LiveEventBus.publish (anchorSeq, subSeq)
```

### `eventsAfter(afterSeq)`

`EDARuntime.eventsAfter(afterSeq)` / `EDASessionQuery.eventsAfter(afterSeq)` returns a reconnect-safe merged stream:

1. Subscribe to `LiveEventBus` first.
2. Capture finite durable `replayHead` from the authoritative `SessionState` snapshot.
3. Replay durable events with `afterSeq < seq <= replayHead`.
4. Include same-process active-turn ephemeral replay buffer.
5. Drain buffered live prefix, de-duplicate durable events at/before `replayHead`, keep ephemerals, and sort that finite prefix by position.
6. Forward future live events.

Pure durable replay remains `EDASessionStore.eventsAfter(seq)`.

### WebSocket subscriber behavior

The current WebSocket transport is described in detail in `docs/websocket-protocol.md`. Current implementation facts:

- Server frames are versioned and batch-capable; current sender emits one event per frame.
- Clients ACK `events` frames after applying them.
- Servers schedule no heartbeats or timers; Cloudflare auto-responds to application pings.
- Each subscriber has a bounded live-only ephemeral buffer and ACK-gated sender.
- Slow subscribers are closed independently; they do not backpressure `SessionState`, the durable append path, model streams, tools, sinks, or other subscribers.
- Cloudflare WebSocket attachments store the full delivery checkpoint, including in-flight frame
  receipts, so ACK validation remains strict after hibernation.
- A socket upgraded with `?stream=transcript` carries the transcript-window stream instead of raw
  events (below). Raw event sockets are unchanged.

### Transcript-window sockets

Hosts that pass `transcriptSockets: { transcriptStore }` to the controller (or
`transcriptSockets: {}` to the Durable Object base, whose store defaults to the object's own
Durable Object transcript store) serve the ordered transcript stream of `docs/transcript-history.md` §9 on the existing transport
(hello, ACK, application ping, flow control, hibernation). The wire is in
`docs/websocket-protocol.md`.

- **Window data source** (`src/transcript/subscription.ts`): `readTranscriptSubscription` answers a
  `Subscribe`, `Page`, `Retain` or `Refresh` (committed changes) with one window read at one cut
  through the `EDATranscriptStore` port; helper reads that find a page's edge are never served.
  Coverage is contiguous and bounded by the subscription limits (300 records by default): paging
  back evicts the newest records, paging forward the oldest, and a tail that outgrows the bound keeps
  its newest. `planTranscriptUpdate` turns the read into one `TranscriptUpdate`: a `replace`, or a
  `patch` relative to the cut the client last applied (changed or newly covered records, the
  complete dependency membership, coverage). Either way the client ends at exactly one complete cut.
- **Active content** (`src/transcript/active-content.ts`): a pure fold over the published stream
  accumulates the one active inference's parts under stable part ids (`text:`, `reasoning:`,
  `tool:`), associating provider-part deltas with the latest `InferenceStarted` (publication is
  serialized by the append gate). It retires on `InferenceCompleted`/`InferenceFailed` (commit,
  partial plus failure, empty success, recovery failure) and on its turn's terminal.
- **Transport** (`src/websocket/transcript-delivery.ts`): updates within `maxFrameBytes` are one
  frame; larger ones are chunked with a completion marker, staged in memory up to 8 MiB, and pumped
  as ACK receipts free the 16-frame window. The ACK's `appliedUpdateSeq` is the applied cut and may
  name only a fully sent update.
- **Cloudflare adapter** (`cf/websocket/transcript-sockets.ts`): serializes each subscriber; folds
  every publication into the active-content accumulator (the publication fence) and serves a window
  read only at exactly the accumulator's published head (a read that resolves behind or ahead of
  publication is re-read; a commit published during a read is never lost); coalesces changed
  live content to a display cadence (50 ms) without a store read; persists its checkpoint before
  every send. Window reads are scheduled off the append gate, so subscribers never backpressure
  appends. A socket that wakes from hibernation mid-transfer is closed with `4009`; an idle one
  resumes from its persisted subscription; destroying the session drops live content and
  closes every transcript socket, hibernated ones included, with `4009`. Transcript sockets never prepare the model runtime.
- **Client reference store** (`src/websocket/transcript-client.ts`): pure helpers that assemble
  chunks, apply complete updates only, evict by coverage, produce ACKs, and build
  `subscribe`/`page`/`retain` requests (including the SSR handoff from a window).

### Active-turn ephemeral replay

`LiveEventBus` keeps raw active-turn ephemerals only while a turn is open:

- `TurnStarted` opens the buffer.
- Ephemerals emitted during the active turn are retained up to the current capacity (`4096`, newest retained on overflow).
- `TurnCompleted`, `TurnStopped`, or `TurnFailed` clears it.
- Durable Object eviction loses it.

There is no current coalesced live-state snapshot or generic UI projection layer.

---

## 11. Execution flow

### Turn and inference flow

```text
SessionState starts turn
  -> TurnStarted
  -> TurnRunner
     -> InferenceRunner
        -> InferenceStarted
        -> LanguageModel.streamText(... disableToolCallResolution: true)
        -> InferenceState.step for each Response.StreamPart
        -> ephemerals during streaming
        -> ToolCallCreated/Rejected decisions + InferenceCompleted after finish
     -> ToolExecutor for valid framework-owned tool calls
     -> TurnCompleted/TurnFailed, or later turn scheduling when continuation is needed
  -> SessionState consumes steering or terminalizes run/command
```

`InferenceState` is pure. It owns text/reasoning accumulation, speculative tool-parameter drafts, final tool-call decisions, finish sealing, and payload-only emissions. `InferenceRunner` is the effectful shell that mints IDs, validates tool params, constructs envelopes, publishes ephemerals, and commits durable finalization.

### Current stream-part handling

- `text-delta` / `reasoning-delta` → ephemeral `TextDelta` / `ReasoningDelta` and inference-local accumulation.
- `tool-params-start/delta/end` → ephemeral speculative tool-param UI state.
- final `tool-call` → validate params and stage `ToolCallCreated` or `ToolCallRejected` decision.
- `response-metadata` → record provider response/model metadata.
- `finish` → seal the inference and commit staged tool decisions plus `InferenceCompleted`.
- `file` / `source` → counted/dropped with debug logging; first-class content-reference schemas are future work.
- provider-executed tool calls/results → explicit unsupported failure path; EDA does not replay or project provider-executed tools.

After an inference seals:

- Visible assistant text/reasoning is committed as `AssistantMessageCommitted` before tool continuation when present.
- Valid tool calls execute through `ToolExecutor`.
- Tool results are projected into continuation prompts in original model-call order, even though completion events commit in actual completion order.
- Rejected tool feedback can trigger a corrective turn.
- When no continuation is needed, `TurnCompleted` commits with usage rollup when known.

---

## 12. Tools

EDA does not invent a second model-visible tool schema. Tools are upstream Effect AI `Tool` / `Toolkit` values plus EDA lifecycle ownership.

Current `EDAToolRegistry` responsibilities:

1. `getModelToolkit()` returns provider-visible tool definitions.
2. `getParamsSchema(toolName)` validates final provider tool-call params.
3. `execute(toolName, params, context)` runs a sealed framework-owned tool call after `ToolCallCreated` commits.

Current `EDAToolExecutionContext` provides:

- `sessionId`
- `toolCallId`
- `makeEventId()`
- `emitDurable(event)` for app durable facts, under the app event checks of §9
- `queryEvents(schema, options)` for typed journal reads
- `snapshot()` for `{ state, reducerStates }`, as `EDARuntime.snapshot` returns it. It can be stale
  by the time the tool emits.
- `decide(decider, input)` for a fact that depends on state (§13 "Deciders"). Pass the
  `toolCallId` in the input and use it as the idempotency key, so a call re-invoked under
  `ToolRecovery: "reinvoke"` finds the first acceptance. Return facts, not commands.

There is no current public direct tool `emitEphemeral`, per-tool retry policy object, coalescer registration, or detached background scope in the tool context.

Tool lifecycle boundaries are framework-owned:

```text
ToolCallCreated | ToolCallRejected
ToolCallStarted
ToolCallCompleted | ToolCallFailed
```

Tools may emit app durable facts, but they do not emit framework tool lifecycle events directly.

### Current `runBash` integration

Gia’s `runBash` returns bounded stdout/stderr presentation plus
exit/timing/sandbox metadata in the framework tool result. It requests a shared
50 KiB / 2,000-line tail policy from `idempotent-exec`; if output exceeds that
budget, the terminal snapshot replaces streamed prefixes and names the
sandbox-local complete stdout/stderr artifacts. Framework `ToolCall*` events and
that result are the complete command lifecycle. Gia emits one durable E2B
`SandboxCreated` fact whenever a physical sandbox becomes authoritative; it
does not duplicate per-command lifecycle events.

Live stdout/stderr tailing, file-change events, and lazy artifact APIs are
future work.

---

## 13. App extension model

EDA has no lifecycle callbacks such as `onMessage`, `onChunk`, or `onToolStart`. Applications extend the state machine with typed data and Effect capabilities.

Current extension points:

- **App durable events** under app namespaces.
- **App reducers** via `EDAReducerRegistry`.
- **Durable sinks** and **ephemeral sinks** via `EDASinkRegistry`.
- **Tools** via `EDAToolRegistry` / Effect AI `Toolkit`.
- **Provider/model layers** and runtime config.
- **Prompt projection policy** through host/app layers.
- **Compaction policy/executor layers**.

Apps bind their custom durable-event union to the live protocol once with
`makeEDAWebSocketWireProtocol({ appEvents })`. The binding automatically includes
all framework durable and ephemeral events, configures strict host encoding, and
exports explicit `domain` and `wire` event/frame schema surfaces. Apps pass the
binding's `host` adapter to the EDA host and share its `wire` schemas with browser
or other WebSocket consumers. Its typed `encodeServerFrame` accepts only the
app-bound domain frame type.
Framework-only hosts reject unregistered app events rather than widening their
payloads to `unknown`.

### App durable events and reducers

Apps can submit durable app events alongside commands:

```ts
await runtime.submit([
  new SubmitMessageCommand({ idempotencyKey, disposition: "queue", content }),
  SlackEvents.messageReceived({ relatedCommandIdempotencyKey: idempotencyKey, ...slack }),
])
```

This commits one ordered batch. Same-batch app events should reference caller-owned ids such as `idempotencyKey` when they need to correlate with framework IDs that EDA mints at admission. Reducers can resolve the key after folding `CommandAdmitted`.

`EDAReducerRegistry` holds pure reducers. App reducer names must not start with reserved `_eda.`. Reducer state is checkpointed in `_eda_reducer_checkpoints` and also exposed in `EDASessionSnapshot.reducerStates`.

An app defines a discriminated serialized reducer-state union and registers its
complete reducer map once with `defineEDAReducerRegistry`. That registry supplies
the runtime reducer list and the schema-checked snapshot serializer. Adding,
removing, or renaming a reducer—or changing its state type—therefore produces a
type error at the app registration point and in consumers of the serialized
snapshot union.

The current examples show the intended shape:

- `examples/002-slack-bridge` — idempotent Slack ingress, reducer correlation across framework/app events, and durable sink delivery.
- `examples/003-sandbox-lifecycle` — framework tool events + app sandbox events reduced into one UI model, including SSR handoff math.
- `examples/004-celld-no-tools` — deployable celld host with Durable Objects-compatible SQLite, alarms, RPC, and WebSockets.

### Deciders

A decider (`effect-durable-agent/services/decider`) is a registered, pure, synchronous decision
over the session's committed state, for ingress that chooses what to append from state: route a
message, seed a session only once, stop only the caller's run, accept an approval only while it is
pending. `EDADecider.define` takes a stable `name` (`/^[A-Za-z0-9._-]{1,128}$/`, not `_eda.`),
`input`, `events`, `result` and `rejection` schemas, a required `idempotencyKey(input)` (1-256
characters, no line feed) and `decide(view, input)`. The view is `{ sessionId, nowMs, state,
reducerStates }`. The decision is `Accept { items, result }` or `Reject { rejection }`; items are
commands (`submit` accepts them, with the same idempotency and paused-queue checks) and event
drafts of the `events` schema without `eventId`, `sessionId`, `createdAtMs`, `trace` or
`durability`. The runtime mints the id (a draft may fix it), stamps `nowMs` and takes the trace from
the call. Ids a decision needs come in its input, so a retry carries the same ones.

Register deciders once with the runtime options' `deciders`; construction fails on a duplicate or
invalid name, or when a decider's `events` names an app namespace `appEvents` does not register.
`EDARuntime.decide`, a tool's `ctx.decide` and the host's `decide` RPC share that registry, and
refuse an unregistered decider (`unknown_decider`).

`SessionState.decide`:

1. Outside any gate, check the decider is registered and compute and check the key
   (`invalid_input`).
2. Take the admission gate, then the append gate, as `submitBatch` does.
3. If a `DeciderAccepted` marker with the key exists, decode its `result` and return `Accepted`
   with `replayed: true`. `decide` is not called; the input of a retry is not compared.
4. Read the state and the clock once and call `decide` (`decide_threw` if it throws).
5. On `Reject`, return it. Nothing is committed and the control loop is not woken.
6. On `Accept`, encode the result with `result` into its JSON form (JSON-native as in §9, so an
   optional field left `undefined` is absent; at most 16 KiB), decode that form with `result`, and
   check the decoded value encodes again. Any failure is `invalid_output` and commits nothing: a
   result the replays could not read never gets a marker. The marker stores the JSON form, and
   this call returns the decoded value, so the first call and every replay return the same
   result, in process and over the RPC. Encode every draft with `events`, apply the app event checks of §9 and the
   framework-namespace rule of §8 to each draft (`invalid_output`), admit each command, and commit
   `[DeciderAccepted, ...items]` as one store append.
7. Wake the control loop if the batch held a command, and return `Accepted` with the marker's seq.

Inside the gate `state` is exactly the fold of the committed log (every durable append and every
write of `state` runs under the append gate), so the decision reads what the append follows. A
crash before or during the append commits nothing, so a retry decides on current state; after it,
a retry finds the marker. No decider error is a store error, so none makes the runtime fatal.
`decide` holds the append gate, so it delays every append in the session while it runs: keep it a
pure computation. A decision guarantees which facts and commands entered the log together; a
command it admits still runs later on the control loop.

The host RPC `decide({ sessionId, trace, decider, input })` (`edaSessionRpc.decide`) decodes
`input` with the decider's schema and returns the outcome encoded with its `result` or
`rejection` schema by `encodeDeciderJson`, the policy the marker uses, so an accepted result
always encodes; `encodeDecideInput` and `decodeDecideOutcome` keep the caller's types.
`decodeDecideOutcome(decider, raw)` takes what the session stub's `decide` returns, unchanged, and
decodes the envelope (`acceptedSeq` to a `SequenceNumber`) and then the result or rejection. It is
trusted ingress, like `submitBatch`.

### Sinks

`EDASinkRegistry` has two lanes. Register an application durable-event Schema once with runtime `appEvents`; store reads decode registered facts before consumers run. Unregistered namespaces remain explicit opaque foreign envelopes. `CommittedDurableEvent<E>` retains the consumer’s event type, and `EDAReducer.forEvents` selects typed reducer input from one Schema. Tool execution context supplies the creating `runId` and `turnId`, plus `queryEvents(schema, options)` for typed journal reads.

Durable lane:

- named sink with one durable checkpoint in `_eda_sink_cursors`
- reads durable windows after its cursor
- folds framework `ReducedState` and app reducer states through the batch
- filters by the event Schema passed to `EDASink.forEvents`; that same Schema narrows `batch.events`
- calls `process(batch, ctx)`
- exposes `ctx.checkpoint.get(schema, initial)` and `ctx.checkpoint.save(schema, state)` for typed sink-owned state
- serializes state-only saves with cursor commits, including writes from scoped background sink work
- commits staged durable events after successful processing, in a transaction separate from the
  cursor commit
- atomically commits the current sink-owned payload when advancing the cursor after processing/staged commits
- requires an infallible typed error channel except for `SessionCommandAdmissionConflict`; each
  sink owns bounded retry and terminal-failure handling
- `ctx.stageDurable` fails with a `SessionCommandAdmissionConflict` for an event the app event
  checks of §9 or the namespace rule of §8 refuse, and stages nothing. A sink that catches it keeps
  the rest of what it staged. If the conflict escapes `process` (as a failure, or as a defect
  through `orDie`), the runner commits none of the batch's staged events, leaves the cursor and
  stops; the next runtime start redelivers the batch. Skipping, as for other defects, would
  acknowledge inputs whose facts never committed. The sink stays stopped for the rest of that
  runtime's life: the session keeps accepting submits, alarms and decisions, but this sink sees
  none of them until the host builds a new runtime (an isolate restart or eviction). A refusal is
  deterministic, so retrying the same staging would fail again. Catch
  `SessionCommandAdmissionConflict` around `stageDurable` and decide what to do with the input.
- a checkpoint failure inside `process` (`ctx.checkpoint.save(...).pipe(Effect.orDie)`) is a
  generic defect, unchanged from 0.1.0: the runner logs it, discards what was staged and advances
  the cursor past the batch.

Ephemeral lane:

- live-only, best-effort
- optional interests and buffer policy
- no cursor and no correctness guarantee

Staged events are at-least-once too. The runner appends them and then commits the cursor; a crash
between the two redelivers the batch and the sink stages its events again. So a staged event
carries a `dedupeKey` derived from what caused it, such as the `eventId` of the event it reacts to,
and the redelivered copy collapses in the store. `ctx.stageDurable` logs a warning for a staged
event without a key. Tools re-invoked by recovery (`ToolRecovery: "reinvoke"`) are in the same
position and can key `ctx.emitDurable` facts by `toolCallId`.

Durable external side effects remain at-least-once across process loss. They must be idempotent because a host can die after a remote success but before the local checkpoint write. Expected failures do not bubble to the runner: the sink retries transient failures with its own bounded policy, handles and logs terminal failures, and returns with an error channel of `never`. An unexpected defect is logged and skipped so it cannot hold a host keep-alive lease forever. Existing cursor rows whose payload predates typed checkpoint state retain their cursor and initialize sink-owned state from the supplied default. A stateful sink and the checkpoint-aware runner must roll out together because an older runner can replace the payload while advancing its cursor.

---

## 14. Prompt/context and compaction

Current prompt context is derived from durable state:

- durable system message from optional `EDARuntimeConfig.systemPrompt`, committed once as `SystemMessageCommitted` when a new session initializes;
- optional current cumulative summary from compaction;
- retained durable prompt/context-visible messages after the summary cursor.

Prompt hydration preserves model-facing prefix fidelity. Durable assistant/tool transcript events store exact typed prompt parts in stable model-facing order. Semantic UI/query views derive from those parts rather than rewriting the model-facing history.

A streamed text or reasoning part with no text is committed only when it carries provider metadata, which the provider needs back: signed or encrypted reasoning, or the empty text part that carries a Gemini answer's thought signature. Such a part has nothing to show or summarize. The transcript keeps it as an empty `Text` or `Reasoning` part, and the built-in summary serializer leaves it out. The Cloudflare multi-provider resolver sends it only to the provider whose metadata it carries.

### Transcript history

`effect-durable-agent/transcript` implements the user-visible transcript designed in
`docs/transcript-history.md`: its contracts, its interpreter and mapping executor, maintenance
and window reads in the in-memory store and in the Cloudflare Durable Object store (which celld
reuses), and live delivery over transcript-window sockets (§10). Hosts still render from the pruned
`ReducedState` until they switch readers. The model path is unchanged: prompts are still built from
`ReducedState`, which never reads transcript records.

- **Records** (`src/transcript/records.ts`): `user`, `assistant` (inference or import),
  `compaction`, `tool`, `runGroup` and `sessionContext`, plus an internal `decorationBuffer` that
  holds host decorations whose user record does not exist yet. Every record carries `updatedSeq`.
  Top-level records carry a `(anchorSeq, ordinal)` position; cursors add the record id and are
  scoped to a log incarnation and a transcript version. Body ids must agree with the record id (an import is
  identified by its import event, which its body does not repeat).
  Stored rows hold tool bodies inline only up to `transcriptStoredInlineBodyLimit` and as log
  references above it, and decorations are bounded, so rows stay far below storage value limits.
  Stored and wire rows use a backward-readable envelope. A wire reader turns a record kind or
  envelope format it does not know into an explicit `unknown` record that keeps its id and
  position; a malformed record of a known kind fails to decode.
- **Windows** (`src/transcript/window.ts`): `Latest`, `Page` and `Range` selectors; limits on
  records, bytes and inline body size; a window response whose schema enforces the degraded-read
  rule (nothing newer than `throughSeq`, no live content unless readiness is `Ready`); readiness
  `Ready`, `Degraded`, `UpdatingHistory`, `Building`, and `Unreadable` (an empty window whose
  `error` says why: a stored row this release cannot decode, until a rebuild; or no active version
  and a build of `current` that froze as failed, which is never retried); per-version maintenance
  meta.
- **Mappings** (`src/transcript/mapping.ts`): declarative host decorations (copy, first-wins,
  replace a list entry by id, by ordinal, or by either, classify) targeting a user by command id
  or idempotency key, or the session. They are validated by `makeTranscriptDefinition`, which derives the version
  as SHA-256 of the semantic revision (`transcriptSemanticRevision`) and the canonical JSON of the
  mappings.
- **Interpreter boundary** (`src/transcript/plan.ts`): `PlanTranscriptBatch` is a synchronous pure
  function from an indexed `TranscriptLookup`, a committed batch and a definition to a change plan
  of record upserts, alias inserts and the new cursor. There are no deletions.
- **Interpreter** (`src/transcript/interpreter.ts`, `planTranscriptBatch`): an exhaustive switch
  over every framework durable event, after the legacy-attempt normalizer. It mirrors the
  `ReducedState` message, inference and tool fold without pruning:
  - a user record is created at `SubmitMessage` admission (or the first message event) and moves
    through pending, paused, promoted, steering, consumed and cancelled; it is positioned once, at
    the event that makes it model context (`TurnStarted` input, or `UserMessageCommitted`);
    submissions one turn reads are ordered by submission, as the prompt orders them;
  - a replacement message id for the same command joins the same record as an alias;
  - a cancelled user submission is withdrawn even after consumption and consumed steering is not,
    exactly as the prompt does; a command cancelled or failed before it ever became a message (an
    interrupt) is withdrawn;
  - an assistant record is positioned at `InferenceStarted` (or its first commit), takes the parts
    of the last commit, keeps a partial commit's reason, and follows the inference lifecycle;
    imports are `import:<eventId>` records; tool-call parts link to tool records whichever is
    written first;
  - tool records follow creation, rejection, start and the last terminal; bodies are normalized to
    the JSON a persisted log holds, and bodies above `transcriptStoredInlineBodyLimit` are stored
    as log references;
  - `ContextRebased` only adds a compaction record; nothing is removed;
  - a run that reuses a finished group's command ids (a startup-recovery continuation) joins that
    group, and `RecoveryCompleted` records `continuationOf`;
  - the session context tracks the active run and compaction, model selection, and token totals by
    the same rules as `ReducedState`;
  - events with no transcript meaning in this revision are ignored deliberately, and events at or
    below the version's cursor are skipped.
- **Mapping executor** (`src/transcript/mapping-executor.ts`): applies host mappings to `__foreign`
  events of a mapped namespace, type and schema version; others are ignored. Values are normalized
  to the JSON a persisted log holds. A missing, non-JSON or oversize value, an invalid list-entry
  key, or an operation that would take a record's decorations past `maxDecorationBytes` skips only
  that operation; an unresolvable target skips only its mapping. Decorations whose user record does
  not exist yet are parked in a bounded `decorations:<association>:<key>` record, applied in arrival
  order when the record is created, and then drained. The declared user fallbacks follow, within
  the byte budget, except for a record already classified when it is created.
- **Plan validation**: every record a plan writes must satisfy the strict stored-row schema and
  encode to a JSON envelope; anything else fails that version's projection (freezing it, with the
  cause in its meta) instead of producing a row no reader can decode or encode. Bodies, failures
  and model selections are normalized to the JSON a persisted log holds; model settings with no
  JSON form are dropped.
- **In-memory store** (`EDASessionStore.InMemory` / `InMemorySeeded`, `src/transcript/in-memory.ts`):
  also provides `EDATranscriptStore`. It takes `{ transcript: TranscriptMaintenanceConfig }`
  (default: the definition with no mappings), builds `current` from the seeded log at construction,
  and maintains every carried, healthy version inside the append's `Ref.modify` critical section.
  A projection failure marks only that version failed at its unchanged cursor and never fails the
  append. `convergeTranscripts` models the adapter's convergence: discard a non-current build,
  build `current` from the log, activate it at the head and delete the old version, and keep the
  active version serving when a build fails. With no active version, a failed build of `current`
  reads as `Unreadable`, as in the adapter.
- **Window reads** (`src/transcript/window-read.ts`, `readTranscriptWindowFrom`): shared window
  assembly over a store's synchronous `TranscriptWindowSource`: paging in both directions and by
  range, dependencies (session context, run groups, tools in part order, pending users in submission
  order), body references above the inline limit, trimming to the byte budget from the far end, and
  readiness from the served version's health and carriage.
- **Store port** (`src/transcript/store.ts`): `EDATranscriptStore` provides `readTranscriptWindow`
  and `readTranscriptMeta`. `TranscriptMaintenanceConfig` (`current`, optional `previous`) is the
  configuration a maintaining store takes at construction. `EDASessionStore` method semantics are
  unchanged.
- **Cloudflare store** (`cf/durable-object-store.ts`, `cf/durable-object-transcript*.ts`), given
  `DurableObjectSessionStoreOptions.transcript`:
  - _Maintenance._ One batch-level hook inside the append transaction, after every entry, over the
    newly inserted events only. A version is maintained there exactly when it is carried, `Ok` and
    caught up (its cursor is the head the batch started from); anything behind is caught up by
    builder slices, and a failed or uncarried version is never written. Planning, row decoding and
    row encoding (serialization and the size cap) run before any write, inside an inner
    `transactionSync` on platforms that nest transactions (workerd), which also contains the
    writes. A throw freezes only that version (`failed` at its unchanged cursor, with `failedAt` and
    the error) and the events still commit. celld rejects nested transactions, so there the writes
    run in the append transaction: a write that fails after planning succeeded fails the append
    atomically, like a failed event insert. Alerts and activations reach the host's observer only
    after the outer transaction commits; the store keeps no in-memory transcript cache.
  - _Versions._ Before an append or read, versions are reconciled: an empty log starts `current`
    active at seq 0; a log written before transcripts existed starts a `current` build while reads
    report `Building`; a build that is not `current` is retired; if the active version is not
    `current` and no build of `current` exists, one starts (a failed build of `current` counts, so
    it is never retried). With no active version, reads report `Building` while the build of
    `current` is healthy and `Unreadable` (naming its version, `failedAtSeq` and error) once it has
    frozen as failed; a build freezing while nothing is active re-reads every transcript socket.
    An active version this release no longer carries is frozen, reads report `UpdatingHistory` at
    its real cursor, and every object start raises a `MissedSession` alert until the rebuild
    activates. A log event the release cannot decode freezes the build at it.
  - _Builder._ `DurableObjectTranscriptStore.runSlice` reconciles, projects at most 512 log events
    into the building version in pages of 16 (each page's rows and cursor commit together), activates
    the build when its cursor equals the head re-read in the same transaction (the old slot becomes
    `retired`), and deletes at most 2,000 retired rows. All builder state is in
    `_eda_transcript_meta`; the session object kicks the builder from its constructor and runs it
    from its alarm and from `transcriptStatus`, never through the model runtime.
  - _Bounded retries._ A slice that throws (its transaction rolls back; for example a storage error,
    or on celld a write failing after planning) counts against its build target
    (`_eda_transcript_meta.slice_failures`, migration 3, reset by a slice that completes) only
    when it threw while advancing that target; a failing reconciliation or cleanup is never
    charged to a build. At `maxSliceFailures` consecutive failures (default 5, tunable through
    `transcript.sliceLimits`) the target is frozen as failed, alerted (`ProjectionFailed`) and
    never retried. A failed builder alarm retries with exponential backoff from 30 s; its
    consecutive failures persist with its wakeup (`_eda_alarm_wakeups.failures`), so eviction
    cannot reset them, and after `maxSliceFailures` the builder stops scheduling itself and raises
    `BuilderStopped`. Its wakeup (and count) is then gone, so only a later object start, a
    `transcriptStatus` call or a pending-work kick can try again, each bounded the same way. No
    failure re-arms the alarm sooner than its backoff.
  - _Active but behind._ An active version whose cursor is behind the head (a session re-enabled
    after it was disabled) is not maintained in appends; builder slices catch it up, and until they
    reach the head its reads report `UpdatingHistory` at its real cursor rather than `Ready`. The
    slice that reaches the head re-reads every transcript socket (`onServedChanged`, also raised when the active version freezes).
  - _Reads._ `DurableObjectTranscriptStore` (also `.layer` for the `EDATranscriptStore` port) reads
    windows, meta and status synchronously from storage with no runtime. A stored row this release
    cannot decode serves an empty `Unreadable` window, as does a failed first build (above).
  - _Incarnation._ Minted (UUIDv7) on first need into `_eda_log_incarnation`, or adopted from a
    host key/value (`adoptIncarnation`), whose key the adapter also writes when it mints, so host
    and adapter always agree. A storage wipe mints a new one.

### Current compaction implementation

Compaction is implemented as model-context rebase, not storage pruning.

Lifecycle:

```text
CompactionRequested
CompactionStarted
SummaryCreated
ContextRebased
CompactionCompleted | CompactionFailed
```

`ContextRebased` makes a summary current by updating context metadata. After a rebase, prompt hydration reads:

```text
system message + current summary + retained tail messages
```

Current runtime ships disabled/no-op defaults plus injectable policy/executor layers and common presets:

- approximate token threshold policy;
- language-model summary executor.

Compaction never deletes event/body rows. BaseState/storage pruning is not implemented.

---

## 15. Stop and recovery

### StopTurn

Stop is a durable control transition, not just a client-side stream abort.

Current flow:

1. `StopTurn` is admitted and `StopTurnRequested` commits.
2. `SessionState` closes the active turn scope with interruption.
3. Interruption propagates through turn, inference, provider stream, and running tools.
4. Inference/tool finalizers preserve durable partials/terminals they own:
   - `AssistantPartialCommitted` when visible partial text/reasoning exists;
   - `InferenceFailed` with interruption failure details;
   - `ToolCallFailed` with `error.code = "tool.interrupted"` for unfinished tools.
5. `SessionState` commits scheduler-owned terminals:
   - `TurnFailed` with `error.code = "turn.interrupted"`;
   - `RunFailed` with `error.code = "run.interrupted"`;
   - active command cancellation/failure;
   - `StopTurnApplied`;
   - stop-command completion.
6. Queued commands remain durable. Unexpected run failure preserves unconsumed
   steers and schedules framework-owned recovery; explicit stop/interrupt
   converts unconsumed work into a paused queue.

A stop is complete only after the durable stop/turn/run/command terminal events commit.

### Durable commit failure during finalization

Finalization regions prevent user interruption from tearing down lifecycle writes, but storage can still fail. If a required durable lifecycle commit fails, the active runtime treats that as fatal: it stops making later lifecycle claims and lets recovery inspect the incomplete durable log. It must not swallow the store error and then commit misleading later events.

### Recovery

Recovery is deterministic durable repair before new execution starts.

On startup `SessionState`:

1. hydrates framework `ReducedState` from the `_eda.framework.reduced-state` reducer checkpoint plus event-log tail;
2. hydrates registered app reducers from checkpoints plus tail;
3. calls the pure `planSessionRecovery` policy to classify every incomplete lifecycle, pending stop, open compaction, and ownerless steer;
4. interprets that complete plan as one atomic durable event batch, including a replacement `RunStarted` or deferred scheduling request for eligible interrupted `SubmitMessage` or `ResumePendingMessages` work and a final `RecoveryCompleted` barrier;
5. refolds state and requires recovery to reach either an empty recovery plan (including intentionally parked authorization work) or the single locally continued command/run;
6. checkpoints the repaired state, starts the replacement turn with only its unconsumed source messages and eligible steers, and only then forks the long-lived control loop.

The synchronous startup pass is part of the host wakeup contract: a Durable Object alarm that cold-starts a session runtime does not return from runtime construction until stale lifecycle repair has had a chance to commit durable terminal events. After that finite pass, the long-lived control loop handles live ingress and active-turn completion.

#### Tool recovery policies

A tool declares what recovery does with a call that had started when the runtime died, through
the `ToolRecovery` Effect AI tool annotation (`effect-durable-agent/services/tool-registry`):

- `fail` (default): the call is failed with the startup-recovery reason, as above.
- `reinvoke`: before planning the repair batch, recovery runs the handler again with the same
  tool-call id and params and `EDAToolExecutionContext.recovery = { attempt, firstStartedAtMs,
  firstStartedSeq }`. Declare it only when a second invocation of the same call is safe because it
  attaches to, or returns the outcome of, the original execution (for example an idempotency key
  derived from the tool-call id) rather than repeating its side effects.

Each re-invocation first commits another `ToolCallStarted` carrying its `attempt` (2 or more; the
first start carries none), so the count survives a runtime that dies again mid-reinvocation; the
call's record keeps its first start's seq and time. A call reaches at most `maxToolCallAttempts`
(3) attempts and is failed after that. Calls a re-invocation finishes are terminal when recovery
plans its batch, so one interrupted inference can recover in a mixed state: re-invoked calls carry
their real result and the rest carry the restart failure, and the replacement run's first prompt
sees both. Calls that were created but never started, and provider-executed calls, are unaffected.

Re-invoked tools can run for minutes, so when recovery has any to run, startup does not wait for
them: it takes the control gate before returning, and re-invocation, the repair batch, the
replacement turn and the control loop then run in the background. Reads and admission proceed
meanwhile; drains, run grants and scheduling delivery wait for the gate. Admission and the repair
batch share an admission gate, so no command is admitted between recovery planning its batch and
checking that it reached a fixed point. A background recovery that fails records a fatal runtime
state: later work fails, as after a store failure, rather than being accepted and never run.

`RecoveryCompleted` is emitted only when startup recovery commits at least one
lifecycle repair, stop application, compaction repair, message resumption,
answered-run completion, or replacement run. An idle cold start emits no recovery event. The event is last
in the same atomic batch as the repairs, so its presence is the durable boundary
for a completed recovery transaction. Its optional `continuation` payload
records `{ commandId, interruptedRunId, replacementRunId }` when recovery
transparently resumes a command. “Completed” describes the repair transaction,
not the later completion of resumed agent work.

The post-recovery live loop does not silently repair stale active durable work. Once startup recovery has completed, durable replay and in-memory execution state must agree: an active durable command must have an in-memory execution owner or a current durable run-authorization reservation. If that invariant is violated in a warm runtime, EDA treats it as a fatal runtime error and relies on the dedicated startup recovery path after a clean rebuild rather than patching over it inline.

The recovery functional core has no storage, fibers, clocks, or event minting.
The startup imperative shell owns those effects and is the only code that
interprets a recovery plan. Open-compaction handling is part of this same plan,
not a second repair pass. Normal live model/tool/run failures remain ordinary
domain transitions while an in-memory owner exists.

Current recovery behavior includes:

- started tool calls without terminal → `ToolCallFailed`;
- open inferences → `InferenceFailed`;
- open turns/runs → `TurnFailed` / `RunFailed` with interruption-coded failure metadata;
- one eligible active user-work command remains open and continues in an atomically scheduled replacement run; any additional stale active commands are cancelled;
- an eligible command whose run already committed its final answer is completed, not continued. Recovery folds the run's last turn from the run's own events in the log (`stepRunLastTurn`), reading them as `ReducedState` does (retained attempt events count as inferences, and the terminal of the latest started inference counts), because a context rebase prunes terminal turn, inference and tool records from `ReducedState`. When that turn's inference completed, the turn did not fail, it decided no tool calls, the run has no open inference or tool call and no steering is pending (`decideRunContinuation`'s `CompleteRun`), the batch writes `TurnCompleted` if the turn is still open, then `RunCompleted` and `CommandCompleted`, and `RecoveryCompleted` carries no `continuation`. A kill after the answer commits, or during the boundary compaction before `RunCompleted`, therefore never infers the answer twice;
- pending `StopTurnRequested` takes precedence, cancels the targeted work, pauses pending messages, and prevents transparent continuation;
- completed tool calls are not rerun blindly;
- pending queued commands remain pending;
- eligible pending steers join the replacement turn boundary; other ownerless steers receive one framework-owned `ResumePendingMessages` command;
- open compactions are failed or completed according to their durable record;
- stale stop commands targeting no active turn are cancelled rather than throwing.

This gives reconnecting clients a durable explanation of stale work before replacement live activity begins.

---

## 16. Cloudflare host and pluggability

Current production host:

- concrete subclasses of `EDASessionDurableObject` are registered in Wrangler;
- one Durable Object instance/database stores one session;
- host startup runs EDA schema migrations via `ctx.blockConcurrencyWhile(...)`;
- host entrypoints expose RPC methods for submit, submitBatch, submitAndBlock, blockOnCommand, snapshot, backup/destroy, alarm, and WebSocket events;
- four storage-only RPC methods never construct the model runtime, reducers or sinks:
  `transcriptStatus` advances pending transcript build work by up to 16 bounded slices and returns
  the status a host backfill records: `Enabled` (incarnation, head, current version, every
  version's meta, `pending`, `converged`) or, for a session outside the rollout ring, `Disabled`
  (read-only: head, current version, stored versions, and the incarnation only if one exists);
  `readTranscriptWindow` serves SSR and CLI reads (`Window`, `CursorMismatch` or `Disabled`);
  `readTranscriptBody` resolves a body reference
  (`{ seq, path }` plus the `incarnation` it was minted in) through the log to the JSON the
  interpreter would have inlined (`Body`), and answers `NotFound` for any path that is not one of
  the interpreter's body sites (tool parameters, tool results, provider-executed tool results), so
  a reference never reaches a system prompt, command input or app event; `readTranscriptSummary`
  returns a compaction summary's text and source span by `summaryId` (`Summary` or `NotFound`).
  Both are pinned to the session the object's transcript serves, answer `IncarnationMismatch` for
  a reference from a wiped log and `Disabled` outside the rollout. Hosts authorize callers;
- transcript maintenance is **opt-in per session** (`transcript.enabled`: a boolean or a
  `(sessionId) => boolean` predicate, default off), resolved once per object instance. A disabled
  session's runtime store maintains nothing and the object schedules no builder work;
  `transcriptStatus` reports `Disabled` read-only (no version initialized, no incarnation
  minted) and `readTranscriptWindow` answers `Disabled`; a `?stream=transcript` upgrade is refused
  with 409. An upgrade naming a session other than the object's is refused with 400;
- on activation of a rebuilt version, the object re-reads every transcript socket (held or
  hibernated) through `EDASessionController.refreshTranscriptWebSockets`, so each receives one
  complete replacement although no event was published;
- host transcript options (`EDASessionDurableObjectOptions.transcript`): `enabled` (default off),
  `definitions`
  (default: no host mappings), `adoptIncarnationKey` (Gia: `gia.log_incarnation` in
  `ctx.storage.kv`), `sliceLimits` (positive integers, validated at construction; includes
  `maxSliceFailures`, default 5), `onAlert` (default `console.error`) and `onActivated`;
- `EDASessionDurableObject` owns only Cloudflare callbacks, upgrade wiring, and object identity;
- `EDASessionController` coordinates public session use cases without owning platform state;
- `EDASessionRuntime` owns lazy `ManagedRuntime` construction, disposal, and keep-alive;
- `EDAWebSocketConnectionManager` owns accepted sockets, attachment persistence, restoration,
  and interpretation of core delivery actions;
- runtime construction retries after a failed hydration/build instead of pinning the warm isolate to a rejected promise;
- `EDAKeepAlive` integrates with Durable Object alarms/leases so active control/model/sink work can keep the object awake enough to finish or reschedule. In-flight outbound work does not reliably keep an object resident: sessions streaming model responses and sandbox output were evicted 70-140 s after their last inbound event. So the heartbeat must be *delivered*: a released lease never deletes or postpones an armed keep-alive alarm (work releases and re-acquires between turns, and moving the alarm each time would keep it from ever firing). Only the alarm handler finding no work, or shutdown, clears it, so active work gets a heartbeat at least every interval (30 s) and an object going idle gets one final heartbeat. That final heartbeat must end the cycle: without tool re-invocations, runtime construction resolves only after startup recovery and the first control drain have settled and released their leases, so the alarm handler's idle decision comes after them, and a failed first drain fails construction like failed recovery, so the host retries it. With re-invocations, recovery, the first drain and the loop run in the background under the `session-recovery` lease, so the handler re-arms for them. Before 0.2.1 the first drain ran in the forked control loop, took its lease after a cold alarm had cleared the heartbeat, and re-armed it, so an evicted idle object woke every 30 s forever. Work that startup begins (a turn, a sink backlog, scheduling redelivery) holds its own lease and keeps the heartbeat;
- `alarm()` is `runEDASessionAlarm` (`cf/durable-object-alarm-handler.ts`), unit-tested over real
  SQLite;
- the Durable Object alarm is shared through `DurableObjectAlarmScheduler`: each owner (`runtime`
  for keep-alive and run-scheduling redelivery, `transcript` for the builder) keeps a durable
  wakeup row and the platform alarm is set to the earliest, so neither owner deletes or postpones the
  other's. The keep-alive uses its owner's view unchanged. At startup, a platform alarm no owner
  recorded (armed by a release before wakeups were recorded) is adopted as the runtime's.
  `alarm()` runs the runtime for its own wakeup or for an alarm no owner recorded, and builder
  slices for a builder wakeup, even when the runtime failed. No wakeup is consumed up front: each
  owner's is cleared only after its work succeeds, and only if it still holds the time that fired,
  so a handler that throws or dies mid-work leaves the platform's retry attributed to every owner
  it fired for. A handler whose runtime failed rethrows without re-arming the alarm, so the
  platform's backoff and retry cap apply. An owner's view reports a wakeup at or before now as no alarm (inside its own alarm the Workers clock commonly reads exactly the scheduled millisecond), so
  the keep-alive re-arms during its work and after the platform gives up retrying;
- session destruction shuts down in-memory keep-alive state and deletes the Durable Object alarm before deleting storage, then recreates the empty tables (a new log and incarnation);
- WebSocket hibernation restores exact ACK-window state from an Effect Schema attachment.

Core publishes through the infallible `SessionEventObserver` port supplied at layer construction,
handing it each event with the reduced state at publication (`state.lastSeq` at or after the
event's seq; see `docs/websocket-protocol.md`). The Cloudflare observer logs and contains platform
failures, and passes that state to an app WebSocket projection as `context.reduced`. Core has no Cloudflare types, callback
registry, or public listener-registration API.

The host boundary supports multiple deployments. The Cloudflare and celld packages provide the same semantics: one ordered durable session log, atomic append, per-session coordination, resumable live delivery, durable sink checkpoints, clock/id services, and wakeup/keep-alive hooks.

---

## 17. Observability and tests

### Observability

Current tracing uses compact `eda.*` attributes from `services/tracing.ts`. Spans belong on meaningful runtime boundaries:

- host RPC/WebSocket entrypoints;
- runtime submit/block;
- durable store append/replay/hydration;
- session control drain/start/stop/recovery;
- turn/inference execution;
- tool execution;
- sink drains;
- compaction policy/execution.

Avoid instrumentation noise on pure helpers, refs, and pass-through query helpers.

### Tests

The current suite includes:

- pure domain tests and property tests;
- in-memory runtime tests;
- Durable Object host/storage tests;
- WebSocket subscriber tests;
- sink/reducer tests;
- compaction tests;
- crash/recovery simulations;
- example scenario tests.

Future hardening work should stay out of this current-state doc unless it is clearly marked in the specific proposal document that owns it.

---

## 18. Current-state checklist

EDA currently provides:

- durable command admission with command idempotency lookup;
- one active run/turn per session;
- `queue`, `steer`, and `interrupt` message semantics;
- durable system/user/assistant/partial message commits;
- exact model-facing prompt parts for assistant/tool transcript replay;
- Effect AI model streaming with framework-owned tool resolution;
- ephemeral text/reasoning/tool-parameter live deltas;
- durable run/turn/inference/tool/stop lifecycle boundaries;
- Effect-scoped tool execution and interruption;
- custom app durable events, reducers, and reducer checkpoints;
- durable sinks with at-least-once cursor semantics;
- best-effort ephemeral sinks;
- Cloudflare Durable Object SQLite store and WebSocket host;
- reconnect-safe `eventsAfter` merged stream;
- transcript-window sockets: ordered complete-cut updates, paging, retention, chunking, coalesced
  active content and a publication fence, over any `EDATranscriptStore`;
- deterministic recovery of incomplete durable lifecycles;
- model-context compaction/rebase without storage pruning;
- testkit layers for in-memory model/store/host-style tests.

EDA currently does **not** provide:

- storage pruning/BaseState;
- coalesced live-state snapshots for raw event sockets (transcript sockets carry active content);
- direct tool ephemerals or per-tool retry policy objects;
- provider-executed tool projection/replay;
- durable stdout/stderr chunks or file-change artifacts for sandbox tools;
- app-side physical payload sidecars/chunking;
- additional production hosts beyond the Cloudflare-compatible contract.

---

## 19. Adjacent documents

- `docs/message-steering.md` — current durable message queue and steering semantics.
- `docs/websocket-protocol.md` — current WebSocket protocol, hibernation contract, and ownership.
- `docs/testing.md` — test archetypes and fidelity ownership.
- `docs/transcript-history.md` — accepted transcript history design for future work, not current runtime behavior.
- `docs/subagents.md` — future EDA/Gia subagent proposal, not current runtime behavior.
