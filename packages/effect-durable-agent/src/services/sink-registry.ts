import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import { type DecodedDurableEvent } from "../types/events/durable";
import { selectCommittedEvent } from "./session-store";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as SynchronizedRef from "effect/SynchronizedRef";

import {
  foldFrameworkBatch,
  type CommandRecord,
  initialReducedState,
  type ReducedState,
} from "../domain/reduced-state";
import { deriveCommandQueues } from "../domain/command-queues";
import { hydrateSessionState } from "./session-hydration";
export { EDASinkName } from "./sink-checkpoint-store";
import {
  EDAReducerRegistry,
  makeReducerRegistry,
  type EDAReducerStateSnapshot,
} from "./reducer-registry";
import { type CommandId, EventId, SessionId, SequenceNumber } from "../types/core";
import type {
  DurableEventEnvelope,
  EphemeralEventEnvelope,
  PositionedEvent,
} from "../types/events";
import type { SinkCursorCommit, EDASessionStoreShape } from "./session-store";
import { type CommittedDurableEvent, EDASessionStore, EDASessionStoreError } from "./session-store";
import { EventFactory } from "./event-factory";
import type { EventFactoryShape } from "./event-factory";
import { IdGenerator } from "./id-generator";
import { EDAKeepAlive } from "./keep-alive";
import { makeSinkInbox } from "./sink-inbox";
import {
  appEventConflict,
  makeAppEventAdmission,
  RegisteredAppEvents,
  SessionCommandAdmissionConflict,
  type AdmittedAppEvent,
} from "./session-admission";
import { SessionContext } from "./session-context";
import {
  EDASinkName,
  SinkCheckpointStore,
  type SinkCheckpointStoreShape,
  type StoredSinkCheckpoint,
} from "./sink-checkpoint-store";
import { annotateEdaSpan } from "./tracing";

/** Cursor-window input delivered to one durable sink drain. */
export interface EDASinkRawDurableBatch<E = DecodedDurableEvent> {
  /** All durable events replayed for this cursor window, including uninterested events. */
  readonly allEvents: ReadonlyArray<CommittedDurableEvent>;
  /** Events matching the sink's durable interests. */
  readonly events: ReadonlyArray<CommittedDurableEvent<E>>;
  /** Durable sequence through which the sink may advance after success. */
  readonly throughSeq: SequenceNumber;
}

/** Cursor window with framework and app projections, enabled by default. */
export interface EDASinkDurableBatch<E = DecodedDurableEvent> extends EDASinkRawDurableBatch<E> {
  /** Authoritative reduced state folded exactly through `throughSeq`. */
  readonly stateAfter: ReducedState;
  /** App-specific durable reducer states folded exactly through `throughSeq`. */
  readonly reducerStates: EDAReducerStateSnapshot;
}

/** Typed durable state owned by one sink. */
export interface EDASinkCheckpoint {
  /** Decode current durable state, or return `initial` for a new or legacy cursor row. */
  readonly get: <State>(
    schema: Schema.Codec<State, unknown, never, never>,
    initial: State,
  ) => Effect.Effect<State, EDASessionStoreError>;
  /** Stage state until the current delivery succeeds. Background saves persist at the current cursor. */
  readonly save: <State>(
    schema: Schema.Codec<State, unknown, never, never>,
    state: State,
  ) => Effect.Effect<void, EDASessionStoreError>;
}

/** Capabilities exposed to sink processors without granting raw store or bus access. */
export interface EDASinkContext {
  readonly lookupCommand: EDASessionStoreShape["loadCommandRecord"];
  readonly sessionId: SessionId;
  /** Sink-owned checkpoint state, serialized with cursor commits and background writes. */
  readonly checkpoint: EDASinkCheckpoint;
  /**
   * Build a framework durable event. `stageDurable` accepts only the framework types app code may
   * write (`SessionConfigured`, `SystemMessageCommitted`, `AssistantMessageImported`).
   */
  readonly events: EventFactoryShape;
  /** Mint an app durable event id for staged custom events. */
  readonly makeEventId: () => Effect.Effect<EventId>;
  /** Publish a best-effort live-only event. */
  readonly emitEphemeral: (
    event: EphemeralEventEnvelope,
  ) => Effect.Effect<PositionedEvent, EDASessionStoreError>;
  /**
   * Stage durable events for acknowledgment. SQLite commits them with the cursor. For adapters
   * without atomic cursor support, use stable dedupe keys to make redelivery idempotent.
   *
   * An event the app event admission rules refuse fails with a `SessionCommandAdmissionConflict`
   * and is not staged: a framework lifecycle event (`framework_event`), a payload that is not
   * JSON-native (`payload_not_json`) or is over `maxAppEventBytes` (`event_too_large`), or one
   * the registered `appEvents` schema rejects (`invalid_event`). A sink that catches it keeps
   * what it staged besides. One that lets it escape `process` stops its runner before the batch
   * is acknowledged: nothing staged in that delivery commits, the cursor stays, and the next
   * runtime start redelivers the batch.
   */
  readonly stageDurable: (
    event: DurableEventEnvelope,
  ) => Effect.Effect<void, SessionCommandAdmissionConflict>;
  /** Fork background sink work into the session scope. */
  readonly forkScoped: (effect: Effect.Effect<unknown, unknown>) => Effect.Effect<void>;
}

/** `"*"` and omission select every fact; a schema selects and narrows matching envelopes. */
export type EDASinkInterests = "*" | Schema.Codec<DurableEventEnvelope, unknown, never, never>;

/** Delivery policy shared by raw and projected durable consumers. */
interface EDADurableSinkOptions {
  readonly interests?: EDASinkInterests;
  readonly batchSize?: number;
}

/** Default durable consumer with framework and app projections at each cursor window. */
export interface EDAProjectedDurableSinkDefinition extends EDADurableSinkOptions {
  readonly slices?: ReadonlyArray<string>;
  readonly process: (
    batch: EDASinkDurableBatch,
    ctx: EDASinkContext,
  ) => Effect.Effect<void | EDASinkHalt, SessionCommandAdmissionConflict | EDASessionStoreError>;
}

/** Raw consumer that never hydrates, folds, or retains a session projection. */
export interface EDARawDurableSinkDefinition extends EDADurableSinkOptions {
  readonly process: (
    batch: EDASinkRawDurableBatch,
    ctx: EDASinkContext,
  ) => Effect.Effect<void | EDASinkHalt, SessionCommandAdmissionConflict | EDASessionStoreError>;
}

/** Durable sink definition backed by a checkpoint and an app-owned delivery policy. */
export type EDADurableSinkDefinition = EDAProjectedDurableSinkDefinition;

/** Best-effort live-only sink definition. */
export interface EDAEphemeralSinkDefinition {
  readonly interests?:
    | "*"
    | Schema.Codec<import("../types/events").EventEnvelope, unknown, never, never>;
  readonly process: (event: PositionedEvent, ctx: EDASinkContext) => Effect.Effect<void, never>;
}

/**
 * Named app integration hook with optional durable and ephemeral filters.
 *
 * Every sink runs on one serialized position-ordered lane. Sinks own retry and
 * terminal failure handling, so callbacks have no typed error channel except a
 * `stageDurable` refusal, which stops the runner without acknowledging the batch.
 * An explicit halt or defect stops delivery with the cursor at its last acknowledgment. Ephemeral callbacks are best-effort and are only processed after the
 * durable prefix at their anchor sequence has been projected.
 */
interface EDASinkOptions {
  readonly name: string;
  readonly ephemeral?: EDAEphemeralSinkDefinition;
}

/** Existing consumers receive framework and app projections unless explicitly opted out. */
export interface EDAProjectedSink extends EDASinkOptions {
  readonly slices?: ReadonlyArray<string>;
  readonly state?: "projected";
  readonly durable?: EDAProjectedDurableSinkDefinition;
}

/** Raw consumers retain only their cursor and sink-owned checkpoint payload. */
export interface EDARawSink extends EDASinkOptions {
  readonly state: "none";
  readonly durable?: EDARawDurableSinkDefinition;
}

/** The outer discriminant preserves contextual callback typing for inline default sinks. */
export interface EDASinkHalt {
  readonly _tag: "Halt";
  readonly reason?: string;
}
export type EDASink = EDAProjectedSink | EDARawSink;

/** Projected and raw overloads preserve contextual callback inference and literal names. */
function makeSink<const Sink extends EDAProjectedSink>(sink: Sink): Sink;
function makeSink<const Sink extends EDARawSink>(sink: Sink): Sink;
function makeSink<const Sink extends EDASink>(sink: Sink): Sink;
function makeSink(sink: EDASink): EDASink {
  return sink;
}

/** Convenience constructor preserving a sink's literal name/type information. */
export const EDASink = {
  make: makeSink,
  halt: (reason?: string): EDASinkHalt =>
    reason === undefined ? { _tag: "Halt" } : { _tag: "Halt", reason },
  /** The live-event schema owns both subscription filtering and callback typing. */
  forEphemeralEvents: <E extends import("../types/events").EventEnvelope>(
    interests: Schema.Codec<E, unknown, never, never>,
    process: (event: PositionedEvent<E>, ctx: EDASinkContext) => Effect.Effect<void, never>,
  ): EDAEphemeralSinkDefinition => ({
    interests,
    process: (entry, ctx) =>
      Schema.is(interests)(entry.event)
        ? process({ position: entry.position, event: entry.event }, ctx)
        : Effect.void,
  }),
  /** One schema selects and narrows the facts delivered to a projected durable consumer. */
  forEvents: <E extends DurableEventEnvelope>(
    interests: Schema.Codec<E, unknown, never, never>,
    sink: Omit<EDAProjectedSink, "durable"> & {
      readonly durable: {
        readonly batchSize?: number;
        readonly slices?: ReadonlyArray<string>;
        readonly process: (
          batch: EDASinkDurableBatch<E>,
          ctx: EDASinkContext,
        ) => Effect.Effect<
          void | EDASinkHalt,
          SessionCommandAdmissionConflict | EDASessionStoreError
        >;
      };
    },
  ): EDAProjectedSink => ({
    ...sink,
    durable: {
      ...sink.durable,
      interests,
      process: (batch, ctx) =>
        sink.durable.process(
          {
            ...batch,
            events: batch.events.flatMap((entry) => {
              const selected = selectCommittedEvent(interests, entry);
              return selected === undefined ? [] : [selected];
            }),
          },
          ctx,
        ),
    },
  }),
};

/** Session-owned capabilities needed to start all registered sink runners. */
export interface EDASinkRunnerStartInput {
  readonly appendWithCheckpoint?: (
    events: ReadonlyArray<DurableEventEnvelope>,
    checkpoint: SinkCursorCommit,
  ) => Effect.Effect<ReadonlyArray<CommittedDurableEvent>, EDASessionStoreError>;
  readonly appendDurableBatch: (
    events: ReadonlyArray<DurableEventEnvelope>,
  ) => Effect.Effect<ReadonlyArray<CommittedDurableEvent>, EDASessionStoreError>;
  /** Immutable framework and app projections at one common durable head. */
  readonly initialProjection: {
    readonly reduced: ReducedState;
    readonly reducerStates: EDAReducerStateSnapshot;
  };
  readonly publishEphemeral: (
    event: EphemeralEventEnvelope,
  ) => Effect.Effect<PositionedEvent, EDASessionStoreError>;
  readonly scope: Scope.Scope;
}

/** Registry service coordinating durable checkpoints and live sink delivery. */
export interface EDASinkRegistryShape {
  readonly sinks: ReadonlyArray<EDASink>;
  /** Start long-lived sink runners. Safe to call once during session-state acquisition. */
  readonly startSinkRunners: (
    input: EDASinkRunnerStartInput,
  ) => Effect.Effect<void, EDASessionStoreError>;
  /** Coalesced non-blocking nudge that the durable log head advanced. */
  readonly notifyDurableHeadAdvanced: (head: SequenceNumber) => Effect.Effect<void>;
  /** Best-effort non-blocking delivery to ephemeral sink workers. */
  readonly publishEphemeralToSinks: (event: PositionedEvent) => Effect.Effect<void>;
}

/** Registry and runner for app-provided EDA sinks. */
export class EDASinkRegistry extends Context.Service<EDASinkRegistry, EDASinkRegistryShape>()(
  "@effect-durable-agent/EDASinkRegistry",
) {
  static readonly Empty = Layer.succeed(EDASinkRegistry, {
    sinks: [],
    startSinkRunners: () => Effect.void,
    notifyDurableHeadAdvanced: () => Effect.void,
    publishEphemeralToSinks: () => Effect.void,
  } satisfies EDASinkRegistryShape);

  static readonly Live = (sinks: ReadonlyArray<EDASink>) =>
    Layer.effect(EDASinkRegistry, makeSinkRegistry(sinks));
}

const backgroundSinkWork = Context.Reference<boolean>("effect-durable-agent/SinkBackgroundWork", {
  defaultValue: () => false,
});

const defaultBatchSize = 100;
const sinkCheckpointFormatVersion = 1;

interface SinkProjection {
  readonly reduced: ReducedState;
  readonly reducerStates: EDAReducerStateSnapshot;
}

interface SerializedSinkState {
  readonly formatVersion: typeof sinkCheckpointFormatVersion;
  readonly state: unknown;
  readonly updatedAtMs: number;
}

const makeSinkRegistry = (sinks: ReadonlyArray<EDASink>) =>
  Effect.gen(function* () {
    const session = yield* SessionContext;
    const store = yield* EDASessionStore;
    const checkpointStore = yield* SinkCheckpointStore;
    const eventFactory = yield* EventFactory;
    const ids = yield* IdGenerator;
    const reducerRegistry = yield* EDAReducerRegistry;
    const keepAlive = yield* EDAKeepAlive;
    const appEventAdmission = makeAppEventAdmission(yield* RegisteredAppEvents);
    const atomic =
      store.sinkCheckpointDomain !== undefined &&
      store.sinkCheckpointDomain === checkpointStore.sinkCheckpointDomain;
    const started = yield* Ref.make(false);
    const hydrationGate = yield* Semaphore.make(1);
    const deliveries: Array<{
      readonly sink: EDASink;
      readonly inbox: Effect.Success<ReturnType<typeof makeSinkInbox>>;
    }> = [];

    const baseContext = (
      sinkName: string,
      staged: Array<AdmittedAppEvent>,
      publishEphemeral: (
        event: EphemeralEventEnvelope,
      ) => Effect.Effect<PositionedEvent, EDASessionStoreError>,
      scope: Scope.Scope,
      checkpoint: EDASinkCheckpoint,
    ): EDASinkContext => ({
      sessionId: session.sessionId,
      lookupCommand: store.loadCommandRecord,
      checkpoint,
      events: eventFactory,
      makeEventId: ids.makeEventId,
      emitEphemeral: publishEphemeral,
      stageDurable: (event) =>
        Effect.gen(function* () {
          const admitted = appEventAdmission.admit(event);
          if (Result.isFailure(admitted)) return yield* appEventConflict(admitted.failure);
          // Adapters without a shared transaction need app keys to deduplicate retries.
          if (!atomic && event.dedupeKey === undefined) {
            yield* Effect.logWarning("EDA sink staged a durable event without a dedupeKey", {
              sink: sinkName,
              namespace: event.namespace,
              type: event.type,
            });
          }
          staged.push(admitted.success);
        }),
      forkScoped: (effect) =>
        effect.pipe(
          Effect.provideService(backgroundSinkWork, true),
          Effect.forkIn(scope),
          Effect.asVoid,
        ),
    });

    const deferredByCursor = new Map<number, number>();
    const hydrationSlices = new Map<number, Set<string>>();
    const sharedHydrations = new Map<
      number,
      {
        remaining: number;
        readonly deferred: Deferred.Deferred<SinkProjection, EDASessionStoreError>;
      }
    >();

    const hydrateSinkProjection = (cursor: SequenceNumber, sinkNameForSpan: string) =>
      Effect.gen(function* () {
        const selected = hydrationSlices.get(cursor);
        const reducers = reducerRegistry.reducers.filter((r) => selected?.has(r.name));
        const { state: reduced, reducerStates } = yield* hydrateSessionState(
          store,
          reducers,
          cursor,
        );
        if (reduced.lastSeq !== cursor) {
          return yield* new EDASessionStoreError({
            message: `Sink ${sinkNameForSpan} could not reconstruct its cursor`,
          });
        }
        return {
          reduced: { ...reduced, commandQueues: deriveCommandQueues(reduced) },
          reducerStates,
        } satisfies SinkProjection;
      }).pipe(
        Effect.withSpan("agent.sink.hydrate", {
          attributes: {
            "eda.sink.name": sinkNameForSpan,
            "eda.session.id": session.sessionId,
            "eda.seq.through": cursor,
          },
        }),
        hydrationGate.withPermits(1),
      );

    const makeSinkRunner = Effect.fnUntraced(function* (
      sink: EDASink,
      {
        initialProjection,
        appendDurableBatch,
        appendWithCheckpoint,
        publishEphemeral,
        scope,
      }: EDASinkRunnerStartInput,
    ) {
      // Long-lived fibers capture the head and capabilities, not the initial projection.
      const initialHead = initialProjection.reduced.lastSeq;
      const sinkName = EDASinkName.make(sink.name);
      const storedCheckpoint = yield* checkpointStore.load(sinkName);
      const checkpointRef = yield* SynchronizedRef.make(storedCheckpoint);
      const checkpoint = makeSinkCheckpoint(checkpointStore, sinkName, checkpointRef);
      const slices = sink.state === "none" ? [] : (sink.slices ?? sink.durable?.slices);
      if (sink.state !== "none") {
        const declaredSlices = [...(sink.slices ?? []), ...(sink.durable?.slices ?? [])];
        if (declaredSlices.length > 0) {
          const registeredNames = new Set(reducerRegistry.reducers.map((r) => r.name));
          const unknown = Array.from(
            new Set(declaredSlices.filter((name) => !registeredNames.has(name))),
          );
          if (unknown.length > 0) {
            return yield* Effect.die(
              new Error(
                `Sink "${sink.name}" declared unregistered reducer slice(s): ${unknown.join(", ")}`,
              ),
            );
          }
        }
      }
      const scoped =
        slices === undefined
          ? reducerRegistry
          : makeReducerRegistry(reducerRegistry.reducers.filter((r) => slices.includes(r.name)));
      const selectSlices = (states: EDAReducerStateSnapshot) =>
        slices === undefined
          ? states
          : new Map(scoped.reducers.map((r) => [r.name, states.get(r.name)]));
      const cursor = storedCheckpoint.afterSeq;
      const cursorRef = yield* Ref.make(cursor);
      if (cursor > initialHead) {
        return yield* new EDASessionStoreError({
          message: `Sink ${sink.name} cursor exceeds session head`,
        });
      }
      if (sink.state !== "none" && cursor > 0 && cursor < initialHead) {
        const names = hydrationSlices.get(cursor) ?? new Set<string>();
        for (const r of scoped.reducers) names.add(r.name);
        hydrationSlices.set(cursor, names);
        deferredByCursor.set(cursor, (deferredByCursor.get(cursor) ?? 0) + 1);
      }
      // Keep only an exact projection seed; lagging workers reconstruct in their own scope.
      const state = yield* Ref.make<SinkProjection | undefined>(
        sink.state === "none"
          ? undefined
          : cursor === initialHead
            ? {
                reduced: initialProjection.reduced,
                reducerStates: selectSlices(initialProjection.reducerStates),
              }
            : cursor === 0
              ? { reduced: initialReducedState, reducerStates: scoped.initial }
              : undefined,
      );
      const runnerScope = yield* Scope.fork(scope);
      const inbox = yield* makeSinkInbox(initialHead).pipe(Scope.provide(runnerScope));
      deliveries.push({ sink, inbox });
      let sharedProjectionConsumed = false;
      const ensureProjection = Effect.fnUntraced(function* () {
        const existing = yield* Ref.get(state);
        if (existing !== undefined) return existing;
        sharedProjectionConsumed = true;
        const shareCount = deferredByCursor.get(cursor) ?? 1;
        let hydrated: SinkProjection;
        if (shareCount <= 1) {
          hydrated = yield* hydrateSinkProjection(cursor, sink.name);
        } else {
          let shared = sharedHydrations.get(cursor);
          if (shared === undefined) {
            const deferred = yield* Deferred.make<SinkProjection, EDASessionStoreError>();
            shared = { remaining: shareCount, deferred };
            sharedHydrations.set(cursor, shared);
            const entry = shared;
            const exit = yield* Effect.uninterruptibleMask((restore) =>
              Effect.gen(function* () {
                const outcome = yield* Effect.exit(
                  restore(hydrateSinkProjection(cursor, sink.name)),
                );
                entry.remaining -= 1;
                if (entry.remaining <= 0 || Exit.isFailure(outcome)) {
                  sharedHydrations.delete(cursor);
                }
                yield* Deferred.done(entry.deferred, outcome);
                return outcome;
              }),
            );
            if (Exit.isFailure(exit)) {
              return yield* Effect.failCause(exit.cause);
            }
            hydrated = exit.value;
          } else {
            const entry = shared;
            hydrated = yield* Deferred.await(entry.deferred).pipe(
              Effect.ensuring(
                Effect.sync(() => {
                  entry.remaining -= 1;
                  if (entry.remaining <= 0) sharedHydrations.delete(cursor);
                }),
              ),
            );
          }
        }
        hydrated = { ...hydrated, reducerStates: selectSlices(hydrated.reducerStates) };
        yield* Ref.set(state, hydrated);
        return hydrated;
      });

      const processDurableBatch = Effect.fnUntraced(function* (
        allEvents: ReadonlyArray<CommittedDurableEvent>,
      ) {
        if (allEvents.length === 0) {
          return;
        }

        const currentCursor = yield* Ref.get(cursorRef);
        const fresh = allEvents.filter((entry) => entry.position.seq > currentCursor);
        if (fresh.length === 0) {
          return;
        }

        const durable = sink.durable;
        const last = fresh.at(-1);
        if (last === undefined) return;
        const throughSeq = last.position.seq;
        let pruned: Map<CommandId, CommandRecord> | undefined;
        const nextProjection =
          sink.state === "none"
            ? undefined
            : yield* Effect.gen(function* () {
                const current = yield* ensureProjection();
                return {
                  reduced: foldFrameworkBatch(current.reduced, fresh, {
                    onPrunedCommand: (record) =>
                      (pruned ??= new Map()).set(record.commandId, record),
                  }).state,
                  reducerStates: scoped.reduce(current.reducerStates, fresh),
                };
              });
        const eventsForSink =
          durable === undefined ? [] : filterInterested(fresh, durable.interests);

        const staged: Array<AdmittedAppEvent> = [];
        let draft: SerializedSinkState | undefined;
        if (durable !== undefined && eventsForSink.length > 0) {
          yield* Effect.gen(function* () {
            const deliveryCheckpoint: EDASinkCheckpoint = {
              get: (schema, initial) =>
                Effect.flatMap(backgroundSinkWork, (background) =>
                  background || draft === undefined
                    ? checkpoint.get(schema, initial)
                    : decodeSinkState(schema, draft.state),
                ),
              save: (schema, state) =>
                Effect.flatMap(backgroundSinkWork, (background) =>
                  background
                    ? checkpoint.save(schema, state)
                    : encodeSinkState(schema, state).pipe(
                        Effect.tap((encoded) =>
                          Effect.sync(() => {
                            draft = {
                              formatVersion: sinkCheckpointFormatVersion,
                              updatedAtMs: Date.now(),
                              state: encoded,
                            };
                          }),
                        ),
                        Effect.asVoid,
                      ),
                ),
            };
            const rawBatch: EDASinkRawDurableBatch = {
              allEvents: fresh,
              events: eventsForSink,
              throughSeq,
            };
            const context = baseContext(
              sink.name,
              staged,
              publishEphemeral,
              runnerScope,
              deliveryCheckpoint,
            );
            const delivery = Effect.gen(function* () {
              if (sink.durable === undefined) return;
              if (sink.state === "none") return yield* sink.durable.process(rawBatch, context);
              // The projected branch owns both construction and delivery of these fields.
              if (nextProjection === undefined)
                return yield* Effect.die("Projected sink missing its projection");
              return yield* sink.durable.process(
                {
                  ...rawBatch,
                  stateAfter: nextProjection.reduced,
                  reducerStates: nextProjection.reducerStates,
                },
                {
                  ...context,
                  lookupCommand: (id) => {
                    const record = nextProjection.reduced.commands.get(id) ?? pruned?.get(id);
                    return record === undefined
                      ? store.loadCommandRecord(id)
                      : Effect.succeed(record);
                  },
                },
              );
            });
            const ack = yield* delivery;
            if (ack?._tag === "Halt") return yield* Effect.fail(ack);
            yield* annotateEdaSpan({ "eda.sink.staged_events": staged.length });
          }).pipe(
            Effect.withSpan("agent.sink.drain", {
              attributes: {
                "eda.sink.name": sink.name,
                "eda.sink.cursor.before": currentCursor,
                "eda.sink.events.read": fresh.length,
                "eda.sink.events.interested": eventsForSink.length,
                "eda.sink.cursor.after": throughSeq,
              },
            }),
          );
        }

        yield* SynchronizedRef.modifyEffect(checkpointRef, (previous) =>
          Effect.gen(function* () {
            const payload = draft ?? previous.payload;
            if (
              atomic &&
              appendWithCheckpoint !== undefined &&
              (staged.length > 0 || draft !== undefined)
            ) {
              yield* appendWithCheckpoint(staged, { sinkName, afterSeq: throughSeq, payload });
            } else {
              if (staged.length > 0) yield* appendDurableBatch(staged);
              yield* checkpointStore.commit(sinkName, throughSeq, payload);
            }
            return [undefined, { afterSeq: throughSeq, payload }] as const;
          }),
        );
        yield* Ref.set(cursorRef, throughSeq);
        yield* Ref.set(state, nextProjection);
      });

      const drainDurablesThrough = Effect.fnUntraced(function* (targetHead: SequenceNumber) {
        const currentCursor = yield* Ref.get(cursorRef);
        if (currentCursor >= targetHead) return;
        const allEvents = yield* readCursorBatchThrough(
          store,
          currentCursor,
          targetHead,
          sink.durable?.batchSize,
        );
        if (allEvents.length === 0) {
          return yield* new EDASessionStoreError({
            message: `Sink ${sink.name} could not read its durable backlog`,
          });
        }
        yield* processDurableBatch(allEvents);
      });

      const processEphemeral = Effect.fnUntraced(function* (event: PositionedEvent) {
        if (sink.ephemeral === undefined) return;
        if (sink.state !== "none") yield* ensureProjection();
        yield* sink.ephemeral
          .process(event, baseContext(sink.name, [], publishEphemeral, runnerScope, checkpoint))
          .pipe(
            Effect.catchCause((cause) =>
              Cause.hasInterruptsOnly(cause)
                ? Effect.failCause(cause)
                : Effect.logError("EDA sink ephemeral projection failed", {
                    cause: Cause.pretty(cause),
                    sink: sink.name,
                  }),
            ),
          );
      });

      const runLoop = Effect.forever(
        Effect.gen(function* () {
          const currentCursor = yield* Ref.get(cursorRef);
          const work = yield* inbox.poll(currentCursor);
          if (work === undefined) {
            yield* inbox.awaitWork;
            return;
          }
          yield* keepAlive.withActiveWork(
            `sink:${sink.name}`,
            work._tag === "Durable"
              ? drainDurablesThrough(work.throughSeq)
              : processEphemeral(work.event),
          );
          yield* Effect.yieldNow;
        }),
      ).pipe(
        Effect.catchTag("Halt", (halt) =>
          Effect.logWarning("EDA durable sink halted", { sink: sink.name, reason: halt.reason }),
        ),
        Effect.catchCause((cause) =>
          Cause.hasInterruptsOnly(cause)
            ? Effect.failCause(cause)
            : Effect.logError("EDA sink runner failed", {
                cause: Cause.pretty(cause),
                sink: sink.name,
              }),
        ),
      );

      return {
        runLoop: runLoop.pipe(
          Effect.ensuring(
            Effect.gen(function* () {
              const i = deliveries.findIndex((d) => d.inbox === inbox);
              if (i >= 0) deliveries.splice(i, 1);
              if (
                sink.state !== "none" &&
                cursor > 0 &&
                cursor < initialHead &&
                !sharedProjectionConsumed
              ) {
                const pending = sharedHydrations.get(cursor);
                if (pending !== undefined) {
                  pending.remaining -= 1;
                  if (pending.remaining <= 0) sharedHydrations.delete(cursor);
                }
              }
              yield* Scope.close(runnerScope, Exit.void);
            }),
          ),
        ),
        initialization:
          sink.state === "none"
            ? "raw"
            : cursor === initialHead
              ? "reused"
              : cursor > 0
                ? "deferred"
                : "empty",
      };
    });

    return {
      sinks,
      startSinkRunners: Effect.fnUntraced(function* (input: EDASinkRunnerStartInput) {
        const wasStarted = yield* Ref.getAndSet(started, true);
        if (wasStarted) {
          return;
        }
        const runners = yield* Effect.gen(function* () {
          const runners = yield* Effect.forEach(sinks, (sink) => makeSinkRunner(sink, input), {
            concurrency: 1,
          });
          yield* Effect.annotateCurrentSpan({
            "eda.sinks.raw": runners.filter((runner) => runner.initialization === "raw").length,
            "eda.sinks.reused": runners.filter((runner) => runner.initialization === "reused")
              .length,
            "eda.sinks.deferred": runners.filter((runner) => runner.initialization === "deferred")
              .length,
            "eda.sinks.empty": runners.filter((runner) => runner.initialization === "empty").length,
          });
          return runners;
        }).pipe(
          Effect.withSpan("agent.sinks.initialize", {
            attributes: {
              sessionId: session.sessionId,
              "eda.session.id": session.sessionId,
              "eda.seq.head": input.initialProjection.reduced.lastSeq,
              "eda.sinks.count": sinks.length,
            },
          }),
        );
        // Catch-up can append events. Register every inbox before starting any delivery fiber.
        yield* Effect.forEach(
          runners,
          (runner) => runner.runLoop.pipe(Effect.forkIn(input.scope)),
          {
            discard: true,
          },
        );
      }),
      notifyDurableHeadAdvanced: (head) =>
        Effect.forEach(deliveries, ({ inbox }) => inbox.notify(head), { discard: true }),
      publishEphemeralToSinks: (event) =>
        Effect.forEach(
          deliveries,
          ({ sink, inbox }) => {
            if (
              sink.ephemeral === undefined ||
              !matchesInterest(event.event, sink.ephemeral.interests)
            )
              return Effect.void;
            return Effect.gen(function* () {
              const accepted = yield* inbox.offerEphemeral(event);
              if (!accepted) {
                yield* Effect.logWarning("EDA sink ephemeral buffer full", { sink: sink.name });
              }
            }).pipe(
              Effect.catchTag("SinkEphemeralEncodingError", (error) =>
                Effect.logWarning("EDA sink ephemeral serialization failed", {
                  cause: error.cause,
                  sink: sink.name,
                }),
              ),
            );
          },
          { discard: true },
        ),
    } satisfies EDASinkRegistryShape;
  });

const makeSinkCheckpoint = (
  store: SinkCheckpointStoreShape,
  sinkName: EDASinkName,
  checkpointRef: SynchronizedRef.SynchronizedRef<StoredSinkCheckpoint>,
): EDASinkCheckpoint => ({
  get: (schema, initial) =>
    SynchronizedRef.get(checkpointRef).pipe(
      Effect.flatMap((checkpoint) => {
        const serialized = serializedSinkState(checkpoint.payload);
        return serialized === undefined
          ? Effect.succeed(initial)
          : decodeSinkState(schema, serialized.state);
      }),
    ),
  save: (schema, state) =>
    encodeSinkState(schema, state).pipe(
      Effect.flatMap((encoded) => {
        const payload: SerializedSinkState = {
          formatVersion: sinkCheckpointFormatVersion,
          state: encoded,
          updatedAtMs: Date.now(),
        };
        return SynchronizedRef.modifyEffect(checkpointRef, (checkpoint) =>
          store.saveState(sinkName, payload).pipe(
            Effect.as([
              undefined,
              {
                afterSeq: checkpoint.afterSeq,
                payload,
              },
            ] as const),
          ),
        );
      }),
    ),
});

const serializedSinkState = (payload: unknown): SerializedSinkState | undefined => {
  if (
    typeof payload !== "object" ||
    payload === null ||
    !("formatVersion" in payload) ||
    payload.formatVersion !== sinkCheckpointFormatVersion ||
    !("state" in payload) ||
    !("updatedAtMs" in payload) ||
    typeof payload.updatedAtMs !== "number"
  ) {
    return undefined;
  }
  return {
    formatVersion: sinkCheckpointFormatVersion,
    state: payload.state,
    updatedAtMs: payload.updatedAtMs,
  };
};

const decodeSinkState = <State>(
  schema: Schema.Codec<State, unknown, never, never>,
  encoded: unknown,
): Effect.Effect<State, EDASessionStoreError> =>
  Effect.try({
    try: () => Schema.decodeUnknownSync(schema)(encoded),
    catch: (cause) => sinkCheckpointCodecError("decoding", cause),
  });

const encodeSinkState = <State>(
  schema: Schema.Codec<State, unknown, never, never>,
  state: State,
): Effect.Effect<unknown, EDASessionStoreError> =>
  Effect.try({
    try: () => Schema.encodeUnknownSync(schema)(state),
    catch: (cause) => sinkCheckpointCodecError("encoding", cause),
  });

const sinkCheckpointCodecError = (operation: string, cause: unknown) =>
  new EDASessionStoreError({
    message:
      cause instanceof Error
        ? `${operation} sink checkpoint: ${cause.message}`
        : `${operation} sink checkpoint: ${String(cause)}`,
  });

const sinkBatchByteBudget = 4 * 1024 * 1024;

const utf8ByteLength = (text: string): number => {
  let bytes = 0;
  for (let i = 0; i < text.length; i += 1) {
    const code = text.charCodeAt(i);
    if (code <= 0x7f) {
      bytes += 1;
    } else if (code <= 0x7ff) {
      bytes += 2;
    } else if (code >= 0xd800 && code <= 0xdbff && i + 1 < text.length) {
      const next = text.charCodeAt(i + 1);
      if (next >= 0xdc00 && next <= 0xdfff) {
        bytes += 4;
        i += 1;
      } else {
        bytes += 3;
      }
    } else {
      bytes += 3;
    }
  }
  return bytes;
};

const estimateEventBytes = (entry: CommittedDurableEvent): number => {
  const payload = entry.event.payload;
  if (typeof payload === "string") return utf8ByteLength(payload);
  try {
    const serialized = JSON.stringify(payload);
    return serialized === undefined ? 0 : utf8ByteLength(serialized);
  } catch {
    return 0;
  }
};

const readCursorBatchThrough = (
  store: EDASessionStoreShape,
  afterSeq: SequenceNumber,
  throughSeq: SequenceNumber,
  batchSize = defaultBatchSize,
) =>
  Effect.suspend(() => {
    const batch: CommittedDurableEvent[] = [];
    let bytes = 0;
    return store.eventsAfter(afterSeq).pipe(
      Stream.takeWhile((event) => {
        if (event.position.seq > throughSeq || batch.length >= batchSize) return false;
        const nextBytes = estimateEventBytes(event);
        if (batch.length > 0 && bytes + nextBytes > sinkBatchByteBudget) return false;
        batch.push(event);
        bytes += nextBytes;
        return true;
      }),
      Stream.runDrain,
      Effect.as(batch as ReadonlyArray<CommittedDurableEvent>),
    );
  });

const filterInterested = (
  events: ReadonlyArray<CommittedDurableEvent>,
  interests: EDASinkInterests | undefined,
): ReadonlyArray<CommittedDurableEvent> =>
  events.filter(
    (entry) =>
      interests === undefined ||
      interests === "*" ||
      selectCommittedEvent(interests, entry) !== undefined,
  );

const matchesInterest = (
  event: import("../types/events").EventEnvelope,
  interests:
    | "*"
    | Schema.Codec<import("../types/events").EventEnvelope, unknown, never, never>
    | undefined,
): boolean => interests === undefined || interests === "*" || Schema.is(interests)(event);
