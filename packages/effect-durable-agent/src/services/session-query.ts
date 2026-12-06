import * as Schema from "effect/Schema";
import { ReducedStateSchema } from "../domain/reduced-state-schema";
import { durableEventEnvelope } from "../types/events/durable";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import { RunRequestOutcome } from "../domain/run-scheduling";
import { effectDurableAgentNamespace } from "../types/events";
import { type RunRequestId, SequenceNumber } from "../types/core";
import { PositionedEvent } from "../types/events";
import { EDASessionStore, EDASessionStoreError } from "./session-store";
import { LiveEventBus } from "./live-event-bus";
import { SessionState } from "./session-state";
import { annotateEdaSpan } from "./tracing";

/** Authoritative live snapshot for one EDA session: reduced state plus app reducer states. */
export const EDASessionSnapshot = Schema.Struct({
  state: ReducedStateSchema,
  reducerStates: Schema.ReadonlyMap(Schema.String, Schema.Unknown),
});
export type EDASessionSnapshot = typeof EDASessionSnapshot.Type;

/** Read-only query facade over authoritative live state and reconnect-safe event streams. */
export interface EDASessionQueryShape {
  /** Reconcile one request against committed facts, including after reducer history pruning. */
  readonly runRequestOutcome: (
    requestId: RunRequestId,
  ) => Effect.Effect<RunRequestOutcome, EDASessionStoreError>;
  /** Read the authoritative live state and app reducer states. */
  readonly snapshot: () => Effect.Effect<EDASessionSnapshot, EDASessionStoreError>;
  /** Backfill durable events after `afterSeq`, then follow live durable/ephemeral events. */
  readonly eventsAfter: (
    afterSeq: SequenceNumber,
  ) => Effect.Effect<
    Stream.Stream<PositionedEvent, EDASessionStoreError>,
    EDASessionStoreError,
    Scope.Scope
  >;
  /** Read one bounded committed durable slice after `afterSeq` plus the committed head. */
  readonly readEventPage: (
    afterSeq: SequenceNumber,
    limit: number,
  ) => Effect.Effect<EDASessionEventPage, EDASessionStoreError>;
}

/** Bounded committed durable event page for pull-based host delivery. */
export interface EDASessionEventPage {
  readonly events: ReadonlyArray<PositionedEvent>;
  readonly head: SequenceNumber;
}

/** Read-only session query facade backed by authoritative SessionState plus durable backfill. */
export class EDASessionQuery extends Context.Service<EDASessionQuery, EDASessionQueryShape>()(
  "@effect-durable-agent/EDASessionQuery",
) {
  static readonly Live = Layer.effect(
    EDASessionQuery,
    Effect.gen(function* () {
      const store = yield* EDASessionStore;
      const liveBus = yield* LiveEventBus;
      const sessionState = yield* SessionState;

      const snapshot = Effect.gen(function* () {
        const data = yield* sessionState.snapshotData();
        return {
          state: data.reduced,
          reducerStates: data.reducerStates,
        } satisfies EDASessionSnapshot;
      });

      return {
        runRequestOutcome: Effect.fn("agent.run.request.outcome")(function* (
          requestId: RunRequestId,
        ) {
          const head = (yield* sessionState.snapshot()).lastSeq;
          let outcome: RunRequestOutcome = { _tag: "Unknown" };
          yield* store.eventsAfter(SequenceNumber.make(0)).pipe(
            Stream.takeWhile((entry) => entry.position.seq <= head),
            Stream.runForEach((entry) =>
              Effect.sync(() => {
                const event = entry.event;
                if (event.namespace !== effectDurableAgentNamespace) return;
                switch (event.type) {
                  case "RunSchedulingRequested":
                    if (event.payload.requestId === requestId) outcome = { _tag: "Waiting" };
                    break;
                  case "RunSchedulingInvalidated":
                    if (event.payload.requestId === requestId) outcome = { _tag: "Invalidated" };
                    break;
                  case "RunSchedulingGranted": {
                    const grant = event.payload;
                    if (grant.requestId === requestId)
                      outcome = { _tag: "Granted", runId: grant.runId, status: "Running" };
                    break;
                  }
                  case "RunCompleted":
                    if (outcome._tag === "Granted" && event.payload.runId === outcome.runId)
                      outcome = { ...outcome, status: "Completed" };
                    break;
                  case "RunFailed":
                    if (outcome._tag === "Granted" && event.payload.runId === outcome.runId)
                      outcome = { ...outcome, status: "Failed" };
                    break;
                  case "RunInterrupted":
                    if (outcome._tag === "Granted" && event.payload.runId === outcome.runId)
                      outcome = { ...outcome, status: "Interrupted" };
                    break;
                }
              }),
            ),
          );
          return outcome;
        }),
        snapshot: () => snapshot,
        eventsAfter: (afterSeq: SequenceNumber) =>
          Effect.gen(function* () {
            const live = yield* liveBus.subscribeQueue();
            const replayHead = (yield* sessionState.snapshot()).lastSeq;
            const replay = store.eventsAfter(afterSeq).pipe(
              Stream.takeWhile((entry) => entry.position.seq <= replayHead),
              Stream.map((entry) =>
                PositionedEvent.make({
                  position: entry.position,
                  event: durableEventEnvelope(entry.event),
                }),
              ),
            );
            const activeTurnReplay = yield* liveBus.activeTurnReplay();
            const pendingLive = (yield* PubSub.takeUpTo(live, Number.POSITIVE_INFINITY)).filter(
              (event) => shouldEmitLiveEvent(event, replayHead),
            );
            const reconnectPrefix: ReadonlyArray<PositionedEvent> = Array.from(
              uniquePositionedEvents([...activeTurnReplay.events, ...pendingLive]),
            ).sort(comparePositionedEvents);
            yield* annotateEdaSpan({
              "eda.seq.after": afterSeq,
              "eda.seq.head": replayHead,
              "eda.live.active_turn_events": activeTurnReplay.events.length,
              "eda.live.active_turn_overflowed": activeTurnReplay.overflowed,
              "eda.live.buffered_events": pendingLive.length,
            });
            const follow: Stream.Stream<PositionedEvent> = Stream.fromEffectRepeat(
              PubSub.take(live),
            ).pipe(Stream.filter((event) => shouldEmitLiveEvent(event, replayHead)));
            // Only the bounded reconnectPrefix can overlap with live follow events; durable
            // history through `replayHead` is already excluded from `follow` by `shouldEmitLiveEvent`.
            const emittedPrefixKeys = new Set<string>();
            const recordPrefixKey = (event: PositionedEvent): boolean => {
              const key = positionedEventKey(event);
              if (emittedPrefixKeys.has(key)) return false;
              emittedPrefixKeys.add(key);
              return true;
            };
            const dedupedFollow = follow.pipe(
              Stream.filter((event) => {
                if (emittedPrefixKeys.size === 0) return true;
                const key = positionedEventKey(event);
                if (emittedPrefixKeys.has(key)) {
                  emittedPrefixKeys.delete(key);
                  return false;
                }
                if (event.event.durability === "durable" && event.position.seq > replayHead) {
                  // Any reconnectPrefix event anchored at or below replayHead can no longer arrive.
                  emittedPrefixKeys.clear();
                }
                return true;
              }),
            );
            if (reconnectPrefix.length === 0) {
              return replay.pipe(Stream.concat(dedupedFollow));
            }
            return Stream.suspend(() => {
              let offset = 0;
              // Ephemerals can be anchored inside the durable prefix. Merge that bounded
              // buffer as rows arrive, leaving SQLite in control of replay page size.
              return replay.pipe(
                Stream.chunks,
                Stream.map((page) => {
                  const merged: PositionedEvent[] = [];
                  for (const durable of page) {
                    let buffered = reconnectPrefix[offset];
                    while (
                      buffered !== undefined &&
                      comparePositionedEvents(buffered, durable) < 0
                    ) {
                      if (recordPrefixKey(buffered)) merged.push(buffered);
                      buffered = reconnectPrefix[++offset];
                    }
                    merged.push(durable);
                  }
                  return merged;
                }),
                Stream.flattenIterable,
                Stream.concat(
                  Stream.suspend(() =>
                    Stream.fromIterable(reconnectPrefix.slice(offset)).pipe(
                      Stream.filter(recordPrefixKey),
                    ),
                  ),
                ),
                Stream.concat(dedupedFollow),
              );
            });
          }).pipe(
            Effect.withSpan("agent.events.follow", {
              attributes: { "eda.seq.after": afterSeq },
            }),
          ),
        readEventPage: (afterSeq: SequenceNumber, limit: number) =>
          Effect.gen(function* () {
            const head = (yield* sessionState.snapshot()).lastSeq;
            if (limit <= 0 || afterSeq >= head) {
              return { events: [], head } satisfies EDASessionEventPage;
            }
            const events = yield* store.eventsAfter(afterSeq).pipe(
              Stream.filter((entry) => entry.position.seq <= head),
              Stream.take(limit),
              Stream.map((entry) =>
                PositionedEvent.make({
                  position: entry.position,
                  event: durableEventEnvelope(entry.event),
                }),
              ),
              Stream.runCollect,
              Effect.map((events) => Array.from(events)),
            );
            return { events, head } satisfies EDASessionEventPage;
          }).pipe(
            Effect.withSpan("agent.events.page", {
              attributes: { "eda.seq.after": afterSeq, "eda.page.limit": limit },
            }),
          ),
      };
    }),
  );
}

const shouldEmitLiveEvent = (event: PositionedEvent, replayHead: SequenceNumber): boolean =>
  event.event.durability === "ephemeral" || event.position.seq > replayHead;

const comparePositionedEvents = (left: PositionedEvent, right: PositionedEvent): number => {
  const seq = left.position.seq - right.position.seq;
  return seq === 0 ? left.position.subSeq - right.position.subSeq : seq;
};

const positionedEventKey = (event: PositionedEvent): string =>
  `${event.position.seq}:${event.position.subSeq}:${event.event.eventId}`;

const uniquePositionedEvents = (
  events: ReadonlyArray<PositionedEvent>,
): ReadonlyArray<PositionedEvent> => {
  const seen = new Set<string>();
  const output: PositionedEvent[] = [];
  for (const event of events) {
    const key = positionedEventKey(event);
    if (seen.has(key)) {
      continue;
    }
    seen.add(key);
    output.push(event);
  }
  return output;
};
