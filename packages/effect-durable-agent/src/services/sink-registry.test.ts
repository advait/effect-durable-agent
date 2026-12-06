import { durableEventEnvelope } from "../types/events/durable";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as Tracer from "effect/Tracer";
import * as Prompt from "effect/ai/Prompt";
import * as Response from "effect/ai/Response";
import { describe, expect, it } from "vite-plus/test";

import { SubmitMessageCommand } from "../types/commands";
import { CommandId, EventId, SessionId, SequenceNumber } from "../types/core";
import {
  DurableEventEnvelope,
  EventNamespace,
  EventType,
  EventDedupeKey,
  UnixEpochMillis,
  effectDurableAgentNamespace,
  schemaV1,
  assistantMessageCommittedEventType,
  textDeltaEventType,
} from "../types/events";
import { EDARuntime, type EDARuntimeShape } from "./runtime";
import { sequentialUuidV7 } from "./id-generator";
import { EDAKeepAlive } from "./keep-alive";
import { EDAReducer, getEDAReducerState } from "./reducer-registry";
import { EDASink } from "./sink-registry";
import { EDASinkName, SinkCheckpointStore } from "./sink-checkpoint-store";
import { makeEdaTestLayer } from "../testkit/layers";
import { makeEdaExportingTracer, type EDAExportedSpan } from "./tracing";

const SESSION_ID = SessionId.make("018f6bd5-2f2a-7b1e-8f1a-1f2e3d4c5b6a");
const COMMAND_ID = CommandId.make("018f6bd5-2f2a-7b1e-8f1b-1f2e3d4c5b6a");
const SECOND_COMMAND_ID = CommandId.make("018f6bd5-2f2a-7b1e-8f1c-1f2e3d4c5b6a");
const EXAMPLE_INBOX = EventNamespace.make("example.inbox");

const modelSelection = { provider: "test", modelId: "test-model" };

const command = (commandId: CommandId, text: string) =>
  new SubmitMessageCommand({
    commandId,
    disposition: "queue",
    content: [Prompt.textPart({ text })],
  });

const finishStream = Stream.make(
  Response.makePart("text-delta", { id: "text-1", delta: "assistant reply" }),
  Response.makePart("finish", {
    reason: "stop",
    usage: new Response.Usage({
      inputTokens: { uncached: undefined, total: 1, cacheRead: undefined, cacheWrite: undefined },
      outputTokens: { total: 1, text: undefined, reasoning: undefined },
    }),
    response: undefined,
  }),
);

const appEvent = (input: {
  readonly id: number;
  readonly type: string;
  readonly payload: unknown;
}) =>
  DurableEventEnvelope.make({
    namespace: EXAMPLE_INBOX,
    type: EventType.make(input.type),
    schemaVersion: schemaV1,
    durability: "durable",
    eventId: EventId.make(sequentialUuidV7(input.id)),
    sessionId: SESSION_ID,
    createdAtMs: UnixEpochMillis.make(1_715_000_000_000),
    payload: input.payload,
  });

const replayAll = (runtime: EDARuntimeShape) =>
  Effect.gen(function* () {
    const snapshot = yield* runtime.snapshot();
    const replay = yield* runtime.eventsAfter(SequenceNumber.make(0));
    return Array.from(yield* replay.pipe(Stream.take(snapshot.state.lastSeq), Stream.runCollect));
  });

const waitUntil = (label: string, predicate: () => Effect.Effect<boolean>): Effect.Effect<void> =>
  Effect.gen(function* () {
    for (let attempt = 0; attempt < 100; attempt++) {
      if (yield* predicate()) {
        return;
      }
      yield* Effect.yieldNow;
    }
    return yield* Effect.die(new Error(`Timed out waiting for ${label}`));
  });

const waitUntilSync = (label: string, predicate: () => boolean): Effect.Effect<void> =>
  waitUntil(label, () => Effect.sync(predicate));

const waitUntilWithSleep = (label: string, predicate: () => boolean): Effect.Effect<void> =>
  Effect.gen(function* () {
    for (let attempt = 0; attempt < 250; attempt++) {
      if (predicate()) {
        return;
      }
      yield* Effect.sleep("25 millis");
    }
    return yield* Effect.die(new Error(`Timed out waiting for ${label}`));
  });

describe("EDASinkRegistry", () => {
  it("submits commands and app durable events in one ordered batch", async () => {
    const inbound = appEvent({
      id: 9_001,
      type: "ExternalMessageReceived",
      payload: { commandId: COMMAND_ID, externalMessageId: "message-1" },
    });

    const program = Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        const committed = yield* runtime.submit([command(COMMAND_ID, "hello from inbox"), inbound]);
        yield* runtime.blockOnCommand(COMMAND_ID, committed[0]!.position.seq);
        const events = yield* replayAll(runtime);
        return { committed, events };
      }),
    ).pipe(
      Effect.provide(
        EDARuntime.Live({ modelSelection }).pipe(
          Layer.provideMerge(
            makeEdaTestLayer({
              sessionId: SESSION_ID,
              parts: finishStream,
            }),
          ),
        ),
      ),
    );

    const { committed, events } = await Effect.runPromise(program);

    expect(committed.map((entry) => durableEventEnvelope(entry.event).type)).toEqual([
      "CommandAdmitted",
      "UserMessageSubmitted",
      "ExternalMessageReceived",
    ]);
    expect(events.map((entry) => durableEventEnvelope(entry.event).type).slice(0, 3)).toEqual([
      "CommandAdmitted",
      "UserMessageSubmitted",
      "ExternalMessageReceived",
    ]);
  });

  it("exposes custom app reducers for command-adjacent app events", async () => {
    type InboundReducerState = {
      readonly externalMessageByCommandId: ReadonlyMap<string, string>;
    };
    const inboundReducer = EDAReducer.make<InboundReducerState>({
      name: "example.inbox",
      initial: { externalMessageByCommandId: new Map() },
      stateSchema: Schema.Struct({
        externalMessageByCommandId: Schema.ReadonlyMap(Schema.String, Schema.String),
      }),
      reduce: (state, event) => {
        if (
          event.event.namespace !== "__foreign" ||
          event.event.envelope.type !== "ExternalMessageReceived"
        ) {
          return state;
        }
        const payload = durableEventEnvelope(event.event).payload as {
          readonly commandId: string;
          readonly externalMessageId: string;
        };
        return {
          externalMessageByCommandId: new Map(state.externalMessageByCommandId).set(
            payload.commandId,
            payload.externalMessageId,
          ),
        };
      },
    });
    const observed: Array<string | undefined> = [];
    const sink: EDASink = {
      name: "test.reducer-reader",
      durable: {
        interests: eventInterest("TurnCompleted"),
        process: (batch) =>
          Effect.sync(() => {
            observed.push(
              getEDAReducerState(
                batch.reducerStates,
                inboundReducer,
              ).externalMessageByCommandId.get(COMMAND_ID),
            );
          }),
      },
    };
    const inbound = appEvent({
      id: 9_003,
      type: "ExternalMessageReceived",
      payload: { commandId: COMMAND_ID, externalMessageId: "message-3" },
    });

    const program = Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        const committed = yield* runtime.submit([command(COMMAND_ID, "hello"), inbound]);
        yield* runtime.blockOnCommand(COMMAND_ID, committed[0]!.position.seq);
        yield* waitUntilSync("reducer sink observation", () => observed.length > 0);
      }),
    ).pipe(
      Effect.provide(
        EDARuntime.Live({ modelSelection }).pipe(
          Layer.provideMerge(
            makeEdaTestLayer({
              sessionId: SESSION_ID,
              parts: finishStream,
              reducers: [inboundReducer],
              sinks: [sink],
            }),
          ),
        ),
      ),
    );

    await Effect.runPromise(program);

    expect(observed).toEqual(["message-3"]);
  });

  it("does not block command completion on slow durable sinks", async () => {
    let activeLeases = 0;
    let activeDuringSink = 0;
    let sinkStarted = false;
    const sink: EDASink = {
      name: "test.slow-final-reply-sink",
      durable: {
        interests: eventInterest("AssistantMessageCommitted"),
        process: () =>
          Effect.gen(function* () {
            sinkStarted = true;
            return yield* Effect.never;
          }),
      },
    };

    const keepAliveLayer = Layer.succeed(EDAKeepAlive, {
      withActiveWork: (_label, effect) =>
        Effect.acquireUseRelease(
          Effect.sync(() => {
            activeLeases += 1;
          }),
          () => effect,
          () =>
            Effect.sync(() => {
              activeLeases -= 1;
            }),
        ),
    });

    const program = Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        const terminal = yield* runtime.submitAndBlock(command(COMMAND_ID, "hello"));
        yield* waitUntilSync("slow sink startup", () => sinkStarted && activeLeases > 0);
        activeDuringSink = activeLeases;
        return terminal;
      }),
    ).pipe(
      Effect.provide(
        EDARuntime.Live({ modelSelection }).pipe(
          Layer.provideMerge(
            makeEdaTestLayer({
              sessionId: SESSION_ID,
              keepAliveLayer,
              parts: finishStream,
              sinks: [sink],
            }),
          ),
        ),
      ),
    );

    const terminal = await Effect.runPromise(program);

    expect(terminal.event.type).toBe("CommandCompleted");
    expect(activeDuringSink).toBe(1);
    expect(activeLeases).toBe(0);
  });

  it("serializes durable and ephemeral callbacks for mixed sinks", async () => {
    const observed: string[] = [];
    const sink: EDASink = {
      name: "test.mixed-live-slack-like-sink",
      durable: {
        interests: eventInterest(assistantMessageCommittedEventType),
        process: () =>
          Effect.sync(() => {
            observed.push("durable-final");
          }),
      },
      ephemeral: {
        interests: Schema.Struct({
          ...DurableEventEnvelope.fields,
          durability: Schema.Literal("ephemeral"),
          type: Schema.Literal(textDeltaEventType),
        }),
        process: () =>
          Effect.gen(function* () {
            observed.push("ephemeral-start");
            yield* Effect.sleep("50 millis");
            observed.push("ephemeral-end");
          }),
      },
    };

    const program = Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        yield* runtime.submitAndBlock(command(COMMAND_ID, "hello"));
        yield* waitUntilWithSleep("mixed sink durable final", () =>
          observed.includes("durable-final"),
        );
      }),
    ).pipe(
      Effect.provide(
        EDARuntime.Live({ modelSelection }).pipe(
          Layer.provideMerge(
            makeEdaTestLayer({
              sessionId: SESSION_ID,
              clock: "live",
              parts: finishStream,
              sinks: [sink],
            }),
          ),
        ),
      ),
    );

    await Effect.runPromise(program);

    expect(observed).toEqual(["ephemeral-start", "ephemeral-end", "durable-final"]);
  });

  it("processes a filtered durable sink on TurnCompleted and advances through uninterested events", async () => {
    const processed: Array<ReadonlyArray<string>> = [];
    const sink: EDASink = {
      name: "test.turn-summary-sink",
      durable: {
        interests: eventInterest("TurnCompleted"),
        process: (batch) =>
          Effect.sync(() => {
            processed.push(batch.events.map((entry) => durableEventEnvelope(entry.event).type));
          }),
      },
    };

    const program = Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        yield* runtime.submitAndBlock(command(COMMAND_ID, "hello"));
        yield* waitUntilSync("turn summary sink", () => processed.length > 0);
      }),
    ).pipe(
      Effect.provide(
        EDARuntime.Live({ modelSelection }).pipe(
          Layer.provideMerge(
            makeEdaTestLayer({
              sessionId: SESSION_ID,
              parts: finishStream,
              sinks: [sink],
            }),
          ),
        ),
      ),
    );

    await Effect.runPromise(program);

    expect(processed).toEqual([["TurnCompleted"]]);
  });

  it("advances through uninterested events without emitting an empty drain span", async () => {
    const processed: Array<ReadonlyArray<string>> = [];
    const spans: Array<EDAExportedSpan> = [];
    const sink: EDASink = {
      name: "test.external-marker-sink",
      durable: {
        interests: eventInterest("ExternalMarker"),
        process: (batch) =>
          Effect.sync(() => {
            processed.push(batch.allEvents.map((entry) => durableEventEnvelope(entry.event).type));
          }),
      },
    };

    const LayerWithTracing = Layer.merge(
      makeEdaTestLayer({
        sessionId: SESSION_ID,
        clock: "live",
        parts: finishStream,
        sinks: [sink],
      }),
      Layer.succeed(
        Tracer.Tracer,
        makeEdaExportingTracer((span) => spans.push(span)),
      ),
    );
    const RuntimeLayer = EDARuntime.Live({ modelSelection }).pipe(
      Layer.provideMerge(LayerWithTracing),
    );
    const program = Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        const checkpointStore = yield* SinkCheckpointStore;
        yield* runtime.submitAndBlock(command(COMMAND_ID, "hello"));
        const afterFirst = yield* runtime.snapshot();
        yield* waitUntil("uninterested cursor advance", () =>
          checkpointStore
            .load(EDASinkName.make(sink.name))
            .pipe(Effect.map((checkpoint) => checkpoint.afterSeq >= afterFirst.state.lastSeq)),
        );
        const drainSpansBeforeInterestedEvent = spans.filter(
          (span) => span.name === "agent.sink.drain",
        ).length;
        yield* runtime.submit([
          appEvent({ id: 9_004, type: "ExternalMarker", payload: { marker: "ready" } }),
        ]);
        yield* waitUntilSync("external marker sink", () => processed.length > 0);
        return drainSpansBeforeInterestedEvent;
      }),
    ).pipe(Effect.provide(RuntimeLayer));

    const drainSpansBeforeInterestedEvent = await Effect.runPromise(program);

    expect(drainSpansBeforeInterestedEvent).toBe(0);
    expect(processed).toEqual([["ExternalMarker"]]);
  });

  it.each(["defect", "halt"] as const)(
    "holds the cursor and discards staged events on %s",
    async (mode) => {
      let calls = 0;
      let leases = 0;
      let releases = 0;
      const sink: EDASink = {
        name: "test.defective-marker-sink",
        durable: {
          interests: eventInterest("ExternalMarker"),
          process: (_batch, ctx) =>
            Effect.gen(function* () {
              yield* ctx.stageDurable(appEvent({ id: 9_008, type: "Discarded", payload: {} }));
              calls += 1;
              if (mode === "defect") return yield* Effect.die(new Error("unexpected sink defect"));
              return EDASink.halt("operator requested");
            }),
        },
      };

      const program = Effect.scoped(
        Effect.gen(function* () {
          const runtime = yield* EDARuntime;
          const checkpointStore = yield* SinkCheckpointStore;
          const committed = yield* runtime.submit([
            appEvent({ id: 9_005, type: "ExternalMarker", payload: { marker: "defect" } }),
          ]);
          const markerSeq = committed[0]!.position.seq;
          yield* waitUntil("sink lease release", () =>
            Effect.succeed(calls === 1 && releases === 1 && leases === 0),
          );
          expect((yield* replayAll(runtime)).some((e) => e.event.type === "Discarded")).toBe(false);
          const cursor = (yield* checkpointStore.load(EDASinkName.make(sink.name))).afterSeq;
          return { cursor, markerSeq };
        }),
      ).pipe(
        Effect.provide(
          EDARuntime.Live({ modelSelection }).pipe(
            Layer.provideMerge(
              makeEdaTestLayer({
                sessionId: SESSION_ID,
                clock: "live",
                sinks: [sink],
                keepAliveLayer: Layer.succeed(EDAKeepAlive, {
                  withActiveWork: (label, effect) =>
                    label === "sink:" + sink.name
                      ? Effect.sync(() => {
                          leases++;
                        }).pipe(
                          Effect.andThen(effect),
                          Effect.ensuring(
                            Effect.sync(() => {
                              leases--;
                              releases++;
                            }),
                          ),
                        )
                      : effect,
                }),
              }),
            ),
          ),
        ),
      );

      const result = await Effect.runPromise(program);

      expect(calls).toBe(1);
      expect(result.cursor).toBeLessThan(result.markerSeq);
    },
  );

  it("persists typed sink state independently from cursor advancement", async () => {
    const CounterCheckpoint = Schema.Struct({ count: Schema.Number });
    const observed: Array<number> = [];
    const sink: EDASink = {
      name: "test.checkpoint-state",
      durable: {
        interests: eventInterest("ExternalMarker"),
        process: (_batch, ctx) =>
          Effect.gen(function* () {
            const current = yield* ctx.checkpoint.get(CounterCheckpoint, { count: 0 });
            observed.push(current.count);
            yield* ctx.checkpoint.save(CounterCheckpoint, { count: current.count + 1 });
          }).pipe(Effect.orDie),
      },
    };

    const program = Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        const checkpointStore = yield* SinkCheckpointStore;
        const first = yield* runtime.submit([
          appEvent({ id: 9_006, type: "ExternalMarker", payload: { marker: "first" } }),
        ]);
        const firstSeq = first.at(0)?.position.seq;
        if (firstSeq === undefined) {
          return yield* Effect.die(new Error("missing first committed marker"));
        }
        yield* waitUntil("first checkpoint state", () =>
          checkpointStore
            .load(EDASinkName.make(sink.name))
            .pipe(Effect.map((checkpoint) => checkpoint.afterSeq >= firstSeq)),
        );
        const second = yield* runtime.submit([
          appEvent({ id: 9_007, type: "ExternalMarker", payload: { marker: "second" } }),
        ]);
        const secondSeq = second.at(0)?.position.seq;
        if (secondSeq === undefined) {
          return yield* Effect.die(new Error("missing second committed marker"));
        }
        yield* waitUntil("second checkpoint state", () =>
          checkpointStore
            .load(EDASinkName.make(sink.name))
            .pipe(Effect.map((checkpoint) => checkpoint.afterSeq >= secondSeq)),
        );
        return yield* checkpointStore.load(EDASinkName.make(sink.name));
      }),
    ).pipe(
      Effect.provide(
        EDARuntime.Live({ modelSelection }).pipe(
          Layer.provideMerge(
            makeEdaTestLayer({
              sessionId: SESSION_ID,
              sinks: [sink],
            }),
          ),
        ),
      ),
    );

    const checkpoint = await Effect.runPromise(program);

    expect(observed).toEqual([0, 1]);
    expect(checkpoint.afterSeq).toBeGreaterThan(0);
    expect(checkpoint.payload).toMatchObject({
      formatVersion: 1,
      state: { count: 2 },
    });
  });

  it("commits sink-staged durable events before advancing the sink checkpoint", async () => {
    let deliveredEventId = 9_002;
    const warnings: Array<unknown> = [];
    const captureWarnings = Logger.make(({ logLevel, message }) => {
      if (logLevel === "Warn") warnings.push(message);
    });
    const sink: EDASink = {
      name: "test.final-reply-sink",
      durable: {
        interests: eventInterest("AssistantMessageCommitted"),
        process: (batch, ctx) =>
          Effect.gen(function* () {
            for (const event of batch.events) {
              const payload = durableEventEnvelope(event.event).payload as {
                readonly messageId: string;
              };
              yield* ctx.stageDurable(
                appEvent({
                  id: deliveredEventId++,
                  type: "ExternalReplyDelivered",
                  payload: { assistantMessageId: payload.messageId, externalReplyId: "reply-1" },
                }),
              );
            }
          }),
      },
    };

    const program = Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        yield* runtime.submitAndBlock(command(COMMAND_ID, "hello"));
        yield* waitUntil("first staged delivery", () =>
          replayAll(runtime).pipe(
            Effect.map((events) =>
              events.some(
                (entry) => durableEventEnvelope(entry.event).type === "ExternalReplyDelivered",
              ),
            ),
          ),
        );
        const events = yield* replayAll(runtime);
        yield* runtime.submitAndBlock(command(SECOND_COMMAND_ID, "second"));
        yield* waitUntil("second staged delivery", () =>
          replayAll(runtime).pipe(
            Effect.map(
              (events) =>
                events.filter(
                  (entry) => durableEventEnvelope(entry.event).type === "ExternalReplyDelivered",
                ).length >= 2,
            ),
          ),
        );
        const afterSecond = yield* replayAll(runtime);
        return { events, afterSecond };
      }),
    ).pipe(
      Effect.provide(
        EDARuntime.Live({ modelSelection }).pipe(
          Layer.provideMerge(
            makeEdaTestLayer({
              sessionId: SESSION_ID,
              parts: [finishStream, finishStream],
              sinks: [sink],
            }),
          ),
        ),
      ),
      Effect.provide(Logger.layer([captureWarnings])),
    );

    const { events, afterSecond } = await Effect.runPromise(program);
    const delivered = events.filter(
      (entry) => durableEventEnvelope(entry.event).type === "ExternalReplyDelivered",
    );
    const deliveredAfterSecond = afterSecond.filter(
      (entry) => durableEventEnvelope(entry.event).type === "ExternalReplyDelivered",
    );

    expect(delivered).toHaveLength(1);
    expect(deliveredAfterSecond).toHaveLength(2);
    // Neither staged event carries a dedupe key, so a crash before the cursor commit would
    // duplicate it; the runner says so.
    expect(warnings).toEqual(
      Array.from({ length: 2 }, () => [
        "EDA sink staged a durable event without a dedupeKey",
        {
          sink: "test.final-reply-sink",
          namespace: "example.inbox",
          type: "ExternalReplyDelivered",
        },
      ]),
    );
  });

  it("hands a sink the typed refusal for a staged event, and commits what it staged besides", async () => {
    const refusals: Array<string> = [];
    const sink: EDASink = {
      name: "test.refusal-handling-sink",
      durable: {
        interests: eventInterest("AssistantMessageCommitted"),
        process: (batch, ctx) =>
          Effect.forEach(batch.events, (entry) =>
            Effect.gen(function* () {
              const keyed = (type: string, payload: unknown) => ({
                ...appEvent({ id: 9_100 + entry.position.seq, type, payload }),
                dedupeKey: EventDedupeKey.make(`${type}:${entry.event.eventId}`),
              });
              yield* ctx.stageDurable(keyed("Delivered", { of: entry.event.eventId }));
              const refused = [
                keyed("Dated", { at: new Date(1_715_000_000_000) }),
                { ...keyed("UserMessageCommitted", {}), namespace: effectDurableAgentNamespace },
              ];
              for (const event of refused) {
                yield* ctx
                  .stageDurable(event)
                  .pipe(
                    Effect.catchTag("SessionCommandAdmissionConflict", (conflict) =>
                      Effect.sync(() => refusals.push(conflict.code)),
                    ),
                  );
              }
            }),
          ),
      },
    };
    const program = Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        const checkpointStore = yield* SinkCheckpointStore;
        yield* runtime.submitAndBlock(command(COMMAND_ID, "hello"));
        const head = (yield* runtime.snapshot()).state.lastSeq;
        yield* waitUntil("checkpoint past the reply", () =>
          checkpointStore
            .load(EDASinkName.make(sink.name))
            .pipe(Effect.map((checkpoint) => checkpoint.afterSeq >= head)),
        );
        return yield* replayAll(runtime);
      }),
    ).pipe(
      Effect.provide(
        EDARuntime.Live({ modelSelection }).pipe(
          Layer.provideMerge(
            makeEdaTestLayer({ sessionId: SESSION_ID, parts: [finishStream], sinks: [sink] }),
          ),
        ),
      ),
    );
    const events = await Effect.runPromise(program);
    const types = events.map((entry) => durableEventEnvelope(entry.event).type);
    expect(refusals).toEqual(["payload_not_json", "framework_event"]);
    expect(types.filter((type) => type === "Delivered")).toHaveLength(1);
    expect(types).not.toContain("Dated");
    expect(types).not.toContain("UserMessageCommitted");
  });

  it("holds the cursor when a sink lets a staged-event refusal escape, so nothing it staged is lost", async () => {
    const errors: Array<string> = [];
    const captureErrors = Logger.make(({ logLevel, message }) => {
      if (logLevel === "Error") errors.push(JSON.stringify(message));
    });
    const sink: EDASink = {
      name: "test.refusal-escaping-sink",
      durable: {
        interests: eventInterest("AssistantMessageCommitted"),
        process: (batch, ctx) =>
          Effect.forEach(batch.events, (entry) =>
            Effect.gen(function* () {
              yield* ctx.stageDurable({
                ...appEvent({ id: 9_200, type: "Delivered", payload: { of: entry.event.eventId } }),
                dedupeKey: EventDedupeKey.make(entry.event.eventId),
              });
              yield* ctx.stageDurable(
                appEvent({
                  id: 9_201,
                  type: "Dated",
                  payload: { at: new Date(1_715_000_000_000) },
                }),
              );
            }),
          ),
      },
    };
    const program = Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        const checkpointStore = yield* SinkCheckpointStore;
        yield* runtime.submitAndBlock(command(COMMAND_ID, "hello"));
        yield* waitUntil("refusal logged", () =>
          Effect.sync(() => errors.some((error) => error.includes("is not JSON-native"))),
        );
        // The runtime keeps working: the next command runs to completion.
        yield* runtime.submitAndBlock(command(SECOND_COMMAND_ID, "second"));
        const events = yield* replayAll(runtime);
        const cursor = (yield* checkpointStore.load(EDASinkName.make(sink.name))).afterSeq;
        return { events, cursor };
      }),
    ).pipe(
      Effect.provide(
        EDARuntime.Live({ modelSelection }).pipe(
          Layer.provideMerge(
            makeEdaTestLayer({
              sessionId: SESSION_ID,
              parts: [finishStream, finishStream],
              sinks: [sink],
            }),
          ),
        ),
      ),
      Effect.provide(Logger.layer([captureErrors])),
    );
    const { events, cursor } = await Effect.runPromise(program);
    const firstReply = events.find((entry) => entry.event.type === "AssistantMessageCommitted");
    expect(events.filter((entry) => entry.event.type === "CommandCompleted")).toHaveLength(2);
    // The batch holding the first reply was never acknowledged, so a restart redelivers it.
    expect(cursor).toBeLessThan(firstReply?.position.seq ?? 0);
    const types = events.map((entry) => durableEventEnvelope(entry.event).type);
    expect(types).not.toContain("Delivered");
    expect(types).not.toContain("Dated");
  });
});

/** Schema-selected fixture interest, including application events opaque to the framework. */
const eventInterest = (type: string) =>
  Schema.Struct({ ...DurableEventEnvelope.fields, type: Schema.Literal(type) });
