import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as AiError from "effect/ai/AiError";
import * as Prompt from "effect/ai/Prompt";
import * as Response from "effect/ai/Response";
import * as TestClock from "effect/testing/TestClock";
import { describe, expect, it } from "vite-plus/test";

import {
  InferenceId,
  EventId,
  RunId,
  SequenceNumber,
  SessionId,
  ToolCallId,
  TurnId,
} from "../types/core";
import { makeRootEDAEventTrace } from "../types/tracing";
import { ProviderPartId, UnixEpochMillis } from "../types/events";
import { EDASessionStore } from "./session-store";
import { LiveEventBus } from "./live-event-bus";
import {
  InferenceResilienceConfig,
  defaultInferenceResiliencePolicy,
  type InferenceResiliencePolicy,
} from "./inference-resilience";
import { InferenceRunner, type InferenceRunnerStreamPart } from "./inference-runner";
import { SessionState } from "./session-state";
import { makeEdaTestLayer, testNowMs } from "../testkit/layers";

const SESSION_ID = "018f6bd5-2f2a-7b1e-8f1a-1f2e3d4c5b6a";
const RUN_ID = "018f6bd5-2f2a-7b1e-9f1a-1f2e3d4c5b6a";
const TURN_ID = "018f6bd5-2f2a-7b1e-af1a-1f2e3d4c5b6a";
const INFERENCE_ID = "018f6bd5-2f2a-7b1e-bf1a-1f2e3d4c5b6a";
const INFERENCE_STARTED_EVENT_ID = "018f6bd5-2f2a-7b1e-8f2a-1f2e3d4c5b6a";
const TEXT_EVENT_ID = "018f6bd5-2f2a-7b1e-8f3a-1f2e3d4c5b6a";
const INFERENCE_COMPLETED_EVENT_ID = "018f6bd5-2f2a-7b1e-8f4a-1f2e3d4c5b6a";
const ASSISTANT_PARTIAL_MESSAGE_ID = "018f6bd5-2f2a-7b1e-8f4b-1f2e3d4c5b6a";
const ASSISTANT_PARTIAL_EVENT_ID = "018f6bd5-2f2a-7b1e-8f4c-1f2e3d4c5b6a";
const INFERENCE_FAILED_EVENT_ID = "018f6bd5-2f2a-7b1e-8f5a-1f2e3d4c5b6a";
const CREATED_AT_MS = testNowMs;
const generatedId = (offset: number) =>
  `018f6bd5-2f2a-7b1e-${(0x9100 + offset).toString(16)}-1f2e3d4c5b6a`;

const EmptyParams = Schema.Struct({});

const makeTestLayer = (
  ids: ReadonlyArray<string>,
  stream: Stream.Stream<InferenceRunnerStreamPart, unknown>,
  onStreamText?: (input: {
    readonly index: number;
    readonly toolNames: ReadonlyArray<string>;
  }) => void,
) =>
  makeEdaTestLayer({
    sessionId: SessionId.make(SESSION_ID),
    ids,
    parts: stream,
    toolSchemas: new Map([["noop", EmptyParams]]),
    nowMs: CREATED_AT_MS,
    onStreamText,
  });

const inferenceInput = {
  runId: RunId.make(RUN_ID),
  turnId: TurnId.make(TURN_ID),
  inferenceId: InferenceId.make(INFERENCE_ID),
};

const usage = () =>
  new Response.Usage({
    inputTokens: {
      uncached: undefined,
      total: 10,
      cacheRead: undefined,
      cacheWrite: undefined,
    },
    outputTokens: { total: 5, text: undefined, reasoning: undefined },
  });

describe("InferenceRunner", () => {
  it("applies middleware transforms in order, wrapping the resulting provider stream", async () => {
    const seen: unknown[] = [];
    const layer = makeEdaTestLayer({
      sessionId: SessionId.make(SESSION_ID),
      toolSchemas: new Map([["noop", EmptyParams]]),
      parts: Stream.make(
        Response.makePart("finish", { reason: "stop", usage: usage(), response: undefined }),
      ),
      onStreamText: (request) => seen.push(request),
      inferenceMiddleware: [
        {
          beforeInference: (ctx) =>
            Effect.sync(() => {
              expect(ctx.sessionId).toBe(SESSION_ID);
              expect(ctx.state.inferences.has(inferenceInput.inferenceId)).toBe(true);
              return {
                prompt: "transformed",
                toolChoice: { mode: "required", oneOf: ["noop"] },
                wrapStream: (stream) =>
                  stream.pipe(
                    Stream.tap(() =>
                      Effect.sync(() => {
                        seen.push("outer");
                      }),
                    ),
                  ),
              };
            }),
        },
        {
          beforeInference: (ctx) =>
            Effect.sync(() => {
              expect(ctx.prompt).toEqual(Prompt.make("transformed"));
              expect(ctx.toolkit?.tools.noop).toBeDefined();
              return {
                toolkit: undefined,
                wrapStream: (stream) =>
                  stream.pipe(
                    Stream.tap(() =>
                      Effect.sync(() => {
                        seen.push("inner");
                      }),
                    ),
                  ),
              };
            }),
        },
      ],
    });
    const result = await Effect.runPromise(
      Effect.gen(function* () {
        return yield* (yield* InferenceRunner).runInference({
          ...inferenceInput,
          prompt: "before",
          eventSink: yield* SessionState,
        });
      }).pipe(Effect.provide(layer)),
    );
    expect(result.terminal._tag).toBe("InferenceRunFinished");
    expect(seen).toEqual([
      {
        index: 0,
        prompt: Prompt.make("transformed"),
        toolNames: [],
        toolChoice: { mode: "required", oneOf: ["noop"] },
      },
      "inner",
      "outer",
    ]);
  });

  it("consumes a wrapped short-circuit stream without invoking streamText", async () => {
    let calls = 0,
      parts = 0;
    const layer = makeEdaTestLayer({
      sessionId: SessionId.make(SESSION_ID),
      onStreamText: () => {
        calls++;
      },
      inferenceMiddleware: [
        {
          beforeAttempt: ({ attempt }) =>
            Effect.succeed({
              shortCircuit: Stream.make(
                Response.makePart("finish", {
                  reason: "stop",
                  usage: usage(),
                  response: undefined,
                }),
              ),
              wrapStream: (stream) =>
                stream.pipe(
                  Stream.tap(() =>
                    Effect.sync(() => {
                      parts += attempt;
                    }),
                  ),
                ),
            }),
        },
      ],
    });
    const result = await Effect.runPromise(
      Effect.gen(function* () {
        return yield* (yield* InferenceRunner).runInference({
          ...inferenceInput,
          prompt: "test",
          eventSink: yield* SessionState,
        });
      }).pipe(Effect.provide(layer)),
    );
    expect(result.terminal._tag).toBe("InferenceRunFinished");
    expect({ calls, parts }).toEqual({ calls: 0, parts: 1 });
  });

  it("prepares retry prompts from the base prompt and a fresh session snapshot", async () => {
    const attempts: number[] = [],
      heads: number[] = [],
      prompts: Prompt.Prompt[] = [];
    const layer = makeEdaTestLayer({
      sessionId: SessionId.make(SESSION_ID),
      parts: [
        Stream.make(
          Response.makePart("error", { error: { code: "server_is_overloaded", message: "retry" } }),
        ),
        Stream.make(
          Response.makePart("finish", { reason: "stop", usage: usage(), response: undefined }),
        ),
      ],
      onStreamText: ({ prompt }) => prompts.push(prompt),
      inferenceMiddleware: [
        {
          beforeInference: () => Effect.succeed({ prompt: "base" }),
          beforeAttempt: (ctx) => {
            expect(ctx.prompt).toEqual(Prompt.make("base"));
            attempts.push(ctx.attempt);
            heads.push(ctx.state.lastSeq);
            return Effect.succeed({ prompt: `attempt ${ctx.attempt}` });
          },
        },
      ],
      clock: "live",
    });
    const result = await Effect.gen(function* () {
      const state = yield* SessionState;
      const runner = yield* InferenceRunner;
      const run = yield* Effect.forkChild(
        runner.runInference({ ...inferenceInput, prompt: "initial", eventSink: state }),
      );
      yield* Effect.yieldNow;
      expect(attempts).toEqual([1]);
      yield* state.appendDurable({
        namespace: "test",
        type: "Changed",
        schemaVersion: 1,
        durability: "durable",
        sessionId: SessionId.make(SESSION_ID),
        eventId: EventId.make("018f6bd5-2f2a-7b1e-8f1d-1f2e3d4c5b6a"),
        createdAtMs: UnixEpochMillis.make(1),
        trace: makeRootEDAEventTrace(),
        payload: {},
      });
      yield* TestClock.adjust(Duration.seconds(2));
      return yield* Fiber.join(run);
    }).pipe(
      Effect.provide(
        Layer.mergeAll(
          layer,
          TestClock.layer(),
          Layer.succeed(InferenceResilienceConfig, {
            ...defaultInferenceResiliencePolicy,
            jitter: false,
          }),
        ),
      ),
      Effect.runPromise,
    );
    expect(result.terminal._tag).toBe("InferenceRunFinished");
    expect(attempts).toEqual([1, 2]);
    expect(heads).toEqual([1, 2]);
    expect(prompts).toEqual([Prompt.make("attempt 1"), Prompt.make("attempt 2")]);
  });

  it("records a typed middleware failure before attempting the provider", async () => {
    let calls = 0;
    const layer = makeEdaTestLayer({
      sessionId: SessionId.make(SESSION_ID),
      parts: Stream.empty,
      onStreamText: () => {
        calls++;
      },
      inferenceMiddleware: [
        {
          beforeInference: () =>
            Effect.fail(
              AiError.make({
                module: "test",
                method: "beforeInference",
                reason: new AiError.RateLimitError({ retryAfter: Duration.seconds(1) }),
              }),
            ),
        },
      ],
    });
    const result = await Effect.runPromise(
      Effect.gen(function* () {
        return yield* (yield* InferenceRunner).runInference({
          ...inferenceInput,
          prompt: "before",
          eventSink: yield* SessionState,
        });
      }).pipe(Effect.provide(layer)),
    );
    expect(calls).toBe(0);
    expect(result.terminal).toMatchObject({
      _tag: "InferenceRunFailed",
      committed: [{ event: { type: "InferenceFailed" } }],
    });
  });

  it("passes registered tools to the provider while retaining EDA execution ownership", async () => {
    const stream = Stream.make(
      Response.makePart("finish", { reason: "stop", usage: usage(), response: undefined }),
    );
    const streamCalls: Array<{
      readonly index: number;
      readonly toolNames: ReadonlyArray<string>;
    }> = [];
    const program = Effect.gen(function* () {
      const runner = yield* InferenceRunner;
      const sessionState = yield* SessionState;
      return yield* runner.runInference({
        ...inferenceInput,
        prompt: "hello",
        eventSink: sessionState,
      });
    }).pipe(
      Effect.provide(
        makeTestLayer(
          [INFERENCE_STARTED_EVENT_ID, INFERENCE_COMPLETED_EVENT_ID],
          stream,
          ({ index, toolNames }) => streamCalls.push({ index, toolNames }),
        ),
      ),
    );

    await Effect.runPromise(program);

    expect(streamCalls).toEqual([{ index: 0, toolNames: ["noop"] }]);
  });

  it("commits inference start and delegates provider stream parts to the inference writer", async () => {
    const stream = Stream.make(
      Response.makePart("text-delta", { id: "text-1", delta: "hello" }),
      Response.makePart("finish", { reason: "stop", usage: usage(), response: undefined }),
    );
    const program = Effect.scoped(
      Effect.gen(function* () {
        const liveBus = yield* LiveEventBus;
        const runner = yield* InferenceRunner;
        const liveStream = yield* liveBus.subscribe();
        const liveFiber = yield* liveStream.pipe(
          Stream.take(4),
          Stream.runCollect,
          Effect.forkScoped,
        );
        const sessionState = yield* SessionState;
        const result = yield* runner.runInference({
          ...inferenceInput,
          prompt: "hello",
          eventSink: sessionState,
        });
        const liveEvents = yield* Fiber.join(liveFiber);
        return { liveEvents, result };
      }),
    ).pipe(
      Effect.provide(
        makeTestLayer(
          [
            INFERENCE_STARTED_EVENT_ID,
            TEXT_EVENT_ID,
            ASSISTANT_PARTIAL_MESSAGE_ID,
            ASSISTANT_PARTIAL_EVENT_ID,
            INFERENCE_COMPLETED_EVENT_ID,
          ],
          stream,
        ),
      ),
    );

    const { liveEvents, result } = await Effect.runPromise(program);

    expect(result).toMatchObject({
      partsRecorded: 2,
      started: {
        position: { seq: 1, subSeq: 0 },
        event: {
          eventId: EventId.make(INFERENCE_STARTED_EVENT_ID),
          type: "InferenceStarted",
          sessionId: SessionId.make(SESSION_ID),
          createdAtMs: UnixEpochMillis.make(CREATED_AT_MS),
        },
      },
      terminal: {
        _tag: "InferenceRunFinished",
        committed: [
          {
            position: { seq: 2, subSeq: 0 },
            event: {
              eventId: EventId.make(ASSISTANT_PARTIAL_EVENT_ID),
              type: "AssistantMessageCommitted",
            },
          },
          {
            position: { seq: 3, subSeq: 0 },
            event: {
              eventId: EventId.make(INFERENCE_COMPLETED_EVENT_ID),
              type: "InferenceCompleted",
            },
          },
        ],
      },
    });
    expect(Array.from(liveEvents).map((event) => event.event.type)).toEqual([
      "InferenceStarted",
      "TextDelta",
      "AssistantMessageCommitted",
      "InferenceCompleted",
    ]);
    expect(Array.from(liveEvents)[1]).toMatchObject({
      position: { seq: 1, subSeq: 1 },
      event: {
        eventId: EventId.make(TEXT_EVENT_ID),
        payload: { providerPartId: ProviderPartId.make("text-1") },
      },
    });
  });

  it("turns provider stream failures into failed inferences", async () => {
    const stream = Stream.make(
      Response.makePart("text-delta", { id: "text-1", delta: "hello" }),
    ).pipe(Stream.concat(Stream.fail(new Error("provider failed"))));
    const program = Effect.gen(function* () {
      const runner = yield* InferenceRunner;
      const sessionState = yield* SessionState;
      return yield* runner.runInference({
        ...inferenceInput,
        prompt: "hello",
        eventSink: sessionState,
      });
    }).pipe(
      Effect.provide(
        makeTestLayer(
          [
            INFERENCE_STARTED_EVENT_ID,
            TEXT_EVENT_ID,
            ASSISTANT_PARTIAL_MESSAGE_ID,
            ASSISTANT_PARTIAL_EVENT_ID,
            INFERENCE_FAILED_EVENT_ID,
          ],
          stream,
        ),
      ),
    );

    const result = await Effect.runPromise(program);

    expect(result).toMatchObject({
      partsRecorded: 2,
      terminal: {
        _tag: "InferenceRunFailed",
        committed: [
          {
            position: { seq: 2, subSeq: 0 },
            event: {
              eventId: EventId.make(ASSISTANT_PARTIAL_EVENT_ID),
              type: "AssistantPartialCommitted",
              payload: { promptParts: [{ type: "text", text: "hello" }] },
            },
          },
          {
            position: { seq: 3, subSeq: 0 },
            event: {
              eventId: EventId.make(INFERENCE_FAILED_EVENT_ID),
              type: "InferenceFailed",
              payload: { error: { message: "provider failed" } },
            },
          },
        ],
      },
    });
  });

  it("records a failed inference when the stream ends without finish", async () => {
    const stream = Stream.make(
      Response.makePart("text-delta", { id: "text-1", delta: "unfinished" }),
    );
    const program = Effect.gen(function* () {
      const runner = yield* InferenceRunner;
      const sessionState = yield* SessionState;
      return yield* runner.runInference({
        ...inferenceInput,
        prompt: "hello",
        eventSink: sessionState,
      });
    }).pipe(
      Effect.provide(
        makeTestLayer(
          [
            INFERENCE_STARTED_EVENT_ID,
            TEXT_EVENT_ID,
            ASSISTANT_PARTIAL_MESSAGE_ID,
            ASSISTANT_PARTIAL_EVENT_ID,
            INFERENCE_FAILED_EVENT_ID,
          ],
          stream,
        ),
      ),
    );

    const result = await Effect.runPromise(program);

    expect(result).toMatchObject({
      partsRecorded: 1,
      terminal: {
        _tag: "InferenceRunFailed",
        committed: [
          {
            event: {
              type: "AssistantPartialCommitted",
              payload: { promptParts: [{ type: "text", text: "unfinished" }] },
            },
          },
          {
            event: {
              type: "InferenceFailed",
              payload: { error: { message: "Provider stream ended without a finish part" } },
            },
          },
        ],
      },
    });
  });

  it("records streamed tool params live and finalizes a valid tool call after finish", async () => {
    const ids = Array.from({ length: 9 }, (_, index) => generatedId(index));
    const frameworkToolCallId = ToolCallId.make(ids[1]!);
    const stream = Stream.make(
      Response.makePart("tool-params-start", {
        id: "tool-part-1",
        name: "noop",
        providerExecuted: false,
      }),
      Response.makePart("tool-params-delta", { id: "tool-part-1", delta: "{}" }),
      Response.makePart("tool-params-end", { id: "tool-part-1" }),
      Response.makePart("tool-call", {
        id: "tool-part-1",
        name: "noop",
        params: {},
        providerExecuted: false,
      }),
      Response.makePart("finish", { reason: "stop", usage: usage(), response: undefined }),
    );
    const program = Effect.scoped(
      Effect.gen(function* () {
        const liveBus = yield* LiveEventBus;
        const runner = yield* InferenceRunner;
        const liveStream = yield* liveBus.subscribe();
        const liveFiber = yield* liveStream.pipe(
          Stream.take(7),
          Stream.runCollect,
          Effect.forkScoped,
        );
        const sessionState = yield* SessionState;
        const result = yield* runner.runInference({
          ...inferenceInput,
          prompt: "hello",
          eventSink: sessionState,
        });
        const liveEvents = yield* Fiber.join(liveFiber);
        return { liveEvents: Array.from(liveEvents), result };
      }),
    ).pipe(Effect.provide(makeTestLayer(ids, stream)));

    const { liveEvents, result } = await Effect.runPromise(program);

    expect(liveEvents.map((event) => event.event.type)).toEqual([
      "InferenceStarted",
      "ToolParamsStart",
      "ToolParamsDelta",
      "ToolParamsEnd",
      "AssistantMessageCommitted",
      "ToolCallCreated",
      "InferenceCompleted",
    ]);
    expect(liveEvents.map((event) => event.position)).toEqual([
      { seq: 1, subSeq: 0 },
      { seq: 1, subSeq: 1 },
      { seq: 1, subSeq: 2 },
      { seq: 1, subSeq: 3 },
      { seq: 2, subSeq: 0 },
      { seq: 3, subSeq: 0 },
      { seq: 4, subSeq: 0 },
    ]);
    expect(liveEvents[1]).toMatchObject({
      event: {
        eventId: EventId.make(ids[2]!),
        payload: {
          providerPartId: ProviderPartId.make("tool-part-1"),
          toolCallId: frameworkToolCallId,
          toolName: "noop",
          providerExecuted: false,
        },
      },
    });
    expect(liveEvents[2]).toMatchObject({
      event: { payload: { toolCallId: frameworkToolCallId, delta: "{}" } },
    });
    expect(liveEvents[3]).toMatchObject({
      event: { payload: { toolCallId: frameworkToolCallId } },
    });
    expect(result.terminal).toMatchObject({
      _tag: "InferenceRunFinished",
      committed: [
        { event: { type: "AssistantMessageCommitted", eventId: EventId.make(ids[6]!) } },
        {
          event: {
            type: "ToolCallCreated",
            eventId: EventId.make(ids[7]!),
            payload: {
              toolCallId: frameworkToolCallId,
              promptPart: {
                id: ProviderPartId.make("tool-part-1"),
                name: "noop",
                params: {},
                providerExecuted: false,
              },
            },
          },
        },
        { event: { type: "InferenceCompleted", eventId: EventId.make(ids[8]!) } },
      ],
    });
  });

  it("rejects invalid final tool-call params after inference completion", async () => {
    const ids = Array.from({ length: 6 }, (_, index) => generatedId(20 + index));
    const frameworkToolCallId = ToolCallId.make(ids[1]!);
    const stream = Stream.make(
      Response.makePart("tool-call", {
        id: "tool-part-invalid",
        name: "needText",
        params: { text: 123 },
        providerExecuted: false,
      }),
      Response.makePart("finish", { reason: "stop", usage: usage(), response: undefined }),
    );
    const program = Effect.gen(function* () {
      const runner = yield* InferenceRunner;
      const store = yield* EDASessionStore;
      const sessionState = yield* SessionState;
      const result = yield* runner.runInference({
        ...inferenceInput,
        prompt: "hello",
        eventSink: sessionState,
      });
      const committed = yield* store.eventsAfter(SequenceNumber.make(0)).pipe(Stream.runCollect);
      return { committed: Array.from(committed), result };
    }).pipe(
      Effect.provide(
        makeEdaTestLayer({
          sessionId: SessionId.make(SESSION_ID),
          ids,
          parts: stream,
          toolSchemas: new Map([["needText", Schema.Struct({ text: Schema.String })]]),
          nowMs: CREATED_AT_MS,
        }),
      ),
    );

    const { committed, result } = await Effect.runPromise(program);
    const eventTypes = committed.map((entry) => entry.event.type);
    const rejected = committed.find((entry) => entry.event.type === "ToolCallRejected");

    expect(eventTypes).toEqual([
      "InferenceStarted",
      "AssistantMessageCommitted",
      "ToolCallRejected",
      "InferenceCompleted",
    ]);
    expect(eventTypes).not.toContain("ToolCallCreated");
    expect(result.terminal).toMatchObject({
      _tag: "InferenceRunFinished",
      committed: [
        { event: { type: "AssistantMessageCommitted", eventId: EventId.make(ids[3]!) } },
        { event: { type: "ToolCallRejected", eventId: EventId.make(ids[4]!) } },
        { event: { type: "InferenceCompleted", eventId: EventId.make(ids[5]!) } },
      ],
    });
    expect(rejected).toMatchObject({
      event: {
        payload: {
          toolCallId: frameworkToolCallId,
          promptPart: {
            id: ProviderPartId.make("tool-part-invalid"),
            name: "needText",
            isFailure: true,
            result: {
              reason: "invalid-params",
              modelFeedback: expect.stringContaining("needText"),
            },
          },
        },
      },
    });
  });

  it("persists response metadata, finish metadata, finish reason, and usage", async () => {
    const ids = Array.from({ length: 2 }, (_, index) => generatedId(40 + index));
    const stream = Stream.make(
      Response.makePart("response-metadata", {
        id: "response-1",
        modelId: "model-1",
        timestamp: undefined,
        metadata: { provider: "metadata" },
      }),
      Response.makePart("finish", {
        reason: "length",
        usage: new Response.Usage({
          inputTokens: { uncached: 7, total: undefined, cacheRead: 2, cacheWrite: 1 },
          outputTokens: { total: undefined, text: 3, reasoning: 4 },
        }),
        response: undefined,
        metadata: { finish: "metadata" },
      }),
    );
    const program = Effect.gen(function* () {
      const runner = yield* InferenceRunner;
      const sessionState = yield* SessionState;
      return yield* runner.runInference({
        ...inferenceInput,
        prompt: "hello",
        eventSink: sessionState,
      });
    }).pipe(Effect.provide(makeTestLayer(ids, stream)));

    const result = await Effect.runPromise(program);

    expect(result.terminal).toMatchObject({
      _tag: "InferenceRunFinished",
      committed: [
        {
          event: {
            type: "InferenceCompleted",
            payload: {
              finishReason: "length",
              responseMetadata: {
                id: "response-1",
                modelId: "model-1",
                timestamp: undefined,
                metadata: { provider: "metadata" },
              },
              finishMetadata: { response: undefined, metadata: { finish: "metadata" } },
              usage: {
                inputTokens: 10,
                cachedInputTokens: 2,
                outputTokens: 7,
                textTokens: 3,
                reasoningTokens: 4,
              },
            },
          },
        },
      ],
    });
  });

  it("publishes reasoning deltas with the same live positioning policy as text deltas", async () => {
    const ids = Array.from({ length: 5 }, (_, index) => generatedId(60 + index));
    const stream = Stream.make(
      Response.makePart("reasoning-delta", { id: "reasoning-1", delta: "thinking" }),
      Response.makePart("finish", { reason: "stop", usage: usage(), response: undefined }),
    );
    const program = Effect.scoped(
      Effect.gen(function* () {
        const liveBus = yield* LiveEventBus;
        const runner = yield* InferenceRunner;
        const liveStream = yield* liveBus.subscribe();
        const liveFiber = yield* liveStream.pipe(
          Stream.take(4),
          Stream.runCollect,
          Effect.forkScoped,
        );
        const sessionState = yield* SessionState;
        const result = yield* runner.runInference({
          ...inferenceInput,
          prompt: "hello",
          eventSink: sessionState,
        });
        const liveEvents = yield* Fiber.join(liveFiber);
        return { liveEvents: Array.from(liveEvents), result };
      }),
    ).pipe(Effect.provide(makeTestLayer(ids, stream)));

    const { liveEvents, result } = await Effect.runPromise(program);

    expect(liveEvents.map((event) => event.event.type)).toEqual([
      "InferenceStarted",
      "ReasoningDelta",
      "AssistantMessageCommitted",
      "InferenceCompleted",
    ]);
    expect(liveEvents[1]).toMatchObject({
      position: { seq: 1, subSeq: 1 },
      event: {
        eventId: EventId.make(ids[1]!),
        payload: { providerPartId: ProviderPartId.make("reasoning-1"), delta: "thinking" },
      },
    });
    expect(result).toMatchObject({
      partsRecorded: 2,
      terminal: { _tag: "InferenceRunFinished", reasoningText: "thinking" },
    });
  });

  it("keeps provider reasoning and text metadata on committed prompt parts for replay", async () => {
    const ids = Array.from({ length: 20 }, (_, index) => generatedId(160 + index));
    const signature = { anthropic: { info: { type: "thinking", signature: "sig-abc" } } };
    const stream = Stream.make(
      Response.makePart("reasoning-start", { id: "0" }),
      Response.makePart("reasoning-delta", { id: "0", delta: "plan" }),
      Response.makePart("reasoning-delta", { id: "0", delta: "", metadata: signature }),
      Response.makePart("reasoning-end", { id: "0" }),
      // Omitted-display thinking: no text, only the signature that must be replayed.
      Response.makePart("reasoning-start", { id: "1" }),
      Response.makePart("reasoning-delta", {
        id: "1",
        delta: "",
        metadata: { anthropic: { info: { type: "thinking", signature: "sig-empty" } } },
      }),
      Response.makePart("reasoning-end", { id: "1" }),
      Response.makePart("text-start", { id: "2", metadata: { openai: { itemId: "msg_1" } } }),
      Response.makePart("text-delta", { id: "2", delta: "done" }),
      Response.makePart("text-end", { id: "2" }),
      // A Gemini answer ends with an empty text part that carries only its thought signature.
      Response.makePart("text-start", {
        id: "3",
        metadata: { google: { thoughtSignature: "c2ln" } },
      }),
      Response.makePart("text-end", { id: "3" }),
      // An empty part with nothing to replay is not committed.
      Response.makePart("text-start", { id: "4" }),
      Response.makePart("text-end", { id: "4" }),
      Response.makePart("finish", { reason: "stop", usage: usage(), response: undefined }),
    );
    const program = Effect.scoped(
      Effect.gen(function* () {
        const runner = yield* InferenceRunner;
        const sessionState = yield* SessionState;
        return yield* runner.runInference({
          ...inferenceInput,
          prompt: "hello",
          eventSink: sessionState,
        });
      }),
    ).pipe(Effect.provide(makeTestLayer(ids, stream)));

    const result = await Effect.runPromise(program);
    const committed = result.terminal.committed.find(
      (entry) => entry.event.type === "AssistantMessageCommitted",
    );
    expect(committed?.event.payload).toMatchObject({
      promptParts: [
        { type: "reasoning", text: "plan", options: signature },
        {
          type: "reasoning",
          text: "",
          options: { anthropic: { info: { type: "thinking", signature: "sig-empty" } } },
        },
        { type: "text", text: "done", options: { openai: { itemId: "msg_1" } } },
        { type: "text", text: "", options: { google: { thoughtSignature: "c2ln" } } },
      ],
    });
  });

  it("fails provider-executed tool calls as unsupported", async () => {
    const stream = Stream.make(
      Response.makePart("tool-call", {
        id: "provider-tool-1",
        name: "noop",
        params: {},
        providerExecuted: true,
      }),
      Response.toolResultPart({
        id: "provider-tool-1",
        name: "noop",
        isFailure: false,
        result: { ok: true },
        encodedResult: { ok: true },
        providerExecuted: true,
        preliminary: false,
      }),
      Response.makePart("finish", { reason: "tool-calls", usage: usage(), response: undefined }),
    );
    const program = Effect.gen(function* () {
      const runner = yield* InferenceRunner;
      const store = yield* EDASessionStore;
      const sessionState = yield* SessionState;
      const result = yield* runner.runInference({
        ...inferenceInput,
        prompt: "hello",
        eventSink: sessionState,
      });
      const committed = yield* store.eventsAfter(SequenceNumber.make(0)).pipe(Stream.runCollect);
      return { committed: Array.from(committed), result };
    }).pipe(
      Effect.provide(
        makeTestLayer([INFERENCE_STARTED_EVENT_ID, INFERENCE_FAILED_EVENT_ID], stream),
      ),
    );

    const { committed, result } = await Effect.runPromise(program);

    expect(result).toMatchObject({
      partsRecorded: 1,
      terminal: { _tag: "InferenceRunFailed" },
    });
    expect(committed.map((entry) => entry.event.type)).toEqual([
      "InferenceStarted",
      "InferenceFailed",
    ]);
    expect(committed[1]).toMatchObject({
      event: {
        eventId: EventId.make(INFERENCE_FAILED_EVENT_ID),
        payload: {
          error: {
            message: expect.stringContaining("Provider-executed tool calls are unsupported"),
          },
        },
      },
    });
  });

  it("does not create tool lifecycle events for unsupported provider-executed tool calls", async () => {
    const stream = Stream.make(
      Response.makePart("tool-call", {
        id: "provider-tool-1",
        name: "noop",
        params: {},
        providerExecuted: true,
      }),
      Response.makePart("finish", { reason: "tool-calls", usage: usage(), response: undefined }),
    );
    const program = Effect.gen(function* () {
      const runner = yield* InferenceRunner;
      const store = yield* EDASessionStore;
      const sessionState = yield* SessionState;
      yield* runner.runInference({ ...inferenceInput, prompt: "hello", eventSink: sessionState });
      return yield* store.eventsAfter(SequenceNumber.make(0)).pipe(Stream.runCollect);
    }).pipe(
      Effect.provide(
        makeTestLayer([INFERENCE_STARTED_EVENT_ID, INFERENCE_FAILED_EVENT_ID], stream),
      ),
    );

    const committed = Array.from(await Effect.runPromise(program));

    expect(committed.map((entry) => entry.event.type)).toEqual([
      "InferenceStarted",
      "InferenceFailed",
    ]);
    expect(committed[1]).toMatchObject({
      event: {
        eventId: EventId.make(INFERENCE_FAILED_EVENT_ID),
        payload: {
          error: {
            message: expect.stringContaining("Provider-executed tool calls are unsupported"),
          },
        },
      },
    });
  });

  it("drops provider sideband and unmatched non-provider tool-result parts instead of failing inferences", async () => {
    const stream = Stream.make(
      Response.toolResultPart({
        id: "tool-call-1",
        name: "noop",
        isFailure: false,
        result: { ok: true },
        encodedResult: { ok: true },
        providerExecuted: false,
        preliminary: false,
      }),
      Response.makePart("file", { mediaType: "text/plain", data: new Uint8Array([1, 2, 3]) }),
      Response.makePart("source", {
        sourceType: "url",
        id: "source-1",
        url: new URL("https://example.com"),
        title: "Example",
      }),
      Response.makePart("tool-approval-request", {
        approvalId: "approval-1",
        toolCallId: "tool-call-1",
      }),
      Response.makePart("finish", { reason: "stop", usage: usage(), response: undefined }),
    );
    const program = Effect.gen(function* () {
      const runner = yield* InferenceRunner;
      const store = yield* EDASessionStore;
      const sessionState = yield* SessionState;
      const result = yield* runner.runInference({
        ...inferenceInput,
        prompt: "hello",
        eventSink: sessionState,
      });
      const committed = yield* store.eventsAfter(SequenceNumber.make(0)).pipe(Stream.runCollect);
      return { committed: Array.from(committed), result };
    }).pipe(
      Effect.provide(
        makeEdaTestLayer({
          sessionId: SessionId.make(SESSION_ID),
          parts: stream,
          toolSchemas: new Map([["noop", EmptyParams]]),
          nowMs: CREATED_AT_MS,
        }),
      ),
    );

    const { committed, result } = await Effect.runPromise(program);

    expect(result).toMatchObject({
      partsRecorded: 5,
      terminal: { _tag: "InferenceRunFinished" },
    });
    expect(committed.map((entry) => entry.event.type)).toEqual([
      "InferenceStarted",
      "InferenceCompleted",
    ]);
  });

  it("commits assistant partial content when an in-flight inference is interrupted", async () => {
    const stream = Stream.make(
      Response.makePart("text-delta", { id: "text-1", delta: "partial answer" }),
    ).pipe(Stream.concat(Stream.never));
    const program = Effect.scoped(
      Effect.gen(function* () {
        const liveBus = yield* LiveEventBus;
        const runner = yield* InferenceRunner;
        const store = yield* EDASessionStore;
        const sessionState = yield* SessionState;
        const liveStream = yield* liveBus.subscribe();
        const textSeen = yield* liveStream.pipe(
          Stream.filter((event) => event.event.type === "TextDelta"),
          Stream.take(1),
          Stream.runCollect,
          Effect.forkScoped,
        );
        const fiber = yield* runner
          .runInference({ ...inferenceInput, prompt: "hello", eventSink: sessionState })
          .pipe(Effect.forkScoped);

        yield* Fiber.join(textSeen);
        yield* Fiber.interrupt(fiber);
        const committed = yield* store.eventsAfter(SequenceNumber.make(0)).pipe(Stream.runCollect);
        return Array.from(committed);
      }),
    ).pipe(
      Effect.provide(
        makeEdaTestLayer({
          sessionId: SessionId.make(SESSION_ID),
          parts: stream,
          toolSchemas: new Map([["noop", EmptyParams]]),
          nowMs: CREATED_AT_MS,
        }),
      ),
    );

    const committed = await Effect.runPromise(program);
    const eventTypes = committed.map((entry) => entry.event.type);
    const partial = committed.find((entry) => entry.event.type === "AssistantPartialCommitted");

    expect(eventTypes).toEqual([
      "InferenceStarted",
      "AssistantPartialCommitted",
      "InferenceFailed",
    ]);
    expect(partial).toMatchObject({
      event: {
        payload: {
          promptParts: [{ type: "text", text: "partial answer" }],
          reason: expect.any(String),
        },
      },
    });
  });

  it("drops provider parts after a terminal part without committing a second terminal", async () => {
    const stream = Stream.make(
      Response.makePart("finish", { reason: "stop", usage: usage(), response: undefined }),
      Response.makePart("text-delta", { id: "text-1", delta: "too late" }),
    );
    const program = Effect.gen(function* () {
      const runner = yield* InferenceRunner;
      const store = yield* EDASessionStore;
      const sessionState = yield* SessionState;
      const result = yield* runner.runInference({
        ...inferenceInput,
        prompt: "hello",
        eventSink: sessionState,
      });
      const committed = yield* store.eventsAfter(SequenceNumber.make(0)).pipe(Stream.runCollect);
      return { committed: Array.from(committed), result };
    }).pipe(
      Effect.provide(
        makeTestLayer([INFERENCE_STARTED_EVENT_ID, INFERENCE_COMPLETED_EVENT_ID], stream),
      ),
    );

    const { committed, result } = await Effect.runPromise(program);

    expect(result).toMatchObject({
      partsRecorded: 1,
      terminal: { _tag: "InferenceRunFinished" },
    });
    expect(committed.map((entry) => entry.event.type)).toEqual([
      "InferenceStarted",
      "InferenceCompleted",
    ]);
    expect(committed[1]).toMatchObject({
      position: { seq: 2, subSeq: 0 },
      event: {
        eventId: EventId.make(INFERENCE_COMPLETED_EVENT_ID),
        type: "InferenceCompleted",
        createdAtMs: UnixEpochMillis.make(CREATED_AT_MS),
        payload: {
          runId: RunId.make(RUN_ID),
          turnId: TurnId.make(TURN_ID),
          inferenceId: InferenceId.make(INFERENCE_ID),
        },
      },
    });
  });
});

describe("InferenceRunner resilience", () => {
  const makeResilientTestLayer = (
    parts: ReadonlyArray<Stream.Stream<InferenceRunnerStreamPart, unknown>>,
    policy: Partial<InferenceResiliencePolicy> = {},
    onAttempt?: (index: number) => void,
  ) =>
    Layer.mergeAll(
      makeEdaTestLayer({
        sessionId: SessionId.make(SESSION_ID),
        parts,
        toolSchemas: new Map([["noop", EmptyParams]]),
        clock: "live",
        onStreamText: ({ index }) => onAttempt?.(index),
      }),
      TestClock.layer(),
      Layer.succeed(InferenceResilienceConfig, {
        ...defaultInferenceResiliencePolicy,
        jitter: false,
        ...policy,
      }),
    );

  it("retries pre-first-output OpenAI SSE server_is_overloaded errors (even after response-metadata) and commits one InferenceCompleted", async () => {
    const attempts: Array<number> = [];
    const overload = () =>
      Stream.make(
        Response.makePart("response-metadata", {
          id: "resp_1",
          modelId: "gpt-6.1-sol",
          timestamp: undefined,
        }),
        Response.makePart("error", {
          error: {
            code: "server_is_overloaded",
            message: "Our servers are currently overloaded. Please try again shortly.",
          },
        }),
      );
    const success = Stream.make(
      Response.makePart("text-delta", { id: "text-1", delta: "recovered" }),
      Response.makePart("finish", { reason: "stop", usage: usage(), response: undefined }),
    );

    const { committed, result } = await Effect.gen(function* () {
      const runner = yield* InferenceRunner;
      const store = yield* EDASessionStore;
      const sessionState = yield* SessionState;
      const fiber = yield* Effect.forkChild(
        runner.runInference({
          ...inferenceInput,
          prompt: "hello",
          eventSink: sessionState,
        }),
      );
      yield* Effect.yieldNow;
      expect(attempts).toEqual([0]);

      yield* TestClock.adjust(Duration.millis(999));
      expect(attempts).toEqual([0]);
      yield* TestClock.adjust(Duration.millis(1));
      expect(attempts).toEqual([0, 1]);

      yield* TestClock.adjust(Duration.millis(1_999));
      expect(attempts).toEqual([0, 1]);
      yield* TestClock.adjust(Duration.millis(1));
      expect(attempts).toEqual([0, 1, 2]);

      const result = yield* Fiber.join(fiber);
      const committed = yield* store.eventsAfter(SequenceNumber.make(0)).pipe(Stream.runCollect);
      return { committed: Array.from(committed), result };
    }).pipe(
      Effect.provide(
        makeResilientTestLayer([overload(), overload(), success], {}, (index) =>
          attempts.push(index),
        ),
      ),
      Effect.runPromise,
    );

    expect(result.terminal._tag).toBe("InferenceRunFinished");
    expect(committed.map((entry) => entry.event.type)).toEqual([
      "InferenceStarted",
      "AssistantMessageCommitted",
      "InferenceCompleted",
    ]);
  });

  it("honours RateLimitError retryAfter on TestClock and fails fast when retryAfter exceeds the cap", async () => {
    const attempts: Array<number> = [];
    const rateLimited = (retryAfter: Duration.Duration) =>
      Stream.fail(
        AiError.make({
          module: "EDAGoogleClient",
          method: "streamGenerateContent",
          reason: new AiError.RateLimitError({ retryAfter }),
        }),
      );
    const success = Stream.make(
      Response.makePart("finish", { reason: "stop", usage: usage(), response: undefined }),
    );

    const recovered = await Effect.gen(function* () {
      const runner = yield* InferenceRunner;
      const sessionState = yield* SessionState;
      const fiber = yield* Effect.forkChild(
        runner.runInference({
          ...inferenceInput,
          prompt: "hello",
          eventSink: sessionState,
        }),
      );
      yield* Effect.yieldNow;
      expect(attempts).toEqual([0]);
      yield* TestClock.adjust(Duration.millis(3_999));
      expect(attempts).toEqual([0]);
      yield* TestClock.adjust(Duration.millis(1));
      expect(attempts).toEqual([0, 1]);
      return yield* Fiber.join(fiber);
    }).pipe(
      Effect.provide(
        makeResilientTestLayer([rateLimited(Duration.seconds(4)), success], {}, (index) =>
          attempts.push(index),
        ),
      ),
      Effect.runPromise,
    );
    expect(recovered.terminal._tag).toBe("InferenceRunFinished");

    const cappedAttempts: Array<number> = [];
    const capped = await Effect.gen(function* () {
      const runner = yield* InferenceRunner;
      const store = yield* EDASessionStore;
      const sessionState = yield* SessionState;
      const result = yield* runner.runInference({
        ...inferenceInput,
        prompt: "hello",
        eventSink: sessionState,
      });
      const committed = yield* store.eventsAfter(SequenceNumber.make(0)).pipe(Stream.runCollect);
      return { committed: Array.from(committed), result };
    }).pipe(
      Effect.provide(
        makeResilientTestLayer(
          [rateLimited(Duration.seconds(60))],
          { maxRetryAfter: Duration.seconds(30) },
          (index) => cappedAttempts.push(index),
        ),
      ),
      Effect.runPromise,
    );
    expect(cappedAttempts).toEqual([0]);
    expect(capped.result.terminal._tag).toBe("InferenceRunFailed");
    expect(capped.committed.find((e) => e.event.type === "InferenceFailed")).toMatchObject({
      event: {
        payload: {
          error: {
            code: "provider.rate_limited",
            details: { failureClass: "RateLimited", attempts: 1 },
          },
        },
      },
    });
  });

  it("does not retry a failure after assistant output has already been emitted", async () => {
    const attempts: Array<number> = [];
    const midStreamFail = Stream.make(
      Response.makePart("text-delta", { id: "text-1", delta: "partial answer" }),
      Response.makePart("error", {
        error: { code: "server_is_overloaded", message: "overloaded mid-stream" },
      }),
    );

    const { committed, result } = await Effect.gen(function* () {
      const runner = yield* InferenceRunner;
      const store = yield* EDASessionStore;
      const sessionState = yield* SessionState;
      const result = yield* runner.runInference({
        ...inferenceInput,
        prompt: "hello",
        eventSink: sessionState,
      });
      const committed = yield* store.eventsAfter(SequenceNumber.make(0)).pipe(Stream.runCollect);
      return { committed: Array.from(committed), result };
    }).pipe(
      Effect.provide(makeResilientTestLayer([midStreamFail], {}, (index) => attempts.push(index))),
      Effect.runPromise,
    );

    expect(attempts).toEqual([0]);
    expect(result.terminal._tag).toBe("InferenceRunFailed");
    expect(committed.map((entry) => entry.event.type)).toEqual([
      "InferenceStarted",
      "AssistantPartialCommitted",
      "InferenceFailed",
    ]);
    expect(committed[2]).toMatchObject({
      event: {
        payload: {
          error: {
            code: "provider.overloaded",
            message: "overloaded mid-stream",
            details: { failureClass: "Overloaded", attempts: 1 },
          },
        },
      },
    });
  });

  it("persists classified code, provider message, and attempt count when retries are exhausted", async () => {
    const attempts: Array<number> = [];
    const overload = () =>
      Stream.make(
        Response.makePart("error", {
          error: { code: "server_is_overloaded", message: "Service overloaded" },
        }),
      );

    const { committed, result } = await Effect.gen(function* () {
      const runner = yield* InferenceRunner;
      const store = yield* EDASessionStore;
      const sessionState = yield* SessionState;
      const fiber = yield* Effect.forkChild(
        runner.runInference({
          ...inferenceInput,
          prompt: "hello",
          eventSink: sessionState,
        }),
      );
      yield* Effect.yieldNow;
      yield* TestClock.adjust(Duration.seconds(1));
      yield* TestClock.adjust(Duration.seconds(2));
      const result = yield* Fiber.join(fiber);
      const committed = yield* store.eventsAfter(SequenceNumber.make(0)).pipe(Stream.runCollect);
      return { committed: Array.from(committed), result };
    }).pipe(
      Effect.provide(
        makeResilientTestLayer([overload(), overload(), overload()], {}, (index) =>
          attempts.push(index),
        ),
      ),
      Effect.runPromise,
    );

    expect(attempts).toEqual([0, 1, 2]);
    expect(result.terminal._tag).toBe("InferenceRunFailed");
    expect(committed.find((entry) => entry.event.type === "InferenceFailed")).toMatchObject({
      event: {
        payload: {
          error: {
            code: "provider.overloaded",
            message: "Service overloaded",
            details: { failureClass: "Overloaded", attempts: 3 },
          },
        },
      },
    });
  });

  it("retries a pre-first-output idle timeout and fails without retry on a mid-stream idle timeout", async () => {
    const preAttempts: Array<number> = [];
    const stalledAfterOpen = Stream.make(
      Response.makePart("response-metadata", {
        id: "resp_1",
        modelId: "gpt-6.1-sol",
        timestamp: undefined,
      }),
    ).pipe(Stream.concat(Stream.never));
    const success = Stream.make(
      Response.makePart("finish", { reason: "stop", usage: usage(), response: undefined }),
    );
    const recovered = await Effect.gen(function* () {
      const runner = yield* InferenceRunner;
      const sessionState = yield* SessionState;
      const fiber = yield* Effect.forkChild(
        runner.runInference({
          ...inferenceInput,
          prompt: "hello",
          eventSink: sessionState,
        }),
      );
      yield* Effect.yieldNow;
      expect(preAttempts).toEqual([0]);
      yield* TestClock.adjust(Duration.seconds(5));
      yield* TestClock.adjust(Duration.seconds(1));
      expect(preAttempts).toEqual([0, 1]);
      return yield* Fiber.join(fiber);
    }).pipe(
      Effect.provide(
        makeResilientTestLayer(
          [stalledAfterOpen, success],
          { idleTimeout: Duration.seconds(5) },
          (index) => preAttempts.push(index),
        ),
      ),
      Effect.runPromise,
    );
    expect(recovered.terminal._tag).toBe("InferenceRunFinished");

    const midAttempts: Array<number> = [];
    const stalledMidStream = Stream.make(
      Response.makePart("text-delta", { id: "text-1", delta: "halfway" }),
    ).pipe(Stream.concat(Stream.never));
    const { committed, result } = await Effect.gen(function* () {
      const runner = yield* InferenceRunner;
      const store = yield* EDASessionStore;
      const sessionState = yield* SessionState;
      const fiber = yield* Effect.forkChild(
        runner.runInference({
          ...inferenceInput,
          prompt: "hello",
          eventSink: sessionState,
        }),
      );
      yield* Effect.yieldNow;
      yield* TestClock.adjust(Duration.seconds(5));
      const result = yield* Fiber.join(fiber);
      const committed = yield* store.eventsAfter(SequenceNumber.make(0)).pipe(Stream.runCollect);
      return { committed: Array.from(committed), result };
    }).pipe(
      Effect.provide(
        makeResilientTestLayer([stalledMidStream], { idleTimeout: Duration.seconds(5) }, (index) =>
          midAttempts.push(index),
        ),
      ),
      Effect.runPromise,
    );
    expect(midAttempts).toEqual([0]);
    expect(result.terminal._tag).toBe("InferenceRunFailed");
    expect(committed.map((entry) => entry.event.type)).toEqual([
      "InferenceStarted",
      "AssistantPartialCommitted",
      "InferenceFailed",
    ]);
    expect(committed[2]).toMatchObject({
      event: {
        payload: {
          error: {
            code: "provider.idle_timeout",
            details: { failureClass: "IdleTimeout", timeoutMs: 5_000, attempts: 1 },
          },
        },
      },
    });
  });

  it("makes one attempt for non-retryable AiError failures and records their typed code", async () => {
    const attempts: Array<number> = [];
    const badRequest = Stream.fail(
      AiError.make({
        module: "EDAGoogleClient",
        method: "streamGenerateContent",
        reason: new AiError.InvalidRequestError({ description: "Invalid argument" }),
      }),
    );

    const { committed, result } = await Effect.gen(function* () {
      const runner = yield* InferenceRunner;
      const store = yield* EDASessionStore;
      const sessionState = yield* SessionState;
      const result = yield* runner.runInference({
        ...inferenceInput,
        prompt: "hello",
        eventSink: sessionState,
      });
      const committed = yield* store.eventsAfter(SequenceNumber.make(0)).pipe(Stream.runCollect);
      return { committed: Array.from(committed), result };
    }).pipe(
      Effect.provide(makeResilientTestLayer([badRequest], {}, (index) => attempts.push(index))),
      Effect.runPromise,
    );

    expect(attempts).toEqual([0]);
    expect(result.terminal._tag).toBe("InferenceRunFailed");
    expect(committed.find((entry) => entry.event.type === "InferenceFailed")).toMatchObject({
      event: {
        payload: {
          error: {
            code: "provider.invalid_request",
            details: { failureClass: "NonRetryable", attempts: 1 },
          },
        },
      },
    });
  });
});
