import * as Effect from "effect/Effect";
import {
  LocalRunResolution,
  RunScheduler,
  RunSchedulingDeliveryError,
  type RunSchedulingInput,
} from "effect-durable-agent/services/run-scheduler";
import { ModelResolver } from "effect-durable-agent/services/model-resolver";
import { IdGenerator } from "effect-durable-agent/services/id-generator";
import * as Layer from "effect/Layer";
import * as LanguageModel from "effect/ai/LanguageModel";
import * as Prompt from "effect/ai/Prompt";
import * as Response from "effect/ai/Response";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { describe, expect, it, vi } from "vite-plus/test";
import { assert, makeMethods } from "@effect/vitest";

import { GrantRunCommand, SubmitMessageCommand } from "effect-durable-agent/types/commands";
import { RunSchedulingRequestRecord } from "effect-durable-agent/domain/run-scheduling";
import {
  CommandId,
  EventId,
  LeaseRequestId,
  LeaseToken,
  RunRequestId,
  SequenceNumber,
  SessionId,
} from "effect-durable-agent/types/core";
import { EDALeaseMiddleware } from "effect-durable-agent";
import { EDADecider } from "effect-durable-agent/services/decider";
import { makeEDAToolkit, ToolRecovery } from "effect-durable-agent/services/tool-registry";
import * as Tool from "effect/ai/Tool";
import {
  EDASessionController,
  type EDASessionControllerOptions,
  type EDASessionDurableObjectStorage,
} from "./session-controller";
import {
  makeEDADurableObjectOpenAiModelLayer,
  makeEDADurableObjectOpenAiModelResolverLayer,
} from "./providers/openai";
import { DurableObjectSessionStore } from "./durable-object-store";
import { DurableObjectKeepAlive } from "./durable-object-keepalive";
import { DurableObjectAlarmScheduler } from "./durable-object-alarms";
import { runEDASessionAlarm } from "./durable-object-alarm-handler";
import {
  EDAWebSocketClientFrame,
  EDA_WEB_SOCKET_PING_MESSAGE,
  EDA_WEB_SOCKET_PONG_MESSAGE,
  EDA_WS_CLOSE_PROTOCOL_ERROR,
  EDAWebSocketAckFrame,
  FrameId,
} from "effect-durable-agent/websocket";
import { EDAWebSocketAttachment } from "./websocket/attachment";
import { EDAWebSocketProjectionId, type EDAWebSocketProjection } from "./websocket/projection";
import { CompactionExecutor, CompactionPolicy } from "effect-durable-agent/services/compaction";
import { frameworkReducedStateReducerName } from "effect-durable-agent/domain/reduced-state";
import { durableMessageTranscript } from "effect-durable-agent/domain/message-transcript";
import { EDAReducer } from "effect-durable-agent/services/reducer-registry";
import type { DurableObjectSqlCursor } from "./durable-object-storage";
import { makeLanguageModelLayer, type TestModelParts } from "effect-durable-agent/testkit/layers";
import {
  AssistantMessageImportedEvent,
  DurableEventEnvelope,
  EventNamespace,
  EventType,
  UnixEpochMillis,
  assistantMessageImportedEventType,
  effectDurableAgentNamespace,
  schemaV1,
} from "effect-durable-agent/types/events";
import { SqliteDurableObjectStorage } from "./testing/sqlite-durable-object-storage";
import { makeRootEDATraceMetadata } from "effect-durable-agent/types/tracing";

const SESSION_ID = "018f6bd5-2f2a-7b1e-8f1a-1f2e3d4c5b6a";
const OTHER_SESSION_ID = "018f6bd5-2f2a-7b1e-8f1b-1f2e3d4c5b6a";
const COMMAND_ID = "018f6bd5-2f2a-7b1e-8f1c-1f2e3d4c5b6a";
const EVENT_ID_A = "018f6bd5-2f2a-7b1e-8f1d-1f2e3d4c5b6a";
const EVENT_ID_B = "018f6bd5-2f2a-7b1e-8f1e-1f2e3d4c5b6a";
const TRACE = makeRootEDATraceMetadata();

const makeCommand = (commandId = COMMAND_ID) =>
  new SubmitMessageCommand({
    commandId: CommandId.make(commandId),
    disposition: "queue",
    content: [Prompt.textPart({ text: "hello" })],
  });

const appFact = (value: string): DurableEventEnvelope =>
  DurableEventEnvelope.make({
    namespace: EventNamespace.make("test-app"),
    type: EventType.make("ExternalFact"),
    schemaVersion: schemaV1,
    durability: "durable",
    eventId: EventId.make(value === "first" ? EVENT_ID_A : EVENT_ID_B),
    sessionId: SessionId.make(SESSION_ID),
    createdAtMs: UnixEpochMillis.make(1_715_000_000_000),
    payload: { value },
  });

const usage = () =>
  new Response.Usage({
    inputTokens: { total: 1, uncached: undefined, cacheRead: undefined, cacheWrite: undefined },
    outputTokens: { total: 1, text: undefined, reasoning: undefined },
  });

const fakeAiGateway = (
  onRun?: (request: AIGatewayUniversalRequest | AIGatewayUniversalRequest[]) => void,
): AiGateway =>
  ({
    getLog: async () => ({}),
    getUrl: async () => "https://gateway.example.com/openai",
    patchLog: async () => undefined,
    run: async (request: AIGatewayUniversalRequest | AIGatewayUniversalRequest[]) => {
      onRun?.(request);
      return new globalThis.Response(
        `data: ${JSON.stringify({
          type: "response.completed",
          response: {
            id: "response-1",
            object: "response",
            model: "gpt-5.5",
            created_at: 1_715_000_000,
            output: [],
          },
          sequence_number: 1,
        })}\n\n`,
        { headers: { "content-type": "text/event-stream" }, status: 200 },
      );
    },
  }) as unknown as AiGateway;

const finishedStream = (text: string) =>
  Stream.make(
    Response.makePart("text-delta", { id: "text-1", delta: text }),
    Response.makePart("finish", { reason: "stop", usage: usage(), response: undefined }),
  );

const makeHost = <ProjectionState extends object = never>(
  storage: EDASessionDurableObjectStorage,
  options: {
    readonly runSchedulerLayer?: Layer.Layer<RunScheduler>;
    readonly compaction?: boolean;
    readonly getWebSockets?: () => ReadonlyArray<WebSocket>;
    readonly idGeneratorLayer?: Layer.Layer<IdGenerator>;
    readonly keepAlive?: DurableObjectKeepAlive;
    readonly modelLayer?: Layer.Layer<LanguageModel.LanguageModel>;
    readonly parts?: TestModelParts;
    readonly reducers?: ReadonlyArray<EDAReducer>;
    readonly summary?: string;
    readonly webSocketProjection?: EDAWebSocketProjection<ProjectionState>;
  } = {},
) =>
  new EDASessionController<ProjectionState>({
    config: { modelSelection: { provider: "test", modelId: "test-model" } },
    ...(options.compaction === true
      ? {
          compactionExecutorLayer: CompactionExecutor.LanguageModelSummary({
            executorId: "test.host-summary",
            summaryMessagePrefix: "Summary:",
          }),
          compactionPolicyLayer: CompactionPolicy.ApproximateTokenThreshold({
            policyId: "test.host-approximate",
            thresholdTokens: 1,
            retainTailTokens: 0,
            minSummarizableTokens: 1,
            charsPerToken: 1,
          }),
        }
      : {}),
    ...(options.getWebSockets === undefined ? {} : { getWebSockets: options.getWebSockets }),
    ...(options.idGeneratorLayer === undefined
      ? {}
      : { idGeneratorLayer: options.idGeneratorLayer }),
    ...(options.keepAlive === undefined ? {} : { keepAlive: options.keepAlive }),
    modelResolverLayer: ModelResolver.Fixed.pipe(
      Layer.provide(
        options.modelLayer ??
          makeLanguageModelLayer({
            generateText: options.summary,
            parts: options.parts ?? finishedStream("pong"),
          }),
      ),
    ),
    reducers: options.reducers,
    runSchedulerLayer: options.runSchedulerLayer,
    storage,
    ...(options.webSocketProjection === undefined
      ? {}
      : { webSocketProjection: options.webSocketProjection }),
  });

const ProjectedWebSocketState = Schema.Struct({
  projectedFrameCount: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
});
type ProjectedWebSocketState = typeof ProjectedWebSocketState.Type;

const ProjectedAck = Schema.Struct({
  durableThroughSeq: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  frameId: Schema.Int.check(Schema.isGreaterThan(0)),
  type: Schema.Literal("ack"),
});

const testWebSocketProjection: EDAWebSocketProjection<ProjectedWebSocketState> = {
  id: EDAWebSocketProjectionId.make("test-projection-v1"),
  decodeClientMessage: (message) =>
    Effect.try({
      try: () => JSON.parse(message) as unknown,
      catch: (error) => error,
    }).pipe(
      Effect.flatMap(Schema.decodeUnknownEffect(ProjectedAck)),
      Effect.flatMap((frame) =>
        Schema.decodeUnknownEffect(EDAWebSocketClientFrame)({
          _tag: "ack",
          durableThroughSeq: frame.durableThroughSeq,
          frameId: frame.frameId,
        }),
      ),
    ),
  decodeState: Schema.decodeUnknownEffect(ProjectedWebSocketState),
  encodeState: Schema.encodeUnknownSync(ProjectedWebSocketState),
  encodeServerFrame: (frame, state) => ({
    _tag: "Send",
    frame: JSON.stringify({
      durableThroughSeq: "durableThroughSeq" in frame ? frame.durableThroughSeq : undefined,
      events: frame._tag === "events" ? frame.events : undefined,
      frameId: "frameId" in frame ? frame.frameId : undefined,
      projectedFrameCount: state.projectedFrameCount + 1,
      resumeSeq: "resumeSeq" in frame ? frame.resumeSeq : undefined,
      type: frame._tag,
    }),
    state: { projectedFrameCount: state.projectedFrameCount + 1 },
  }),
  initialize: ({ requestedAfterSeq, snapshot }) => ({
    afterSeq: requestedAfterSeq ?? snapshot.state.lastSeq,
    state: { projectedFrameCount: 0 },
  }),
};

const suppressingWebSocketProjection: EDAWebSocketProjection<ProjectedWebSocketState> = {
  ...testWebSocketProjection,
  id: EDAWebSocketProjectionId.make("test-suppressing-projection-v1"),
  encodeServerFrame: (frame, state) =>
    frame._tag === "events" && frame.events.every((event) => event.event.type === "RunStarted")
      ? {
          _tag: "SuppressAndAck",
          state: { projectedFrameCount: state.projectedFrameCount + 1 },
        }
      : testWebSocketProjection.encodeServerFrame(frame, state),
};

const waitForReducerCheckpointRow = async (
  storage: FakeDurableObjectStorage,
  reducerName: string,
  predicate: (row: FakeReducerCheckpointRow) => boolean = () => true,
): Promise<FakeReducerCheckpointRow> => {
  for (let attempt = 0; attempt < 100; attempt += 1) {
    const row = storage.reducerCheckpointRows.find(
      (row) => row.reducer_name === reducerName && predicate(row),
    );
    if (row !== undefined) {
      return row;
    }
    await new Promise((resolve) => setTimeout(resolve, 0));
  }
  throw new Error(`Timed out waiting for reducer checkpoint ${reducerName}`);
};

describe("makeEDADurableObjectOpenAiModelLayer", () => {
  makeMethods(it).effect(
    "resolves each durable model selection through the actual provider request",
    () => {
      const requests: Array<AIGatewayUniversalRequest | AIGatewayUniversalRequest[]> = [];
      const models = makeEDADurableObjectOpenAiModelResolverLayer({
        aiGateway: fakeAiGateway((request) => requests.push(request)),
        resolve: (selection) => ({
          modelId: selection?.modelId ?? "default-model",
          config: { reasoning: { effort: "high", summary: "auto" }, store: false },
        }),
      });
      return Effect.gen(function* () {
        const resolver = yield* ModelResolver;
        for (const modelId of ["model-a", "model-b"]) {
          const model = yield* resolver.resolve({ provider: "openai", modelId });
          yield* model.streamText({ prompt: "hello" }).pipe(Stream.runDrain);
        }
        expect(requests).toMatchObject([
          { query: { model: "model-a", reasoning: { effort: "high" } } },
          { query: { model: "model-b", reasoning: { effort: "high" } } },
        ]);
      }).pipe(Effect.provide(models));
    },
  );
  it("allows Cloudflare AI Gateway binding-backed OpenAI calls without a local provider key", () => {
    expect(() =>
      makeEDADurableObjectOpenAiModelLayer({
        aiGateway: fakeAiGateway(),
        modelId: "gpt-5.5",
      }),
    ).not.toThrow();
  });

  it("requires a provider key when no gateway binding is configured", () => {
    expect(() => makeEDADurableObjectOpenAiModelLayer({ modelId: "gpt-5.5" })).toThrow(
      /OPENAI_API_KEY/,
    );
  });

  it("sends configured reasoning summaries through the Gateway request boundary", async () => {
    let gatewayRequest: AIGatewayUniversalRequest | AIGatewayUniversalRequest[] | undefined;
    const modelLayer = makeEDADurableObjectOpenAiModelLayer({
      aiGateway: fakeAiGateway((request) => {
        gatewayRequest = request;
      }),
      config: {
        reasoning: { summary: "auto" },
        store: false,
      },
      modelId: "gpt-5.5",
    });

    await Effect.runPromise(
      Effect.gen(function* () {
        const model = yield* LanguageModel.LanguageModel;
        yield* model.streamText({ prompt: "hello" }).pipe(Stream.runDrain);
      }).pipe(Effect.provide(modelLayer)),
    );

    expect(gatewayRequest).toMatchObject({
      endpoint: "responses",
      provider: "openai",
      query: {
        model: "gpt-5.5",
        reasoning: { summary: "auto" },
        store: false,
        stream: true,
      },
    });
  });
});

describe("EDASessionController", () => {
  it("upgrades v4 and checkpoints pending work without starting recovery, models, or sinks", async () => {
    const storage = new SqliteDurableObjectStorage({ nestedTransactions: false });
    const sessionId = SessionId.make(SESSION_ID);
    let modelStarts = 0,
      sinkStarts = 0;
    const controller = new EDASessionController({
      storage,
      config: { modelSelection: { provider: "test", modelId: "test" } },
      reducers: [
        EDAReducer.make({
          name: "count",
          initial: 0,
          stateSchema: Schema.Number,
          reduce: (n) => n + 1,
        }),
      ],
      modelResolverLayer: Layer.effect(
        ModelResolver,
        Effect.sync(() => {
          modelStarts++;
          throw new Error("unexpected model");
        }),
      ),
      sinks: [
        {
          name: "unused",
          durable: {
            process: () =>
              Effect.sync(() => {
                sinkStarts++;
              }),
          },
        },
      ],
    });
    try {
      expect(await controller.migrateAndCheckpoint({ sessionId })).toMatchObject({
        status: "empty",
        schemaVersion: 7,
        headSeq: 0,
        checkpointsWritten: 0,
      });
      const store = await Effect.runPromise(DurableObjectSessionStore.make({ sessionId, storage }));
      const admission = DurableEventEnvelope.make({
        ...appFact("first"),
        namespace: effectDurableAgentNamespace,
        type: "CommandAdmitted",
        payload: { command: makeCommand() },
      });
      await Effect.runPromise(store.append({ entries: [{ event: admission }] }));
      storage.db.exec(
        "DROP TABLE _eda_event_keys; DROP TABLE _eda_event_payload_chunks; DROP TABLE _eda_reducer_checkpoint_chunks; DROP TABLE _eda_lease_request_seq; DELETE FROM _eda_schema_migrations WHERE id >= 5",
      );
      expect(await controller.migrateAndCheckpoint({ sessionId })).toMatchObject({
        status: "migrated",
        schemaVersion: 7,
        headSeq: 1,
        checkpointsWritten: 2,
      });
      expect(storage.rows("SELECT entity_key FROM _eda_event_keys WHERE family='command'")).toEqual(
        [{ entity_key: COMMAND_ID }],
      );
      expect(storage.rows("SELECT through_seq FROM _eda_reducer_checkpoints")).toEqual([
        { through_seq: 1 },
        { through_seq: 1 },
      ]);
      storage.faults = (query) => {
        if (query.includes("fact_json") || query.includes("payload_json"))
          throw new Error("unexpected replay");
      };
      expect(await controller.migrateAndCheckpoint({ sessionId })).toMatchObject({
        status: "up_to_date",
        headSeq: 1,
        checkpointsWritten: 0,
      });
      expect([modelStarts, sinkStarts]).toEqual([0, 0]);
    } finally {
      storage.db.close();
    }
  });

  it("mints session lifecycle identities from a host-owned IdGenerator layer", async () => {
    const storage = new FakeDurableObjectStorage();
    await Effect.runPromise(EDASessionController.migrate(storage));
    const minted: Array<string> = [];
    const idGeneratorLayer = Layer.effect(
      IdGenerator,
      Effect.map(IdGenerator, (live) => ({
        ...live,
        makeEventId: () =>
          live.makeEventId().pipe(Effect.tap((id) => Effect.sync(() => minted.push(id)))),
      })),
    ).pipe(Layer.provide(IdGenerator.Live));
    const host = makeHost(storage, { idGeneratorLayer });

    const terminal = await host.submitAndBlock({
      command: makeCommand(),
      sessionId: SessionId.make(SESSION_ID),
      trace: TRACE,
    });

    expect(minted).toContain(terminal.event.eventId);
    await host.dispose();
  });

  makeMethods(it).effect(
    "cold and warm alarms retry one durable request, then wait for a trusted grant with no alarm",
    () =>
      Effect.gen(function* () {
        const storage = yield* Effect.acquireRelease(
          Effect.sync(
            () =>
              new (class extends SqliteDurableObjectStorage {
                get eventRows() {
                  return this.rows<{ type: string }>("SELECT type FROM _eda_event_log");
                }
              })(),
          ),
          (storage) => Effect.sync(() => storage.db.close()),
        );
        yield* EDASessionController.migrate(storage);
        const deliveries: Array<string> = [];
        let accept = false;
        const scheduler = RunScheduler.Deferred(({ request }) =>
          Effect.gen(function* () {
            assert.isTrue(storage.eventRows.some((row) => row.type === "RunSchedulingRequested"));
            deliveries.push(request.requestId);
            if (!accept)
              return yield* new RunSchedulingDeliveryError({ message: "test authorizer offline" });
          }),
        );
        const firstKeepAlive = new DurableObjectKeepAlive(storage);
        const first = yield* Effect.acquireRelease(
          Effect.sync(() =>
            makeHost(storage, {
              keepAlive: firstKeepAlive,
              runSchedulerLayer: scheduler,
            }),
          ),
          (host) => Effect.promise(() => host.dispose()),
        );
        const scope = { sessionId: SessionId.make(SESSION_ID) };
        assert.deepStrictEqual(
          yield* Effect.promise(() =>
            first.runRequestOutcome({
              ...scope,
              requestId: RunRequestId.make("018f6bd5-2f2a-7b1e-8f1b-1f2e3d4c5b60"),
            }),
          ),
          { _tag: "Unknown" },
        );
        yield* Effect.promise(() => first.submit({ ...scope, command: makeCommand() }));
        yield* Effect.promise(() => waitForEventType(storage, "RunSchedulingRequested"));
        for (let i = 0; i < 100 && firstKeepAlive.activeLeaseCount > 0; i += 1)
          yield* Effect.yieldNow;
        assert.strictEqual(firstKeepAlive.activeLeaseCount, 0);
        assert.isNotNull(storage.alarm);
        const request = Schema.decodeUnknownSync(RunSchedulingRequestRecord)(
          (yield* Effect.promise(() => first.snapshot(scope))).state.runSchedulingRequest,
        );
        assert.deepStrictEqual(
          yield* Effect.promise(() =>
            first.runRequestOutcome({ ...scope, requestId: request.requestId }),
          ),
          { _tag: "Waiting" },
        );
        yield* Effect.promise(() => first.dispose());
        const secondKeepAlive = new DurableObjectKeepAlive(storage);
        const second = yield* Effect.acquireRelease(
          Effect.sync(() =>
            makeHost(storage, {
              keepAlive: secondKeepAlive,
              runSchedulerLayer: scheduler,
            }),
          ),
          (host) => Effect.promise(() => host.dispose()),
        );
        storage.alarm = null;
        yield* Effect.promise(() => second.alarm(scope));
        for (
          let i = 0;
          i < 100 && (deliveries.length < 2 || secondKeepAlive.activeLeaseCount > 0);
          i += 1
        )
          yield* Effect.yieldNow;
        assert.isNotNull(storage.alarm);
        assert.strictEqual(secondKeepAlive.activeLeaseCount, 0);
        assert.isTrue(deliveries.length >= 2);
        assert.isTrue(deliveries.every((id) => id === request.requestId));
        accept = true;
        storage.alarm = null;
        yield* Effect.promise(() => second.alarm(scope));
        yield* Effect.promise(() => waitForEventType(storage, "RunSchedulingDelivered"));
        assert.isNull(storage.alarm);
        const deliveryCount = deliveries.length;
        const parked = yield* Effect.promise(() => second.snapshot(scope));
        assert.strictEqual(parked.state.runs.size, 0);
        assert.strictEqual(parked.state.runSchedulingRequest?.requestId, request.requestId);
        yield* Effect.promise(() => second.dispose());
        const thirdKeepAlive = new DurableObjectKeepAlive(storage);
        const third = yield* Effect.acquireRelease(
          Effect.sync(() =>
            makeHost(storage, {
              keepAlive: thirdKeepAlive,
              runSchedulerLayer: scheduler,
            }),
          ),
          (host) => Effect.promise(() => host.dispose()),
        );
        yield* Effect.promise(() => third.snapshot(scope));
        assert.strictEqual(deliveries.length, deliveryCount);
        // Parked work keeps at most its final heartbeat, which clears without redelivering.
        for (let i = 0; i < 100 && thirdKeepAlive.activeLeaseCount > 0; i += 1)
          yield* Effect.yieldNow;
        if (storage.alarm !== null) {
          storage.alarm = null;
          yield* Effect.promise(() => third.alarm(scope));
        }
        assert.isNull(storage.alarm);
        assert.strictEqual(deliveries.length, deliveryCount);
        const grant = { ...scope, command: new GrantRunCommand({ requestId: request.requestId }) };
        const granted = yield* Effect.promise(() => third.grantRun(grant));
        assert.strictEqual(granted._tag, "Granted");
        assert.deepStrictEqual(yield* Effect.promise(() => third.grantRun(grant)), {
          _tag: "Stale",
        });
        yield* Effect.promise(() => waitForEventType(storage, "CommandCompleted"));
        const complete = yield* Effect.promise(() => third.snapshot(scope));
        assert.strictEqual(complete.state.runs.size, 1);
        assert.isUndefined(complete.state.runSchedulingRequest);
        if (granted._tag !== "Granted") return yield* Effect.die("Expected granted run");
        assert.deepStrictEqual(
          yield* Effect.promise(() =>
            third.runRequestOutcome({ ...scope, requestId: request.requestId }),
          ),
          { _tag: "Granted", runId: granted.runId, status: "Completed" },
        );
        yield* Effect.promise(() => third.dispose());
        const fourth = yield* Effect.acquireRelease(
          Effect.sync(() => makeHost(storage, { runSchedulerLayer: scheduler })),
          (host) => Effect.promise(() => host.dispose()),
        );
        assert.deepStrictEqual(
          yield* Effect.promise(() =>
            fourth.runRequestOutcome({ ...scope, requestId: request.requestId }),
          ),
          { _tag: "Granted", runId: granted.runId, status: "Completed" },
        );
      }),
  );

  makeMethods(it).effect("forwards the scheduler through the lazy host runtime", () =>
    Effect.gen(function* () {
      const storage = new FakeDurableObjectStorage();
      yield* EDASessionController.migrate(storage);
      const calls: Array<RunSchedulingInput> = [];
      const host = yield* Effect.acquireRelease(
        Effect.sync(() =>
          makeHost(storage, {
            runSchedulerLayer: Layer.succeed(RunScheduler, {
              deliver: () =>
                Effect.die(
                  new Error("Unexpected deferred delivery in an immediate scheduling test"),
                ),
              resolve: (input) =>
                Effect.sync(() => {
                  calls.push(input);
                  assert.isFalse(storage.eventRows.some((row) => row.type === "RunStarted"));
                  return LocalRunResolution.make({});
                }),
            }),
          }),
        ),
        (host) => Effect.promise(() => host.dispose()),
      );
      const terminal = yield* Effect.promise(() =>
        host.submitAndBlock({
          command: makeCommand(),
          sessionId: SessionId.make(SESSION_ID),
          trace: TRACE,
        }),
      );
      assert.strictEqual(terminal.event.type, "CommandCompleted");
      assert.deepStrictEqual(calls, [
        { sessionId: SessionId.make(SESSION_ID), commandId: CommandId.make(COMMAND_ID) },
      ]);
    }).pipe(Effect.scoped),
  );
  it("runs idempotent startup migrations", async () => {
    const storage = new FakeDurableObjectStorage();

    await Effect.runPromise(EDASessionController.migrate(storage));
    await Effect.runPromise(EDASessionController.migrate(storage));

    expect(storage.appliedMigrations).toEqual([1, 2, 3, 4, 5, 6, 7]);
    expect(storage.migrationInsertCount).toBe(7);
    expect(storage.createdReducerCheckpointTable).toBe(true);
  });

  it("runs a canned-model command through persistence and cold-start hydration", async () => {
    const storage = new FakeDurableObjectStorage();
    await Effect.runPromise(EDASessionController.migrate(storage));
    const host = makeHost(storage);

    const terminal = await host.submitAndBlock({
      command: makeCommand(),
      sessionId: SessionId.make(SESSION_ID),
      trace: TRACE,
    });
    const snapshot = await host.snapshot({ sessionId: SessionId.make(SESSION_ID), trace: TRACE });
    const messages = durableMessageTranscript(snapshot.state);

    expect(terminal.event.type).toBe("CommandCompleted");
    expect(messages.map((message) => message._tag)).toEqual(["User", "Assistant"]);
    expect(messages[1]).toMatchObject({ _tag: "Assistant", content: { text: "pong" } });
    expect(storage.eventRows.map((row) => row.type)).toContain("CommandAdmitted");
    expect(storage.eventRows.map((row) => row.type)).toContain("CommandCompleted");
    const turnCompletedSeq = storage.eventRows.find((row) => row.type === "TurnCompleted")?.seq;
    expect(turnCompletedSeq).toBeDefined();
    await waitForReducerCheckpointRow(
      storage,
      frameworkReducedStateReducerName,
      (row) => row.through_seq === turnCompletedSeq,
    );
    expect(snapshot.state.lastSeq).toBe(storage.eventRows.at(-1)?.seq);

    await host.dispose();
    const recreated = makeHost(storage);
    const replayedSnapshot = await recreated.snapshot({
      sessionId: SessionId.make(SESSION_ID),
      trace: TRACE,
    });
    const replayedMessages = durableMessageTranscript(replayedSnapshot.state);

    expect(replayedMessages).toEqual(messages);
    expect(replayedSnapshot).toEqual(snapshot);
  });

  it("accepts real compaction policy/executor layers in the Durable Object host", async () => {
    const storage = new FakeDurableObjectStorage();
    await Effect.runPromise(EDASessionController.migrate(storage));
    const host = makeHost(storage, {
      compaction: true,
      parts: [finishedStream("first response"), finishedStream("second response")],
      summary: "First turn summary",
    });

    await host.submitAndBlock({
      command: makeCommand(),
      sessionId: SessionId.make(SESSION_ID),
      trace: TRACE,
    });
    await host.submitAndBlock({
      command: makeCommand("018f6bd5-2f2a-7b1e-8f1d-1f2e3d4c5b6a"),
      sessionId: SessionId.make(SESSION_ID),
      trace: TRACE,
    });
    const snapshot = await host.snapshot({ sessionId: SessionId.make(SESSION_ID), trace: TRACE });

    expect(storage.eventRows.map((row) => row.type)).toEqual(
      expect.arrayContaining([
        "CompactionRequested",
        "CompactionStarted",
        "SummaryCreated",
        "ContextRebased",
        "CompactionCompleted",
      ]),
    );
    expect(storage.summaryRows.length).toBeGreaterThanOrEqual(1);
    expect(snapshot.state.context.currentSummaryId).toBe(storage.summaryRows.at(-1)?.summary_id);
  });

  it("streams live events over WebSocket and advances the ACK attachment", async () => {
    const storage = new FakeDurableObjectStorage();
    await Effect.runPromise(EDASessionController.migrate(storage));
    const host = makeHost(storage);
    const webSocket = new TestWebSocket();

    await host.acceptEventWebSocket({
      afterSeq: SequenceNumber.make(0),
      sessionId: SessionId.make(SESSION_ID),
      trace: TRACE,
      webSocket: webSocket.asWebSocket(),
    });
    const eventsPromise = collectWebSocketEventsUntil(
      host,
      webSocket,
      (event) => event.event.type === "CommandCompleted",
    );

    await host.submit({
      command: makeCommand(),
      sessionId: SessionId.make(SESSION_ID),
      trace: TRACE,
    });
    const events = await eventsPromise;
    const attachment = EDAWebSocketAttachment.make(webSocket.deserializeAttachment());

    expect(events.map((event) => event.event.type)).toContain("CommandCompleted");
    expect(attachment.delivery.lastAckedSeq).toBeGreaterThan(0);
  });

  it("hosts an app projection directly and restores its state after isolate eviction", async () => {
    const storage = new FakeDurableObjectStorage();
    await Effect.runPromise(EDASessionController.migrate(storage));
    const firstHost = makeHost(storage, { webSocketProjection: testWebSocketProjection });
    await firstHost.submitAndBlock({
      command: makeCommand(),
      sessionId: SessionId.make(SESSION_ID),
      trace: TRACE,
    });
    const snapshot = await firstHost.snapshot({
      sessionId: SessionId.make(SESSION_ID),
      trace: TRACE,
    });
    const webSocket = new TestWebSocket();

    await firstHost.acceptEventWebSocket({
      projectionId: testWebSocketProjection.id,
      sessionId: SessionId.make(SESSION_ID),
      trace: TRACE,
      webSocket: webSocket.asWebSocket(),
    });
    const hello = JSON.parse(await webSocket.nextMessage()) as {
      readonly projectedFrameCount: number;
      readonly resumeSeq: number;
      readonly type: string;
    };
    expect(hello).toMatchObject({
      projectedFrameCount: 1,
      resumeSeq: snapshot.state.lastSeq,
      type: "hello",
    });

    const firstEvents = collectProjectedEventsUntil(firstHost, webSocket, "CommandCompleted");
    await firstHost.submit({
      command: makeCommand("018f6bd5-2f2a-7b1e-8f1e-1f2e3d4c5b6a"),
      sessionId: SessionId.make(SESSION_ID),
      trace: TRACE,
    });
    await firstEvents;
    const firstAttachment = EDAWebSocketAttachment.make(webSocket.deserializeAttachment());
    const firstProjectionState = Schema.decodeUnknownSync(ProjectedWebSocketState)(
      firstAttachment.projection?.state,
    );
    expect(firstAttachment.projection?.id).toBe(testWebSocketProjection.id);
    expect(firstProjectionState.projectedFrameCount).toBeGreaterThan(1);

    await firstHost.dispose();
    const secondHost = makeHost(storage, {
      getWebSockets: () => [webSocket.asWebSocket()],
      webSocketProjection: testWebSocketProjection,
    });
    const secondEvents = collectProjectedEventsUntil(secondHost, webSocket, "CommandCompleted");
    await secondHost.submit({
      command: makeCommand("018f6bd5-2f2a-7b1e-8f1f-1f2e3d4c5b6a"),
      sessionId: SessionId.make(SESSION_ID),
      trace: TRACE,
    });
    const restoredFrameCount = await secondEvents;

    expect(restoredFrameCount).toBeGreaterThan(firstProjectionState.projectedFrameCount);
    expect(webSocket.closeCode).toBeUndefined();
  });

  it("ACKs app-suppressed internal event frames without consuming the delivery window", async () => {
    const storage = new FakeDurableObjectStorage();
    await Effect.runPromise(EDASessionController.migrate(storage));
    const host = makeHost(storage, { webSocketProjection: suppressingWebSocketProjection });
    const webSocket = new TestWebSocket();
    await host.submitAndBlock({
      command: makeCommand(),
      sessionId: SessionId.make(SESSION_ID),
      trace: TRACE,
    });

    await host.acceptEventWebSocket({
      afterSeq: SequenceNumber.make(0),
      projectionId: suppressingWebSocketProjection.id,
      sessionId: SessionId.make(SESSION_ID),
      trace: TRACE,
      webSocket: webSocket.asWebSocket(),
    });
    await webSocket.nextMessage();
    await collectProjectedEventsUntil(host, webSocket, "CommandCompleted");

    const attachment = EDAWebSocketAttachment.make(webSocket.deserializeAttachment());
    expect(attachment.delivery.lastAckedSeq).toBeGreaterThan(0);
    expect(webSocket.closeCode).toBeUndefined();
  });

  it("keeps an idle accepted WebSocket silent: no heartbeats, timers, or frames", async () => {
    const storage = new FakeDurableObjectStorage();
    await Effect.runPromise(EDASessionController.migrate(storage));
    const host = makeHost(storage);
    const webSocket = new TestWebSocket();

    await host.acceptEventWebSocket({
      afterSeq: SequenceNumber.make(0),
      sessionId: SessionId.make(SESSION_ID),
      trace: TRACE,
      webSocket: webSocket.asWebSocket(),
    });
    const hello = JSON.parse(await webSocket.nextMessage()) as { readonly _tag: string };
    expect(hello._tag).toBe("hello");
    const sentAfterHello = webSocket.sentCount;

    // The previous implementation parked a subscriber fiber on a 10s heartbeat
    // timer; advancing fake time by an hour would have produced 360 frames.
    vi.useFakeTimers();
    try {
      await vi.advanceTimersByTimeAsync(3_600_000);
    } finally {
      vi.useRealTimers();
    }

    expect(webSocket.sentCount).toBe(sentAfterHello);
    expect(webSocket.closeCode).toBeUndefined();
  });

  it("persists complete in-flight receipts in an attachment that fits Cloudflare's limit", async () => {
    const storage = new FakeDurableObjectStorage();
    await Effect.runPromise(EDASessionController.migrate(storage));
    const host = makeHost(storage);
    const webSocket = new TestWebSocket();

    await host.acceptEventWebSocket({
      afterSeq: SequenceNumber.make(0),
      sessionId: SessionId.make(SESSION_ID),
      trace: TRACE,
      webSocket: webSocket.asWebSocket(),
    });
    await webSocket.nextMessage();
    await host.submitAndBlock({
      command: makeCommand(),
      sessionId: SessionId.make(SESSION_ID),
      trace: TRACE,
    });

    const rawAttachment = webSocket.deserializeAttachment();
    const attachment = Schema.decodeUnknownSync(EDAWebSocketAttachment)(rawAttachment);
    expect(attachment.delivery.inFlight.length).toBeGreaterThan(0);
    expect(attachment.delivery.lastSentFrameId).toBe(attachment.delivery.inFlight.at(-1)?.frameId);
    expect(new TextEncoder().encode(JSON.stringify(rawAttachment)).byteLength).toBeLessThan(16_384);
  });

  it("answers client pings with a pong without event-socket state", async () => {
    const storage = new FakeDurableObjectStorage();
    await Effect.runPromise(EDASessionController.migrate(storage));
    const host = makeHost(storage);
    const webSocket = new TestWebSocket();

    await host.webSocketMessage(webSocket.asWebSocket(), EDA_WEB_SOCKET_PING_MESSAGE);

    expect(await webSocket.nextMessage()).toBe(EDA_WEB_SOCKET_PONG_MESSAGE);
    expect(webSocket.closeCode).toBeUndefined();
  });

  it("logs and contains WebSocket observer failures instead of failing EDA", async () => {
    const storage = new FakeDurableObjectStorage();
    await Effect.runPromise(EDASessionController.migrate(storage));
    const host = makeHost(storage, {
      getWebSockets: () => {
        throw new Error("socket enumeration failed");
      },
    });

    const terminal = await host.submitAndBlock({
      command: makeCommand(),
      sessionId: SessionId.make(SESSION_ID),
      trace: TRACE,
    });

    expect(terminal.event.type).toBe("CommandCompleted");
  });

  it("closes WebSockets with malformed EDA attachments on their first client message", async () => {
    const storage = new FakeDurableObjectStorage();
    await Effect.runPromise(EDASessionController.migrate(storage));
    const host = makeHost(storage);
    const webSocket = new TestWebSocket();
    webSocket.serializeAttachment({ kind: "eda-events-v2", sessionId: SESSION_ID });

    await host.webSocketMessage(
      webSocket.asWebSocket(),
      JSON.stringify(
        EDAWebSocketAckFrame.make({
          _tag: "ack",
          frameId: FrameId.make(1),
          durableThroughSeq: SequenceNumber.make(1),
        }),
      ),
    );

    expect(webSocket.closeCode).toBe(EDA_WS_CLOSE_PROTOCOL_ERROR);
    expect(webSocket.closeReason).toBe("protocol");
  });

  it("closes malformed restored WebSockets discovered during event fanout", async () => {
    const storage = new FakeDurableObjectStorage();
    await Effect.runPromise(EDASessionController.migrate(storage));
    const webSocket = new TestWebSocket();
    webSocket.serializeAttachment({ kind: "eda-events-v1", sessionId: SESSION_ID });
    const host = makeHost(storage, { getWebSockets: () => [webSocket.asWebSocket()] });

    await host.submitAndBlock({
      command: makeCommand(),
      sessionId: SessionId.make(SESSION_ID),
      trace: TRACE,
    });

    expect(webSocket.closeCode).toBe(EDA_WS_CLOSE_PROTOCOL_ERROR);
    expect(webSocket.closeReason).toBe("protocol");
  });

  it("resumes delivery from the persisted cursor after isolate eviction", async () => {
    const storage = new FakeDurableObjectStorage();
    await Effect.runPromise(EDASessionController.migrate(storage));
    const webSocket = new TestWebSocket();

    const firstHost = makeHost(storage);
    await firstHost.acceptEventWebSocket({
      afterSeq: SequenceNumber.make(0),
      sessionId: SessionId.make(SESSION_ID),
      trace: TRACE,
      webSocket: webSocket.asWebSocket(),
    });
    const firstEvents = collectAckedEventsUntil(
      firstHost,
      webSocket,
      (event) => event.event.type === "CommandCompleted",
    );
    await firstHost.submit({
      command: makeCommand(),
      sessionId: SessionId.make(SESSION_ID),
      trace: TRACE,
    });
    await firstEvents;
    await firstHost.dispose();
    const attachment = EDAWebSocketAttachment.make(webSocket.deserializeAttachment());
    expect(attachment.delivery.lastAckedSeq).toBeGreaterThan(0);

    // Simulate isolate eviction: a fresh host with no in-memory socket state,
    // discovering the still-open socket only through getWebSockets().
    const secondHost = makeHost(storage, { getWebSockets: () => [webSocket.asWebSocket()] });
    const secondEvents = collectAckedEventsUntil(
      secondHost,
      webSocket,
      (event) => event.event.type === "CommandCompleted",
    );
    await secondHost.submit({
      command: makeCommand("018f6bd5-2f2a-7b1e-8f1e-1f2e3d4c5b6a"),
      sessionId: SessionId.make(SESSION_ID),
      trace: TRACE,
    });
    const events = await secondEvents;

    const durableSeqs = events
      .filter((event) => event.position.subSeq === 0)
      .map((event) => event.position.seq);
    expect(durableSeqs.length).toBeGreaterThan(0);
    expect(Math.min(...durableSeqs)).toBeGreaterThan(attachment.delivery.lastAckedSeq);
    expect(events.map((event) => event.event.type)).toContain("CommandCompleted");

    // A late duplicate ACK from before eviction must be tolerated, not protocol-closed.
    await secondHost.webSocketMessage(
      webSocket.asWebSocket(),
      JSON.stringify(
        EDAWebSocketAckFrame.make({
          _tag: "ack",
          frameId: FrameId.make(1),
          durableThroughSeq: SequenceNumber.make(1),
        }),
      ),
    );
    expect(webSocket.closeCode).toBeUndefined();
  });

  it("completes cold WebSocket catch-up while startup recovery publishes repair events", async () => {
    const storage = new FakeDurableObjectStorage();
    await Effect.runPromise(EDASessionController.migrate(storage));
    const activeStream = Stream.make(
      Response.makePart("text-delta", { id: "text-1", delta: "partial" }),
    ).pipe(Stream.concat(Stream.never));
    const firstHost = makeHost(storage, { parts: activeStream });

    await firstHost.submit({ command: makeCommand(), sessionId: SessionId.make(SESSION_ID) });
    await waitForEventType(storage, "TurnStarted");
    await firstHost.dispose();

    const webSocket = new TestWebSocket();
    const recoveredHost = makeHost(storage);
    await completeWithin(
      recoveredHost.acceptEventWebSocket({
        afterSeq: SequenceNumber.make(0),
        sessionId: SessionId.make(SESSION_ID),
        trace: TRACE,
        webSocket: webSocket.asWebSocket(),
      }),
    );

    const hello = JSON.parse(await completeWithin(webSocket.nextMessage())) as {
      readonly _tag: string;
    };
    const events = JSON.parse(await completeWithin(webSocket.nextMessage())) as {
      readonly _tag: string;
      readonly events?: ReadonlyArray<CollectedTestEvent>;
    };
    expect(hello._tag).toBe("hello");
    expect(events._tag).toBe("events");
    expect(events.events?.length).toBeGreaterThan(0);
    expect(storage.eventRows.map((row) => row.type)).toEqual(
      expect.arrayContaining(["TurnFailed", "RunFailed", "RunStarted", "TurnStarted"]),
    );
    expect(webSocket.closeCode).toBeUndefined();
  });

  it("runs startup recovery before a cold alarm returns", async () => {
    const storage = new FakeDurableObjectStorage();
    await Effect.runPromise(EDASessionController.migrate(storage));
    const activeStream = Stream.make(
      Response.makePart("text-delta", { id: "text-1", delta: "partial" }),
    ).pipe(Stream.concat(Stream.never));
    const firstHost = makeHost(storage, { parts: activeStream });

    await firstHost.submit({ command: makeCommand(), sessionId: SessionId.make(SESSION_ID) });
    await waitForEventType(storage, "TurnStarted");
    await firstHost.dispose();
    storage.setAlarm(1_000);

    expect(storage.eventRows.map((row) => row.type)).not.toContain("CommandCancelled");

    const alarmHost = makeHost(storage);
    await alarmHost.alarm({ sessionId: SessionId.make(SESSION_ID) });

    expect(storage.eventRows.map((row) => row.type)).toEqual(
      expect.arrayContaining(["TurnFailed", "RunFailed", "RunStarted", "TurnStarted"]),
    );
    expect(storage.alarm).toBeNull();
  });

  it.each([
    { name: "ended", commands: 1 },
    { name: "never used", commands: 0 },
  ])(
    "a cold alarm on an $name session leaves no alarm once the object is quiet",
    async ({ commands }) => {
      const storage = new FakeDurableObjectStorage();
      await Effect.runPromise(EDASessionController.migrate(storage));
      const scope = { sessionId: SessionId.make(SESSION_ID) };
      const firstHost = makeHost(storage);
      if (commands > 0) await firstHost.submitAndBlock({ ...scope, command: makeCommand() });
      else await firstHost.snapshot(scope);
      await firstHost.dispose();

      const keepAlive = new DurableObjectKeepAlive(storage);
      const alarmHost = makeHost(storage, { keepAlive });
      storage.alarm = null;
      await alarmHost.alarm(scope);
      await quiesce();

      expect(keepAlive.activeLeaseCount).toBe(0);
      expect(storage.alarm).toBeNull();
      await alarmHost.dispose();
    },
  );

  it("a cold alarm keeps waking a session whose queued message is still running", async () => {
    const storage = new FakeDurableObjectStorage();
    await Effect.runPromise(EDASessionController.migrate(storage));
    const scope = { sessionId: SessionId.make(SESSION_ID) };
    const activeStream = Stream.make(
      Response.makePart("text-delta", { id: "text-1", delta: "partial" }),
    ).pipe(Stream.concat(Stream.never));
    const firstHost = makeHost(storage, { parts: activeStream });
    await firstHost.submit({ ...scope, command: makeCommand() });
    await waitForEventType(storage, "TurnStarted");
    await firstHost.submit({
      ...scope,
      command: makeCommand("018f6bd5-2f2a-7b1e-8f1f-1f2e3d4c5b6a"),
    });
    await firstHost.dispose();

    const keepAlive = new DurableObjectKeepAlive(storage);
    const alarmHost = makeHost(storage, { keepAlive, parts: activeStream });
    storage.alarm = null;
    await alarmHost.alarm(scope);
    await quiesce();

    expect(storage.eventRows.filter((row) => row.type === "TurnStarted")).toHaveLength(2);
    expect(keepAlive.activeLeaseCount).toBeGreaterThan(0);
    expect(storage.alarm).not.toBeNull();
    await alarmHost.dispose();
  });

  it("a cold alarm whose first drain fails keeps the queued message's wakeup until a retry runs it", async () => {
    const storage = new SqliteDurableObjectStorage();
    const sessionId = SessionId.make(SESSION_ID);
    const config = { modelSelection: { provider: "test", modelId: "test-model" } };
    const modelResolverLayer = ModelResolver.Fixed.pipe(
      Layer.provide(makeLanguageModelLayer({ parts: Stream.never })),
    );
    const parked = new EDASessionController({
      config,
      modelResolverLayer,
      runSchedulerLayer: Layer.succeed(RunScheduler, {
        resolve: () => Effect.never,
        deliver: () => Effect.void,
      }),
      storage,
    });
    await parked.submit({ sessionId, command: makeCommand() });
    await parked.dispose();

    const alarms = new DurableObjectAlarmScheduler(storage);
    await alarms.request("runtime", Date.now() - 100);
    const keepAlive = new DurableObjectKeepAlive(alarms.owner("runtime"));
    const host = new EDASessionController({
      config,
      keepAlive,
      modelResolverLayer,
      storage,
    });
    const fireAlarm = () =>
      runEDASessionAlarm({
        alarms,
        now: () => Date.now(),
        runRuntime: () => host.alarm({ sessionId }),
        runBuilderSlices: undefined,
        maxBuilderFailures: 3,
        builderRetryDelayMs: 1_000,
        onBuilderFailure: () => undefined,
      });
    let failures = 0;
    storage.faults = (query) => {
      if (failures === 0 && query.includes("INSERT INTO _eda_event_log")) {
        failures += 1;
        throw new Error("transient append failure");
      }
    };

    await expect(fireAlarm()).rejects.toThrow();
    expect(failures).toBe(1);
    expect(storage.rows("SELECT owner FROM _eda_alarm_wakeups")).toEqual([{ owner: "runtime" }]);

    storage.faults = undefined;
    await fireAlarm();
    await quiesce();
    expect(storage.rows("SELECT type FROM _eda_event_log").map((row) => row.type)).toContain(
      "TurnStarted",
    );
    expect(storage.alarm).not.toBeNull();
    await host.dispose();
    storage.db.close();
  });

  it("retries runtime construction after a rejected build", async () => {
    const storage = new FakeDurableObjectStorage();
    await Effect.runPromise(EDASessionController.migrate(storage));
    let attempts = 0;
    const modelLayer: Layer.Layer<LanguageModel.LanguageModel> = Layer.unwrap(
      Effect.sync<Layer.Layer<LanguageModel.LanguageModel>>(() => {
        attempts += 1;
        if (attempts === 1) {
          throw new Error("model layer unavailable");
        }
        return makeLanguageModelLayer(finishedStream("pong"));
      }),
    );
    const host = makeHost(storage, { modelLayer });

    await expect(host.snapshot({ sessionId: SessionId.make(SESSION_ID) })).rejects.toThrow(
      "model layer unavailable",
    );

    const snapshot = await host.snapshot({ sessionId: SessionId.make(SESSION_ID) });
    expect(attempts).toBe(2);
    expect(snapshot.state.lastSeq).toBe(0);
  });

  it("shuts down keepalive alarm state on destroy", async () => {
    const storage = new FakeDurableObjectStorage();
    const keepAlive = new DurableObjectKeepAlive(storage, undefined, {
      intervalMs: 5_000,
      now: () => 1_000,
    });
    const lease = await keepAlive.acquire();
    const host = makeHost(storage, { keepAlive });

    expect(storage.alarm).toBe(6_000);

    await host.destroy({ sessionId: SessionId.make(SESSION_ID) });
    await lease.release();

    expect(storage.alarm).toBeNull();
  });

  it("hydrates app reducer state from checkpoint plus tail when the host is recreated", async () => {
    const storage = new FakeDurableObjectStorage();
    const appEvents = Schema.Struct({
      ...DurableEventEnvelope.fields,
      namespace: Schema.Literal("test-app"),
      type: Schema.Literal("ExternalFact"),
      payload: Schema.Struct({ value: Schema.String }),
    });
    const reducer = EDAReducer.forEvents(appEvents, {
      name: "test.app-events",
      schemaVersion: 1,
      initial: { seen: [] },
      stateSchema: Schema.Struct({ seen: Schema.Array(Schema.String) }),
      reduce: (state, event) => ({ seen: [...state.seen, event.event.payload.value] }),
    });
    await Effect.runPromise(EDASessionController.migrate(storage));
    const firstHost = makeHost(storage, { appEvents, reducers: [reducer] });

    await firstHost.submitBatch({
      sessionId: SessionId.make(SESSION_ID),
      trace: TRACE,
      items: [appFact("first")],
    });
    await firstHost.dispose();

    const recreated = makeHost(storage, { appEvents, reducers: [reducer] });
    await recreated.snapshot({ sessionId: SessionId.make(SESSION_ID) });
    await waitForReducerCheckpointRow(storage, reducer.name, (row) => row.through_seq === 1);
    await recreated.submitBatch({
      sessionId: SessionId.make(SESSION_ID),
      trace: TRACE,
      items: [appFact("second")],
    });
    const snapshot = await recreated.snapshot({
      sessionId: SessionId.make(SESSION_ID),
      trace: TRACE,
    });

    expect(snapshot.reducerStates.get(reducer.name)).toEqual({ seen: ["first", "second"] });
  });

  it("rejects attempts to reuse one DO storage instance for a different session", async () => {
    const storage = new FakeDurableObjectStorage();
    await Effect.runPromise(EDASessionController.migrate(storage));
    const host = makeHost(storage);

    await host.submit({
      command: makeCommand(),
      sessionId: SessionId.make(SESSION_ID),
      trace: TRACE,
    });

    await expect(
      host.snapshot({ sessionId: SessionId.make(OTHER_SESSION_ID), trace: TRACE }),
    ).rejects.toThrow("scoped to session");
  });
});

class TestWebSocket {
  private attachment: unknown;
  private closed = false;
  private readonly messages: string[] = [];
  private readonly waiters: Array<(message: string) => void> = [];
  closeCode: number | undefined;
  closeReason: string | undefined;
  sentCount = 0;
  readonly readyState = 1;

  asWebSocket(): WebSocket {
    return this as unknown as WebSocket;
  }

  send(message: string | ArrayBuffer | ArrayBufferView): void {
    if (this.closed) {
      throw new Error("WebSocket is closed");
    }
    if (typeof message !== "string") {
      throw new Error("Expected text WebSocket frame");
    }
    this.sentCount += 1;
    const waiter = this.waiters.shift();
    if (waiter !== undefined) {
      waiter(message);
      return;
    }
    this.messages.push(message);
  }

  close(code?: number, reason?: string): void {
    this.closed = true;
    this.closeCode = code;
    this.closeReason = reason;
  }

  serializeAttachment(attachment: unknown): void {
    this.attachment = attachment;
  }

  deserializeAttachment(): unknown {
    return this.attachment;
  }

  nextMessage(): Promise<string> {
    const message = this.messages.shift();
    if (message !== undefined) {
      return Promise.resolve(message);
    }
    return new Promise((resolve) => this.waiters.push(resolve));
  }
}

interface CollectedTestEvent {
  readonly event: { readonly type: string };
  readonly position: { readonly seq: number; readonly subSeq: number };
}

const collectProjectedEventsUntil = async (
  host: EDASessionController<ProjectedWebSocketState>,
  webSocket: TestWebSocket,
  terminalType: string,
): Promise<number> => {
  let latestProjectedFrameCount = 0;
  while (true) {
    const frame = JSON.parse(await webSocket.nextMessage()) as {
      readonly durableThroughSeq?: number;
      readonly events?: ReadonlyArray<CollectedTestEvent>;
      readonly frameId?: number;
      readonly projectedFrameCount: number;
      readonly type: string;
    };
    latestProjectedFrameCount = frame.projectedFrameCount;
    if (
      frame.type === "events" &&
      frame.frameId !== undefined &&
      frame.durableThroughSeq !== undefined
    ) {
      await host.webSocketMessage(
        webSocket.asWebSocket(),
        JSON.stringify({
          durableThroughSeq: frame.durableThroughSeq,
          frameId: frame.frameId,
          type: "ack",
        }),
      );
      if (frame.events?.some((event) => event.event.type === terminalType) === true) {
        return latestProjectedFrameCount;
      }
    }
  }
};

/** ACK every events frame like a live client, without closing the socket afterwards. */
const collectAckedEventsUntil = async (
  host: EDASessionController,
  webSocket: TestWebSocket,
  predicate: (event: CollectedTestEvent) => boolean,
) => {
  const events: CollectedTestEvent[] = [];
  let timeout: ReturnType<typeof setTimeout> | undefined;
  const timeoutPromise = new Promise<never>((_, reject) => {
    timeout = setTimeout(() => reject(new Error("Timed out waiting for WebSocket event")), 10_000);
  });
  const readPromise = (async () => {
    while (true) {
      const frame = JSON.parse(await webSocket.nextMessage()) as {
        readonly _tag: string;
        readonly durableThroughSeq?: number;
        readonly events?: Array<CollectedTestEvent>;
        readonly frameId?: number;
      };
      if (frame._tag === "hello" || frame._tag === "heartbeat" || frame._tag === "pong") {
        continue;
      }
      if (frame._tag !== "events" || frame.events === undefined || frame.frameId === undefined) {
        throw new Error(`Unexpected WebSocket frame ${JSON.stringify(frame)}`);
      }
      events.push(...frame.events);
      await host.webSocketMessage(
        webSocket.asWebSocket(),
        JSON.stringify(
          EDAWebSocketAckFrame.make({
            _tag: "ack",
            frameId: FrameId.make(frame.frameId),
            durableThroughSeq: SequenceNumber.make(frame.durableThroughSeq ?? 0),
          }),
        ),
      );
      if (frame.events.some(predicate)) {
        return events;
      }
    }
  })();
  try {
    return await Promise.race([readPromise, timeoutPromise]);
  } finally {
    if (timeout !== undefined) {
      clearTimeout(timeout);
    }
  }
};

const collectWebSocketEventsUntil = async (
  host: EDASessionController,
  webSocket: TestWebSocket,
  predicate: (event: CollectedTestEvent) => boolean,
) => {
  try {
    return await collectAckedEventsUntil(host, webSocket, predicate);
  } finally {
    webSocket.close(1000, "test complete");
    await host.webSocketClose(webSocket.asWebSocket());
  }
};

const waitForEventType = async (
  storage: { readonly eventRows: ReadonlyArray<{ readonly type: string }> },
  type: string,
  timeoutMs = 1_000,
): Promise<void> => {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (storage.eventRows.some((row) => row.type === type)) {
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 1));
  }
  throw new Error(`Timed out waiting for ${type}`);
};

/** Lets work an alarm handler left behind run to its next wait, as an object does before it hibernates. */
const quiesce = () => new Promise((resolve) => setTimeout(resolve, 50));

const completeWithin = async <A>(promise: Promise<A>, timeoutMs = 2_000): Promise<A> => {
  let timeout: ReturnType<typeof setTimeout> | undefined;
  const timeoutPromise = new Promise<never>((_, reject) => {
    timeout = setTimeout(() => reject(new Error("Timed out waiting for operation")), timeoutMs);
  });
  try {
    return await Promise.race([promise, timeoutPromise]);
  } finally {
    if (timeout !== undefined) clearTimeout(timeout);
  }
};

interface FakeEventRow {
  readonly event_id: string;
  readonly namespace: string;
  readonly type: string;
  readonly schema_version: number;
  readonly created_at_ms: number;
  readonly trace_json: string;
  readonly fact_json: string;
  readonly dedupe_key: string | null;
  readonly seq: number;
}

interface FakeCommandRow {
  readonly command_id: string;
  readonly admitted_seq: number;
  readonly status: string;
  readonly idempotency_key: string | null;
  readonly payload_json: string;
}

interface FakeCommandInputRow {
  readonly command_id: string;
  readonly admitted_seq: number;
  readonly payload_json: string;
}

interface FakeMessageRow {
  readonly message_id: string;
  readonly context_seq: number;
  readonly payload_json: string;
}

interface FakeSummaryRow {
  readonly summary_id: string;
  readonly created_seq: number;
  readonly payload_json: string;
}

interface FakeReducerCheckpointRow {
  readonly reducer_name: string;
  readonly schema_version: number;
  readonly through_seq: number;
  readonly payload_json: string;
  readonly updated_at_ms: number;
}

class FakeDurableObjectStorage implements EDASessionDurableObjectStorage {
  readonly sql = {
    exec: <Row = Record<string, unknown>>(query: string, ...bindings: ReadonlyArray<unknown>) =>
      this.exec<Row>(query, ...bindings),
  };
  alarm: number | null = null;
  private migrations = new Set<number>();
  private rows: Array<FakeEventRow> = [];
  private commands: Array<FakeCommandRow> = [];
  private commandInputs: Array<FakeCommandInputRow> = [];
  private messages: Array<FakeMessageRow> = [];
  private summaries: Array<FakeSummaryRow> = [];
  private reducerCheckpoints: Array<FakeReducerCheckpointRow> = [];
  private reducerCheckpointTableCreated = false;
  private migrationInserts = 0;

  get appliedMigrations(): ReadonlyArray<number> {
    return Array.from(this.migrations).sort((left, right) => left - right);
  }

  get createdReducerCheckpointTable(): boolean {
    return this.reducerCheckpointTableCreated;
  }

  get eventRows(): ReadonlyArray<{ readonly seq: number; readonly type: string }> {
    return this.rows.map((row) => ({
      seq: row.seq,
      type: row.type,
    }));
  }

  get migrationInsertCount(): number {
    return this.migrationInserts;
  }

  get summaryRows(): ReadonlyArray<FakeSummaryRow> {
    return this.summaries.map((row) => ({ ...row }));
  }

  get reducerCheckpointRows(): ReadonlyArray<FakeReducerCheckpointRow> {
    return this.reducerCheckpoints.map((row) => ({ ...row }));
  }

  getAlarm(): number | null {
    return this.alarm;
  }

  setAlarm(scheduledTimeMs: number): void {
    this.alarm = scheduledTimeMs;
  }

  deleteAlarm(): void {
    this.alarm = null;
  }

  transactionSync<A>(closure: () => A): A {
    const rows = this.rows.map((row) => ({ ...row }));
    const commands = this.commands.map((row) => ({ ...row }));
    const commandInputs = this.commandInputs.map((row) => ({ ...row }));
    const messages = this.messages.map((row) => ({ ...row }));
    const summaries = this.summaries.map((row) => ({ ...row }));
    const reducerCheckpoints = this.reducerCheckpoints.map((row) => ({ ...row }));
    const migrations = new Set(this.migrations);
    const reducerCheckpointTableCreated = this.reducerCheckpointTableCreated;
    const migrationInserts = this.migrationInserts;
    try {
      return closure();
    } catch (error) {
      this.rows = rows;
      this.commands = commands;
      this.commandInputs = commandInputs;
      this.messages = messages;
      this.summaries = summaries;
      this.reducerCheckpoints = reducerCheckpoints;
      this.migrations = migrations;
      this.reducerCheckpointTableCreated = reducerCheckpointTableCreated;
      this.migrationInserts = migrationInserts;
      throw error;
    }
  }

  private exec<Row = Record<string, unknown>>(
    query: string,
    ...bindings: ReadonlyArray<unknown>
  ): DurableObjectSqlCursor<Row> {
    const normalized = query.replace(/\s+/g, " ").trim().toUpperCase();

    if (normalized.startsWith("CREATE TABLE IF NOT EXISTS _EDA_REDUCER_CHECKPOINTS")) {
      this.reducerCheckpointTableCreated = true;
      return cursor<Row>([]);
    }

    if (
      normalized.startsWith("CREATE TABLE") ||
      normalized.startsWith("ALTER TABLE") ||
      normalized.startsWith("CREATE INDEX") ||
      normalized.startsWith("CREATE UNIQUE INDEX") ||
      normalized.startsWith("DROP TABLE") ||
      normalized.startsWith("DELETE FROM _EDA_SCHEMA_MIGRATIONS")
    ) {
      return cursor<Row>([]);
    }

    if (
      normalized.startsWith("SELECT SEQ, TYPE, CASE WHEN") ||
      normalized.startsWith("INSERT OR IGNORE INTO _EDA_EVENT_KEYS") ||
      normalized.startsWith("SELECT E.SEQ, E.FACT_JSON FROM _EDA_EVENT_KEYS")
    )
      return cursor<Row>([]);
    if (normalized.includes("FROM _EDA_EVENT_LOG E WHERE E.SEQ IN ("))
      return cursor<Row>(this.rows.filter((row) => bindings.includes(row.seq)) as Array<Row>);

    if (normalized.includes("SELECT COALESCE(MAX(ID), 0) AS VERSION")) {
      return cursor<Row>([{ version: Math.max(0, ...Array.from(this.migrations)) } as Row]);
    }

    if (normalized.includes("SELECT COALESCE(MAX(SEQ), 0) AS HEAD FROM _EDA_EVENT_LOG")) {
      return cursor<Row>([
        { head: this.rows.reduce((max, row) => Math.max(max, row.seq), 0) } as Row,
      ]);
    }

    if (normalized.startsWith("INSERT INTO _EDA_SCHEMA_MIGRATIONS")) {
      this.migrations.add(Number(bindings[0]));
      this.migrationInserts += 1;
      return cursor<Row>([]);
    }

    if (normalized.startsWith("INSERT INTO _EDA_EVENT_LOG")) {
      const [
        eventId,
        namespace,
        type,
        schemaVersion,
        createdAtMs,
        traceJson,
        payloadJson,
        dedupeKey,
      ] = bindings;
      this.rows.push({
        event_id: String(eventId),
        namespace: String(namespace),
        type: String(type),
        schema_version: Number(schemaVersion),
        created_at_ms: Number(createdAtMs),
        trace_json: String(traceJson),
        fact_json: String(payloadJson),
        dedupe_key: dedupeKey === null ? null : String(dedupeKey),
        seq: nextSeq(this.rows),
      });
      return cursor<Row>([]);
    }

    if (
      normalized.includes(
        "SELECT SEQ, EVENT_ID, NAMESPACE, TYPE, SCHEMA_VERSION, CREATED_AT_MS, TRACE_JSON, FACT_JSON",
      ) &&
      normalized.includes("WHERE EVENT_ID = ?")
    ) {
      const [eventId] = bindings;
      return cursor<Row>(this.rows.filter((row) => row.event_id === eventId) as Array<Row>);
    }

    if (
      normalized.includes(
        "SELECT SEQ, EVENT_ID, NAMESPACE, TYPE, SCHEMA_VERSION, CREATED_AT_MS, TRACE_JSON, FACT_JSON",
      ) &&
      normalized.includes("WHERE SEQ >= ?") &&
      !normalized.includes(" OR ")
    ) {
      const [seq] = bindings;
      return cursor<Row>(
        this.rows
          .filter((row) => row.seq >= Number(seq))
          .sort((left, right) => left.seq - right.seq) as Array<Row>,
      );
    }

    if (
      (normalized.includes(
        "SELECT SEQ, EVENT_ID, NAMESPACE, TYPE, SCHEMA_VERSION, CREATED_AT_MS, TRACE_JSON, FACT_JSON",
      ) ||
        normalized.includes(
          "SELECT E.SEQ, E.EVENT_ID, E.NAMESPACE, E.TYPE, E.SCHEMA_VERSION, E.CREATED_AT_MS, E.TRACE_JSON, E.FACT_JSON",
        )) &&
      (normalized.includes("WHERE SEQ > ?") || normalized.includes("WHERE E.SEQ > ?"))
    ) {
      const [afterSeq, throughSeq, limit] = bindings;
      const numericAfterSeq = Number(afterSeq);
      const numericThroughSeq = normalized.includes("SEQ <= ?") ? Number(throughSeq) : undefined;
      const numericLimit =
        normalized.includes("LIMIT ?") || normalized.includes("ELSE ?3")
          ? Number(numericThroughSeq === undefined ? throughSeq : limit)
          : undefined;
      return cursor<Row>(
        this.rows
          .filter(
            (row) =>
              row.seq > numericAfterSeq &&
              (numericThroughSeq === undefined || row.seq <= numericThroughSeq),
          )
          .sort((left, right) => left.seq - right.seq)
          .slice(0, numericLimit) as Array<Row>,
      );
    }

    if (
      normalized.includes(
        "SELECT SEQ, EVENT_ID, NAMESPACE, TYPE, SCHEMA_VERSION, CREATED_AT_MS, TRACE_JSON, FACT_JSON",
      ) &&
      normalized.includes("WHERE SEQ = ?")
    ) {
      const [seq] = bindings;
      return cursor<Row>(this.rows.filter((row) => row.seq === Number(seq)) as Array<Row>);
    }

    if (normalized.startsWith("INSERT INTO _EDA_COMMAND_STATE")) {
      const [commandId, admittedSeq, status] = bindings;
      const existing = this.commands.findIndex((row) => row.command_id === commandId);
      const next: FakeCommandRow = {
        command_id: String(commandId),
        admitted_seq: Number(admittedSeq),
        status: String(status),
        idempotency_key: bindings.length === 5 ? (bindings[3] as string | null) : null,
        payload_json: String(bindings.length === 5 ? bindings[4] : bindings[3]),
      };
      if (existing === -1) {
        this.commands.push(next);
      } else {
        this.commands[existing] = {
          ...this.commands[existing]!,
          status: next.status,
          payload_json: next.payload_json,
          ...(bindings.length === 5
            ? { admitted_seq: next.admitted_seq, idempotency_key: next.idempotency_key }
            : {}),
        };
      }
      return cursor<Row>([]);
    }

    if (normalized.includes("SELECT ADMITTED_SEQ FROM _EDA_COMMAND_STATE")) {
      if (normalized.includes("WHERE STATUS IN")) {
        return cursor<Row>(
          this.commands
            .filter((row) => row.status === "admitted" || row.status === "started")
            .sort((left, right) => left.admitted_seq - right.admitted_seq)
            .map(({ admitted_seq }) => ({ admitted_seq }) as Row),
        );
      }
      const [value] = bindings;
      if (normalized.includes("WHERE STATUS = ?")) {
        return cursor<Row>(
          this.commands
            .filter((row) => row.status === value)
            .sort((left, right) => left.admitted_seq - right.admitted_seq)
            .map(({ admitted_seq }) => ({ admitted_seq }) as Row),
        );
      }
      const rows = normalized.includes("WHERE IDEMPOTENCY_KEY = ?")
        ? this.commands.filter((row) => row.idempotency_key === value)
        : this.commands.filter((row) => row.command_id === value);
      return cursor<Row>(rows.map(({ admitted_seq }) => ({ admitted_seq }) as Row));
    }

    if (normalized.startsWith("INSERT INTO _EDA_COMMAND_INPUTS")) {
      const [commandId, admittedSeq, payloadJson] = bindings;
      const existing = this.commandInputs.findIndex((row) => row.command_id === commandId);
      const next = {
        command_id: String(commandId),
        admitted_seq: Number(admittedSeq),
        payload_json: String(payloadJson),
      } satisfies FakeCommandInputRow;
      if (existing === -1) {
        this.commandInputs.push(next);
      } else {
        this.commandInputs[existing] = next;
      }
      return cursor<Row>([]);
    }

    if (normalized.includes("SELECT PAYLOAD_JSON FROM _EDA_COMMAND_INPUTS")) {
      const [commandId] = bindings;
      return cursor<Row>(
        this.commandInputs
          .filter((row) => row.command_id === commandId)
          .map(({ payload_json }) => ({ payload_json }) as Row),
      );
    }

    if (normalized.startsWith("INSERT INTO _EDA_CONTEXT_MESSAGES")) {
      const [messageId, contextSeq, payloadJson] = bindings;
      const existing = this.messages.findIndex((row) => row.message_id === messageId);
      const next = {
        message_id: String(messageId),
        context_seq: Number(contextSeq),
        payload_json: String(payloadJson),
      } satisfies FakeMessageRow;
      if (existing === -1) {
        this.messages.push(next);
      } else {
        this.messages[existing] = next;
      }
      return cursor<Row>([]);
    }

    if (normalized.includes("SELECT CONTEXT_SEQ, PAYLOAD_JSON FROM _EDA_CONTEXT_MESSAGES")) {
      const [value] = bindings;
      const selected = normalized.includes("WHERE CONTEXT_SEQ = ?")
        ? this.messages.filter((row) => row.context_seq === Number(value))
        : this.messages.filter((row) => row.message_id === value);
      return cursor<Row>(
        selected.map(({ context_seq, payload_json }) => ({ context_seq, payload_json }) as Row),
      );
    }

    if (normalized.startsWith("INSERT INTO _EDA_CONTEXT_SUMMARIES")) {
      const [summaryId, createdSeq, payloadJson] = bindings;
      const existing = this.summaries.findIndex((row) => row.summary_id === summaryId);
      const next = {
        summary_id: String(summaryId),
        created_seq: Number(createdSeq),
        payload_json: String(payloadJson),
      } satisfies FakeSummaryRow;
      if (existing === -1) {
        this.summaries.push(next);
      } else {
        this.summaries[existing] = next;
      }
      return cursor<Row>([]);
    }

    if (normalized.includes("SELECT SUMMARY_ID, PAYLOAD_JSON FROM _EDA_CONTEXT_SUMMARIES")) {
      return cursor<Row>(
        this.summaries
          .slice()
          .sort((left, right) => right.created_seq - left.created_seq)
          .map(({ summary_id, payload_json }) => ({ summary_id, payload_json }) as Row),
      );
    }

    if (
      normalized.includes("SELECT PAYLOAD_JSON FROM _EDA_CONTEXT_SUMMARIES WHERE CREATED_SEQ = ?")
    ) {
      const [createdSeq] = bindings;
      return cursor<Row>(
        this.summaries
          .filter((row) => row.created_seq === Number(createdSeq))
          .map(({ payload_json }) => ({ payload_json }) as Row),
      );
    }

    if (
      normalized.includes("SELECT PAYLOAD_JSON FROM _EDA_CONTEXT_SUMMARIES WHERE SUMMARY_ID = ?")
    ) {
      const [summaryId] = bindings;
      return cursor<Row>(
        this.summaries
          .filter((row) => row.summary_id === summaryId)
          .map(({ payload_json }) => ({ payload_json }) as Row),
      );
    }

    if (normalized.startsWith("INSERT INTO _EDA_REDUCER_CHECKPOINTS")) {
      const [reducerName, schemaVersion, throughSeq, payloadJson, updatedAtMs] = bindings;
      const existing = this.reducerCheckpoints.findIndex((row) => row.reducer_name === reducerName);
      const next = {
        reducer_name: String(reducerName),
        schema_version: Number(schemaVersion),
        through_seq: Number(throughSeq),
        payload_json: String(payloadJson),
        updated_at_ms: Number(updatedAtMs),
      } satisfies FakeReducerCheckpointRow;
      if (existing === -1) {
        this.reducerCheckpoints.push(next);
      } else {
        this.reducerCheckpoints[existing] = next;
      }
      return cursor<Row>([]);
    }

    if (
      normalized.includes(
        "SELECT REDUCER_NAME, SCHEMA_VERSION, THROUGH_SEQ, PAYLOAD_JSON, UPDATED_AT_MS",
      )
    ) {
      const [reducerName] = bindings;
      return cursor<Row>(
        this.reducerCheckpoints.filter((row) => row.reducer_name === reducerName) as Array<Row>,
      );
    }

    if (
      normalized.startsWith("DELETE FROM _EDA_REDUCER_CHECKPOINT_CHUNKS") ||
      normalized.startsWith("INSERT INTO _EDA_REDUCER_CHECKPOINT_CHUNKS") ||
      normalized.includes("FROM _EDA_REDUCER_CHECKPOINT_CHUNKS")
    ) {
      return cursor<Row>([]);
    }

    throw new Error(`Unsupported fake SQL query: ${query}`);
  }
}

const cursor = <Row>(items: Array<Row>): DurableObjectSqlCursor<Row> => ({
  one: () => {
    const row = items[0];
    if (row === undefined) {
      throw new Error("Expected one SQL row");
    }
    return row;
  },
  toArray: () => items,
});

const nextSeq = (rows: ReadonlyArray<FakeEventRow>): number =>
  rows.reduce((max, row) => Math.max(max, row.seq), 0) + 1;

// Reviewer repros (gpt-6-astra, FR-1 review round 2, review-rpc.ts and review-framework.ts): the
// store keeps the JSON form of a result or event, so the decide RPC must check and return that form.
describe("EDASessionController decide over SQLite", () => {
  const ProbeEvent = Schema.Struct({
    ...DurableEventEnvelope.fields,
    namespace: Schema.Literal("test.rpc"),
    type: Schema.Literal("Fact"),
    payload: Schema.Struct({}),
  });
  const decideInput = (decider: string) => ({
    sessionId: SessionId.make(SESSION_ID),
    decider,
    input: { key: "k" },
  });
  const withController = async <A>(
    deciders: ReadonlyArray<EDADecider>,
    use: (controller: EDASessionController, storage: SqliteDurableObjectStorage) => Promise<A>,
  ): Promise<A> => {
    const storage = new SqliteDurableObjectStorage();
    await Effect.runPromise(EDASessionController.migrate(storage));
    const controller = new EDASessionController({
      storage,
      config: { modelSelection: { provider: "test", modelId: "test-model" } },
      appEvents: ProbeEvent,
      deciders,
      modelResolverLayer: ModelResolver.Fixed.pipe(
        Layer.provide(makeLanguageModelLayer({ parts: Stream.empty })),
      ),
    });
    try {
      return await use(controller, storage);
    } finally {
      await controller.dispose();
      storage.db.close();
    }
  };
  const loggedTypes = (storage: SqliteDurableObjectStorage) =>
    storage
      .rows<{ readonly type: string }>("SELECT type FROM _eda_event_log ORDER BY seq")
      .map((row) => row.type);
  const noteDecider = (name: string, note: Schema.Codec<string | undefined, unknown>) =>
    EDADecider.define({
      name,
      input: Schema.Struct({ key: Schema.String }),
      events: ProbeEvent,
      result: Schema.Struct({ note }),
      rejection: Schema.Never,
      idempotencyKey: (input) => input.key,
      decide: () => ({
        _tag: "Accept",
        items: [{ namespace: "test.rpc", type: "Fact", schemaVersion: schemaV1, payload: {} }],
        result: { note: undefined },
      }),
    });

  it("returns the stored result on the first call and every replay", async () => {
    const optional = EDADecider.define({
      name: "test.Optional",
      input: Schema.Struct({ key: Schema.String }),
      events: ProbeEvent,
      result: Schema.Struct({ note: Schema.optional(Schema.String) }),
      rejection: Schema.Never,
      idempotencyKey: (input) => input.key,
      decide: () => ({
        _tag: "Accept",
        items: [{ namespace: "test.rpc", type: "Fact", schemaVersion: schemaV1, payload: {} }],
        result: { note: undefined },
      }),
    });
    const result = await withController([optional], async (controller, storage) => {
      const first = await controller.decide(decideInput(optional.name));
      const retry = await controller.decide(decideInput(optional.name));
      return { first, retry, logged: loggedTypes(storage) };
    });
    expect(result.first).toStrictEqual({
      _tag: "Accepted",
      result: {},
      acceptedSeq: 1,
      replayed: false,
    });
    expect(result.retry).toStrictEqual({ ...result.first, replayed: true });
    expect(result.logged).toEqual(["DeciderAccepted", "Fact"]);
  });

  it("refuses a result its schema cannot read back from the store, committing nothing", async () => {
    const required = noteDecider("test.RequiredUndefined", Schema.UndefinedOr(Schema.String));
    const result = await withController([required], async (controller, storage) => ({
      first: await controller.decide(decideInput(required.name)).catch((error: unknown) => error),
      retry: await controller.decide(decideInput(required.name)).catch((error: unknown) => error),
      logged: loggedTypes(storage),
    }));
    expect(result.first).toMatchObject({ _tag: "EDADeciderError", reason: "invalid_output" });
    expect(result.retry).toMatchObject({ _tag: "EDADeciderError", reason: "invalid_output" });
    expect(result.logged).toEqual([]);
  });

  it("refuses an imported tool result whose JSON loses its result, and stays usable", async () => {
    const id = (n: number) => `018f6bd5-2f2a-7b1e-8f1a-1f2e3d4c5b${String(n).padStart(2, "0")}`;
    // As the reviewer built it: the canonical schema decodes the in-memory event.
    const imported = Schema.decodeUnknownSync(AssistantMessageImportedEvent)(
      DurableEventEnvelope.make({
        namespace: effectDurableAgentNamespace,
        type: assistantMessageImportedEventType,
        schemaVersion: schemaV1,
        durability: "durable",
        eventId: EventId.make(id(1)),
        sessionId: SessionId.make(SESSION_ID),
        createdAtMs: UnixEpochMillis.make(1_715_000_000_000),
        payload: {
          messageId: id(2),
          runId: id(3),
          turnId: id(4),
          inferenceId: id(5),
          promptParts: [
            Prompt.toolResultPart({ id: "t1", name: "noop", isFailure: false, result: undefined }),
          ],
        },
      }),
    );
    const importer = EDADecider.define({
      name: "test.Import",
      input: Schema.Struct({ key: Schema.String }),
      events: AssistantMessageImportedEvent,
      result: Schema.Null,
      rejection: Schema.Never,
      idempotencyKey: (input) => input.key,
      decide: () => ({ _tag: "Accept", items: [imported], result: null }),
    });
    const fact = DurableEventEnvelope.make({
      namespace: "test.rpc",
      type: "Fact",
      schemaVersion: schemaV1,
      durability: "durable",
      eventId: EventId.make(id(6)),
      sessionId: SessionId.make(SESSION_ID),
      createdAtMs: UnixEpochMillis.make(1_715_000_000_000),
      payload: {},
    });
    const result = await withController([importer], async (controller, storage) => ({
      decided: await controller.decide(decideInput(importer.name)).catch((error: unknown) => error),
      submitted: await controller
        .submitBatch({ sessionId: SessionId.make(SESSION_ID), items: [fact] })
        .then(() => "committed")
        .catch((error: unknown) => error),
      logged: loggedTypes(storage),
    }));
    expect(result.decided).toMatchObject({ _tag: "EDADeciderError", reason: "invalid_output" });
    expect(result.submitted).toBe("committed");
    expect(result.logged).toEqual(["Fact"]);
  });
});

/**
 * Host lifecycle across eviction: an object loses its isolate at any await (a deploy, a resource
 * limit, an idle eviction) and comes back on its alarm or the next request. Each journey ends with
 * the work completed, a client seeing the result, and the object left with no alarm.
 */
describe("EDASessionController across eviction", () => {
  const sessionId = SessionId.make(SESSION_ID);
  const toolMessage = "please use the tool";
  const LookupParams = Schema.Struct({ text: Schema.String });

  const message = (commandId: string, text: string) =>
    new SubmitMessageCommand({
      commandId: CommandId.make(commandId),
      disposition: "queue",
      content: [Prompt.textPart({ text })],
    });
  const firstCommand = "018f6bd5-2f2a-7b1e-8f2a-1f2e3d4c5b6a";
  const secondCommand = "018f6bd5-2f2a-7b1e-8f2b-1f2e3d4c5b6a";

  /** Calls `lookup` once for the tool message, then answers; answers anything else directly. */
  const toolModel = makeLanguageModelLayer({
    parts: ({ prompt }) => {
      const text = JSON.stringify(prompt);
      return text.includes(toolMessage) && !text.includes("tool-result")
        ? Stream.make(
            Response.makePart("tool-call", {
              id: "lookup-1",
              name: "lookup",
              params: { text: "hello" },
              providerExecuted: false,
            }),
            Response.makePart("finish", {
              reason: "tool-calls",
              usage: usage(),
              response: undefined,
            }),
          )
        : finishedStream("done");
    },
  });

  /** A `lookup` tool whose every call waits for `result`; `recovery` is its ToolRecovery policy. */
  const lookupToolkit = (recovery: "fail" | "reinvoke", result: Promise<void>) => {
    const tool = Tool.make("lookup", { parameters: LookupParams, success: Schema.Unknown });
    const declared = recovery === "reinvoke" ? tool.annotate(ToolRecovery, "reinvoke") : tool;
    return Effect.runSync(
      makeEDAToolkit([declared], {
        lookup: () => Effect.promise(() => result).pipe(Effect.as({ found: true })),
      }),
    );
  };
  const never = new Promise<void>(() => undefined);

  /**
   * One session object over real SQLite. Each incarnation reaches storage through its own view;
   * evicting cuts the view off, so the dead incarnation's fibers stop at their next storage access
   * and write nothing more, as an evicted isolate does. The alarm handler is the host's.
   */
  class EvictableSessionObject {
    readonly storage = new SqliteDurableObjectStorage();
    #alive = { value: false };
    #alarms: DurableObjectAlarmScheduler | undefined;
    #host: EDASessionController | undefined;
    keepAlive: DurableObjectKeepAlive | undefined;
    /** The platform clock; delivering an alarm advances it to the alarm's time. */
    #skewMs = 0;
    readonly now = () => Date.now() + this.#skewMs;

    /** Construct a fresh incarnation, as the platform does for a cold request or alarm. */
    async start(input: {
      readonly toolkit?: EDASessionControllerOptions["toolkit"];
      readonly leaseMiddleware?: EDASessionControllerOptions["leaseMiddleware"];
      /** Runs before each statement this incarnation executes; throw to fail it. */
      readonly fault?: (query: string, bindings: ReadonlyArray<unknown>) => void;
    }): Promise<EDASessionController> {
      const alive = { value: true };
      this.#alive = alive;
      const guard = () => {
        if (!alive.value) throw new Error("evicted");
      };
      const storage = this.storage;
      const view: EDASessionDurableObjectStorage = {
        sql: {
          exec: (query, ...bindings) => {
            guard();
            input.fault?.(query, bindings);
            return storage.sql.exec(query, ...bindings);
          },
        },
        transactionSync: (closure) => {
          guard();
          return storage.transactionSync(closure);
        },
        getAlarm: () => {
          guard();
          return storage.getAlarm();
        },
        setAlarm: (at) => {
          guard();
          storage.setAlarm(at);
        },
        deleteAlarm: () => {
          guard();
          storage.deleteAlarm();
        },
      };
      await Effect.runPromise(EDASessionController.migrate(view));
      const alarms = new DurableObjectAlarmScheduler(view, this.now);
      await alarms.adoptUnrecordedAlarm();
      const keepAlive = new DurableObjectKeepAlive(alarms.owner("runtime"), undefined, {
        now: this.now,
      });
      const host = new EDASessionController({
        config: { modelSelection: { provider: "test", modelId: "test-model" } },
        keepAlive,
        modelResolverLayer: ModelResolver.Fixed.pipe(Layer.provide(toolModel)),
        storage: view,
        ...(input.toolkit === undefined ? {} : { toolkit: input.toolkit }),
        ...(input.leaseMiddleware === undefined ? {} : { leaseMiddleware: input.leaseMiddleware }),
      });
      this.#alarms = alarms;
      this.#host = host;
      this.keepAlive = keepAlive;
      return host;
    }

    evict(): void {
      this.#alive.value = false;
    }

    get evicted(): boolean {
      return !this.#alive.value;
    }

    /** The platform delivering the object's alarm to the current incarnation, at its time. */
    fireAlarm(): Promise<void> {
      const alarms = this.#alarms;
      const host = this.#host;
      const at = this.storage.alarm;
      if (alarms === undefined || host === undefined) throw new Error("not started");
      if (at === null) throw new Error("no alarm is armed");
      this.#skewMs = Math.max(this.#skewMs, at - Date.now());
      return runEDASessionAlarm({
        alarms,
        now: this.now,
        runRuntime: () => host.alarm({ sessionId }),
        runBuilderSlices: undefined,
        maxBuilderFailures: 3,
        builderRetryDelayMs: 1_000,
        onBuilderFailure: () => undefined,
      });
    }

    /** Deliver alarms until none is armed, as the platform does for an object left alone. */
    async sleep(): Promise<number> {
      let fired = 0;
      while (this.storage.alarm !== null) {
        if (fired === 3) throw new Error("the object is still waking after 3 alarms");
        await this.fireAlarm();
        await quiesce();
        fired += 1;
      }
      return fired;
    }

    types(): Array<string> {
      return this.storage
        .rows<{ readonly type: string }>("SELECT type FROM _eda_event_log ORDER BY seq")
        .map((row) => row.type);
    }

    async waitFor(type: string): Promise<void> {
      const deadline = Date.now() + 2_000;
      while (!this.types().includes(type)) {
        if (Date.now() > deadline) throw new Error(`Timed out waiting for ${type}`);
        await new Promise((resolve) => setTimeout(resolve, 1));
      }
    }

    async waitUntilEvicted(): Promise<void> {
      const deadline = Date.now() + 2_000;
      while (!this.evicted) {
        if (Date.now() > deadline) throw new Error("Timed out waiting for the eviction");
        await new Promise((resolve) => setTimeout(resolve, 1));
      }
    }
  }

  const openSocket = async (host: EDASessionController, afterSeq: number) => {
    const webSocket = new TestWebSocket();
    await host.acceptEventWebSocket({
      afterSeq: SequenceNumber.make(afterSeq),
      sessionId,
      trace: TRACE,
      webSocket: webSocket.asWebSocket(),
    });
    return webSocket;
  };

  const completions = (count: number) => {
    let seen = 0;
    return (event: CollectedTestEvent) =>
      event.event.type === "CommandCompleted" && (seen += 1) === count;
  };

  it("an object evicted during its cold first drain finishes the queued message from the alarm it left armed", async () => {
    const object = new EvictableSessionObject();
    // The first incarnation admits the message and is evicted as its drain starts the command.
    const evictAtStart = (query: string, bindings: ReadonlyArray<unknown>) => {
      if (query.includes("INSERT INTO _eda_event_log") && bindings.includes("CommandStarted")) {
        object.evict();
        throw new Error("evicted");
      }
    };
    const admitting = await object.start({ fault: evictAtStart });
    const firstSocket = await openSocket(admitting, 0);
    const seen = collectAckedEventsUntil(
      admitting,
      firstSocket,
      (event) => event.event.type === "CommandAdmitted",
    );
    await admitting.submit({ sessionId, command: message(firstCommand, "hello") });
    const lastSeen = Math.max(...(await seen).map((event) => event.position.seq));
    await object.waitUntilEvicted();
    expect(object.types()).not.toContain("CommandStarted");
    expect(object.storage.alarm).not.toBeNull();

    // The alarm cold-starts a second incarnation, which is evicted inside its inline first drain.
    await object.start({ fault: evictAtStart });
    await expect(object.fireAlarm()).rejects.toThrow();
    expect(object.types()).not.toContain("CommandStarted");
    expect(object.storage.alarm).not.toBeNull();
    expect(object.storage.rows("SELECT owner FROM _eda_alarm_wakeups")).toEqual([
      { owner: "runtime" },
    ]);

    // The platform retries the alarm on a third incarnation, and the reconnecting client resumes.
    const host = await object.start({});
    const resumed = await openSocket(host, lastSeen);
    const events = collectAckedEventsUntil(host, resumed, completions(1));
    await object.fireAlarm();
    const terminal = await host.blockOnCommand({
      sessionId,
      commandId: CommandId.make(firstCommand),
    });
    expect(terminal.event.type).toBe("CommandCompleted");
    const delivered = await events;
    expect(delivered.every((event) => event.position.seq > lastSeen)).toBe(true);
    expect(delivered.map((event) => event.event.type)).toContain("CommandCompleted");

    expect(await object.sleep()).toBeLessThanOrEqual(1);
    expect(object.keepAlive?.activeLeaseCount).toBe(0);
    await host.dispose();
    object.storage.db.close();
  });

  it.each(["fail", "reinvoke"] as const)(
    "a new message wakes an object evicted mid-tool (%s recovery), and both messages complete",
    async (recovery) => {
      const object = new EvictableSessionObject();
      const first = await object.start({ toolkit: lookupToolkit(recovery, never) });
      await first.submit({ sessionId, command: message(firstCommand, toolMessage) });
      await object.waitFor("ToolCallStarted");
      object.evict();

      const host = await object.start({ toolkit: lookupToolkit(recovery, Promise.resolve()) });
      const socket = await openSocket(host, 0);
      const events = collectAckedEventsUntil(host, socket, completions(2));
      await host.submit({ sessionId, command: message(secondCommand, "hello") });
      for (const commandId of [firstCommand, secondCommand]) {
        const terminal = await host.blockOnCommand({
          sessionId,
          commandId: CommandId.make(commandId),
        });
        expect(terminal.event.type).toBe("CommandCompleted");
      }
      expect(
        (await events).filter((event) => event.event.type === "CommandCompleted"),
      ).toHaveLength(2);
      expect(object.types()).toContain(
        recovery === "reinvoke" ? "ToolCallCompleted" : "ToolCallFailed",
      );

      expect(await object.sleep()).toBeLessThanOrEqual(1);
      expect(object.keepAlive?.activeLeaseCount).toBe(0);
      await host.dispose();
      object.storage.db.close();
    },
  );

  it.each(["fail", "reinvoke"] as const)(
    "an object evicted mid-tool (%s recovery) finishes the run from its alarm alone, and a reconnecting client sees it",
    async (recovery) => {
      const object = new EvictableSessionObject();
      const first = await object.start({ toolkit: lookupToolkit(recovery, never) });
      await first.submit({ sessionId, command: message(firstCommand, toolMessage) });
      await object.waitFor("ToolCallStarted");
      expect(object.storage.alarm).not.toBeNull();
      object.evict();

      const host = await object.start({ toolkit: lookupToolkit(recovery, Promise.resolve()) });
      await object.fireAlarm();
      await object.waitFor("CommandCompleted");

      const socket = await openSocket(host, 0);
      const delivered = await collectAckedEventsUntil(host, socket, completions(1));
      expect(delivered.map((event) => event.event.type)).toContain("CommandCompleted");
      expect(await object.sleep()).toBeLessThanOrEqual(1);
      expect(object.keepAlive?.activeLeaseCount).toBe(0);
      await host.dispose();
      object.storage.db.close();
    },
  );

  it("a tool call that outlives several keep-alive intervals keeps its heartbeat, then the object sleeps", async () => {
    const object = new EvictableSessionObject();
    let finishTool: () => void = () => undefined;
    const toolResult = new Promise<void>((resolve) => (finishTool = resolve));
    const host = await object.start({ toolkit: lookupToolkit("fail", toolResult) });
    const socket = await openSocket(host, 0);
    const events = collectAckedEventsUntil(host, socket, completions(1));
    await host.submit({ sessionId, command: message(firstCommand, toolMessage) });
    await object.waitFor("ToolCallStarted");

    for (let heartbeat = 0; heartbeat < 3; heartbeat += 1) {
      await object.fireAlarm();
      await quiesce();
      expect(object.storage.alarm).not.toBeNull();
      expect(object.keepAlive?.activeLeaseCount).toBeGreaterThan(0);
    }

    finishTool();
    const terminal = await host.blockOnCommand({
      sessionId,
      commandId: CommandId.make(firstCommand),
    });
    expect(terminal.event.type).toBe("CommandCompleted");
    expect((await events).map((event) => event.event.type)).toContain("CommandCompleted");
    expect(object.types()).toContain("ToolCallCompleted");
    expect(await object.sleep()).toBe(1);
    expect(object.keepAlive?.activeLeaseCount).toBe(0);
    await host.dispose();
    object.storage.db.close();
  });

  it("EDASessionController woken directly by grantLease after eviction in AwaitingLease(req1) accepts on FIRST try with 0 extra acquire calls and no FIFO rotation", async () => {
    const object = new EvictableSessionObject();
    const acquired: Array<number> = [];
    const released: Array<number> = [];
    const leaseMiddleware = EDALeaseMiddleware.make({
      acquire: (ctx) => {
        acquired.push(ctx.requestId);
        return Effect.succeed({ _tag: "Wait", requestId: ctx.requestId, position: 1 });
      },
      release: (input) => {
        released.push(input.leaseToken);
        return Effect.void;
      },
      cancelWaiter: () => Effect.void,
    });

    const first = await object.start({ leaseMiddleware });
    await first.submit({ sessionId, command: message(firstCommand, "hello lease") });
    await object.waitFor("RunLeaseAwaited");
    const awaitingSnap = await first.snapshot({ sessionId });
    expect(awaitingSnap.state.awaitingLease?.requestId).toBe(1);
    expect(awaitingSnap.state.commandQueues.awaitingLease?.commandId).toBe(
      CommandId.make(firstCommand),
    );
    expect(awaitingSnap.state.commandQueues.queuedCommands).toEqual([]);
    expect(awaitingSnap.state.commandQueues.pendingQueue).toEqual([]);
    expect(object.types()).not.toContain("RunSchedulingRequested");

    // Durable Object hibernates cleanly while AwaitingLease
    await quiesce();
    expect(await object.sleep()).toBeLessThanOrEqual(1);
    expect(object.storage.alarm).toBeNull();
    expect(object.keepAlive?.activeLeaseCount).toBe(0);
    expect(acquired).toEqual([1]);

    // Evict DO while AwaitingLease(1), then wake DIRECTLY via grantLease(1, 501)!
    object.evict();
    const second = await object.start({ leaseMiddleware });
    const accepted = await second.grantLease({
      sessionId,
      commandId: CommandId.make(firstCommand),
      requestId: LeaseRequestId.make(1),
      leaseToken: LeaseToken.make(501),
    });
    expect(accepted).toEqual({ _tag: "Accepted" });

    const terminal = await second.blockOnCommand({
      sessionId,
      commandId: CommandId.make(firstCommand),
    });
    expect(terminal.event.type).toBe("CommandCompleted");
    // ZERO extra acquire() calls and ZERO RunLeaseCancelled events!
    expect(acquired).toEqual([1]);
    expect(object.types()).not.toContain("RunLeaseCancelled");
    expect(released).toEqual([501]);
    expect(object.types()).not.toContain("RunSchedulingRequested");
    expect(await object.sleep()).toBeLessThanOrEqual(1);
    await second.dispose();
    object.storage.db.close();
  });

  it("EDASessionController preserves AwaitingLease(req1) on non-grant wake, and bumps to req2 on Stale (crash + TTL expiry) rejecting stale req1 grant", async () => {
    const object = new EvictableSessionObject();
    const acquired: Array<number> = [];
    const released: Array<number> = [];
    let expireReq1 = false;
    const leaseMiddleware = EDALeaseMiddleware.make({
      staleBackoffMs: [5, 10],
      acquire: (ctx) => {
        acquired.push(ctx.requestId);
        if (expireReq1 && ctx.requestId === 1) {
          return Effect.succeed({ _tag: "Stale", requestId: ctx.requestId });
        }
        return Effect.succeed({ _tag: "Wait", requestId: ctx.requestId, position: 1 });
      },
      release: (input) => {
        released.push(input.leaseToken);
        return Effect.void;
      },
      cancelWaiter: () => Effect.void,
    });

    const first = await object.start({ leaseMiddleware });
    await first.submit({ sessionId, command: message(firstCommand, "hello ttl") });
    await object.waitFor("RunLeaseAwaited");
    await quiesce();
    expect(await object.sleep()).toBeLessThanOrEqual(1);

    // 1. Evict & wake via snapshot while coordinator still holds req1 -> idempotent acquire(1), stays at req1!
    object.evict();
    const second = await object.start({ leaseMiddleware });
    const afterWake = await second.snapshot({ sessionId });
    expect(afterWake.state.awaitingLease?.requestId).toBe(1);
    const deadline1 = Date.now() + 2_000;
    while (acquired.length < 2) {
      if (Date.now() > deadline1) throw new Error("Timed out waiting for idempotent acquire(1)");
      await new Promise((resolve) => setTimeout(resolve, 2));
    }
    expect(acquired).toEqual([1, 1]);
    expect(object.types()).not.toContain("RunLeaseCancelled");
    await quiesce();
    expect(await object.sleep()).toBeLessThanOrEqual(1);

    // 2. Evict & wake after coordinator TTL expired req1 -> acquire(1) returns Stale -> bumps to req2!
    expireReq1 = true;
    object.evict();
    const third = await object.start({ leaseMiddleware });
    await third.snapshot({ sessionId });
    const deadline2 = Date.now() + 2_000;
    while (
      (await third.snapshot({ sessionId })).state.awaitingLease?.requestId !== 2 ||
      acquired.length < 4
    ) {
      if (Date.now() > deadline2) throw new Error("Timed out waiting for req2 after Stale");
      await new Promise((resolve) => setTimeout(resolve, 2));
    }
    expect(acquired).toEqual([1, 1, 1, 2]);
    expect(object.types()).toContain("RunLeaseCancelled");

    // Stale grantLease(1, 601) is rejected and releases 601
    const stale = await third.grantLease({
      sessionId,
      commandId: CommandId.make(firstCommand),
      requestId: LeaseRequestId.make(1),
      leaseToken: LeaseToken.make(601),
    });
    expect(stale).toEqual({ _tag: "Rejected", reason: "stale" });
    expect(released).toEqual([601]);

    // Fresh grantLease(2, 602) succeeds and releases 602 on completion
    const accepted = await third.grantLease({
      sessionId,
      commandId: CommandId.make(firstCommand),
      requestId: LeaseRequestId.make(2),
      leaseToken: LeaseToken.make(602),
    });
    expect(accepted).toEqual({ _tag: "Accepted" });
    const terminal = await third.blockOnCommand({
      sessionId,
      commandId: CommandId.make(firstCommand),
    });
    expect(terminal.event.type).toBe("CommandCompleted");
    expect(released).toEqual([601, 602]);
    expect(await object.sleep()).toBeLessThanOrEqual(1);
    await third.dispose();
    object.storage.db.close();
  });

  it("EDASessionController persists monotonic lease requestId in SQLite across eviction during suspended Acquiring (Sol #2)", async () => {
    const object = new EvictableSessionObject();
    const acquired: Array<number> = [];
    const released: Array<number> = [];
    let notifyFirstAcquire: () => void = () => undefined;
    const firstAcquireStarted = new Promise<void>((resolve) => {
      notifyFirstAcquire = resolve;
    });

    const firstLease = EDALeaseMiddleware.make({
      acquire: (ctx) => {
        acquired.push(ctx.requestId);
        notifyFirstAcquire();
        return Effect.never;
      },
      release: (input) => {
        released.push(input.leaseToken);
        return Effect.void;
      },
      cancelWaiter: () => Effect.void,
    });

    const first = await object.start({ leaseMiddleware: firstLease });
    await first.submit({ sessionId, command: message(firstCommand, "crash during acquiring") });
    await firstAcquireStarted;
    expect(acquired).toEqual([1]);
    expect(object.types()).not.toContain("RunLeaseAwaited");
    expect(object.types()).not.toContain("RunStarted");

    // Evict BEFORE any lease event commits!
    object.evict();

    const secondLease = EDALeaseMiddleware.make({
      acquire: (ctx) => {
        acquired.push(ctx.requestId);
        return Effect.succeed({ _tag: "Wait", requestId: ctx.requestId, position: 1 });
      },
      release: (input) => {
        released.push(input.leaseToken);
        return Effect.void;
      },
      cancelWaiter: () => Effect.void,
    });

    const second = await object.start({ leaseMiddleware: secondLease });
    await second.snapshot({ sessionId });
    await object.waitFor("RunLeaseAwaited");
    // Must allocate req2 = 2 > 1 from _eda_lease_request_seq!
    expect(acquired).toEqual([1, 2]);
    expect((await second.snapshot({ sessionId })).state.awaitingLease?.requestId).toBe(2);

    // Delayed pre-crash grantLease(1, 701) MUST be rejected and release 701
    const stale = await second.grantLease({
      sessionId,
      commandId: CommandId.make(firstCommand),
      requestId: LeaseRequestId.make(1),
      leaseToken: LeaseToken.make(701),
    });
    expect(stale).toEqual({ _tag: "Rejected", reason: "stale" });
    expect(released).toEqual([701]);

    // Fresh grantLease(2, 702) completes cleanly
    const accepted = await second.grantLease({
      sessionId,
      commandId: CommandId.make(firstCommand),
      requestId: LeaseRequestId.make(2),
      leaseToken: LeaseToken.make(702),
    });
    expect(accepted).toEqual({ _tag: "Accepted" });
    const terminal = await second.blockOnCommand({
      sessionId,
      commandId: CommandId.make(firstCommand),
    });
    expect(terminal.event.type).toBe("CommandCompleted");
    expect(released).toEqual([701, 702]);
    expect(await object.sleep()).toBeLessThanOrEqual(1);
    await second.dispose();
    object.storage.db.close();
  });
});
