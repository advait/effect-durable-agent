import { Middleware, type EDAMiddlewareOptions } from "../services/middleware";
import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";
import * as LanguageModel from "effect/ai/LanguageModel";
import type * as Prompt from "effect/ai/Prompt";
import * as Response from "effect/ai/Response";

import { SessionId } from "../types/core";
import { type DurableEventEnvelope, UnixEpochMillis } from "../types/events";

import { EDASessionStore, registerAppEvents, type EDAAppEvents } from "../services/session-store";
import { RegisteredAppEvents } from "../services/session-admission";
import { EDADeciderRegistry, makeEDADeciderRegistry, type EDADecider } from "../services/decider";
import { CompactionExecutor, CompactionPolicy, CompactionRunner } from "../services/compaction";
import type { EDASessionStoreShape } from "../services/session-store";
import { EventFactory } from "../services/event-factory";
import { IdGenerator } from "../services/id-generator";
import { EDAKeepAlive } from "../services/keep-alive";
import { LiveEventBus } from "../services/live-event-bus";
import type { SessionEventObserver } from "../services/session-event-observer";
import { EDAPromptProjector } from "../services/prompt-projector";
import { EDAReducerRegistry, type EDAReducer } from "../services/reducer-registry";
import { EDASinkRegistry, type EDASink } from "../services/sink-registry";
import { SinkCheckpointStore } from "../services/sink-checkpoint-store";
import { RunScheduler } from "../services/run-scheduler";
import { RunSchedulingWakeup } from "../services/run-scheduling-wakeup";
import { SessionContext } from "../services/session-context";
import { EDASessionQuery } from "../services/session-query";
import { SessionState } from "../services/session-state";
import { ToolExecutor } from "../services/tool-executor";
import { EDAToolRegistry } from "../services/tool-registry";
import type {
  EDAModelToolkit,
  EDAToolRegistryShape,
  ToolParamsSchema,
} from "../services/tool-registry";
import {
  InferenceResilienceConfig,
  defaultInferenceResiliencePolicy,
} from "../services/inference-resilience";
import { InferenceRunner } from "../services/inference-runner";
import { ModelResolver } from "../services/model-resolver";
import type { InferenceRunnerStreamPart } from "../services/inference-runner";
import { TurnRunner } from "../services/turn-runner";

/** Default fixed test wall-clock; matches the historical CREATED_AT_MS test constant. */
export const testNowMs = UnixEpochMillis.make(1_715_000_000_000);

/** A Clock whose current time never advances; sleep resolves immediately. */
export const makeFixedClock = (nowMs: number): Clock.Clock => ({
  currentTimeMillisUnsafe: () => nowMs,
  currentTimeMillis: Effect.sync(() => nowMs),
  currentTimeNanosUnsafe: () => BigInt(nowMs) * 1_000_000n,
  currentTimeNanos: Effect.sync(() => BigInt(nowMs) * 1_000_000n),
  monotonicTimeNanosUnsafe: () => BigInt(nowMs) * 1_000_000n,
  monotonicTimeNanos: Effect.sync(() => BigInt(nowMs) * 1_000_000n),
  sleep: () => Effect.void,
});

/** Layer pinning the ambient Clock reference to a fixed instant. */
export const FixedClock = (nowMs: number) => Layer.succeed(Clock.Clock, makeFixedClock(nowMs));

/**
 * Fake provider stream input; arrays are consumed one streamText call at a time, and a function
 * chooses each call's stream from its prompt (for hosts serving many sessions at once).
 */
export type TestModelParts =
  | Stream.Stream<InferenceRunnerStreamPart, unknown>
  | ReadonlyArray<Stream.Stream<InferenceRunnerStreamPart, unknown>>
  | ((input: {
      readonly index: number;
      readonly prompt: Prompt.RawInput;
    }) => Stream.Stream<InferenceRunnerStreamPart, unknown>);

/** Options for the fake Effect AI LanguageModel used by EDA runtime tests. */
export interface TestLanguageModelOptions {
  readonly parts: TestModelParts;
  /** Optional fake generateText output for compaction/summarization tests. */
  readonly generateText?: string | ((input: { readonly prompt: Prompt.RawInput }) => string);
  readonly onGenerateText?: (input: { readonly prompt: Prompt.RawInput }) => void;
  readonly onStreamText?: (input: {
    readonly index: number;
    readonly prompt: Prompt.RawInput;
    readonly toolNames: ReadonlyArray<string>;
    readonly toolChoice?: LanguageModel.ToolChoice<string>;
  }) => void;
}

/** Fake provider whose streamText returns configured test streams; other methods die. */
export const makeLanguageModelLayer = (options: TestModelParts | TestLanguageModelOptions) => {
  const config = isTestLanguageModelOptions(options) ? options : { parts: options };
  const unused = () => Effect.die(new Error("unused fake LanguageModel method"));
  return Layer.effect(
    LanguageModel.LanguageModel,
    Effect.gen(function* () {
      const nextIndex = yield* Ref.make(0);
      const streamText = ((input: {
        readonly prompt: Prompt.RawInput;
        readonly toolChoice?: LanguageModel.ToolChoice<string>;
      }) =>
        Stream.unwrap(
          Effect.gen(function* () {
            const index = yield* Ref.getAndUpdate(nextIndex, (current) => current + 1);
            config.onStreamText?.({
              index,
              ...(input.toolChoice === undefined ? {} : { toolChoice: input.toolChoice }),
              prompt: input.prompt,
              toolNames: Object.keys(inputToolkit(input)?.tools ?? {}),
            });
            if (typeof config.parts === "function") {
              return config.parts({ index, prompt: input.prompt });
            }
            if (!Array.isArray(config.parts)) {
              return config.parts;
            }
            const stream = config.parts[index];
            return stream === undefined
              ? yield* Effect.die(
                  new Error(`No fake LanguageModel stream configured for call ${index}`),
                )
              : stream;
          }),
        )) as LanguageModel.LanguageModel["streamText"];
      const generateText = ((input: { readonly prompt: Prompt.RawInput }) =>
        Effect.sync(() => {
          config.onGenerateText?.({ prompt: input.prompt });
          if (config.generateText === undefined) {
            return Effect.runSync(unused()) as never;
          }
          const text =
            typeof config.generateText === "function"
              ? config.generateText({ prompt: input.prompt })
              : config.generateText;
          return new LanguageModel.GenerateTextResponse([Response.makePart("text", { text })]);
        })) as unknown as LanguageModel.LanguageModel["generateText"];
      return {
        [LanguageModel.TypeId]: LanguageModel.TypeId,
        generateText,
        generateObject: unused as LanguageModel.LanguageModel["generateObject"],
        streamText,
      };
    }),
  );
};

const inputToolkit = (input: {
  readonly prompt: Prompt.RawInput;
  readonly toolkit?: unknown;
}): { readonly tools: Record<string, unknown> } | undefined => {
  const toolkit = input.toolkit;
  return typeof toolkit === "object" && toolkit !== null && "tools" in toolkit
    ? (toolkit as { readonly tools: Record<string, unknown> })
    : undefined;
};

const isTestLanguageModelOptions = (
  options: TestModelParts | TestLanguageModelOptions,
): options is TestLanguageModelOptions =>
  typeof options === "object" &&
  options !== null &&
  "parts" in options &&
  !Stream.isStream(options);

/** Single-session in-memory layer graph options for EDA service tests. */
export interface EdaTestLayerOptions extends EDAMiddlewareOptions {
  readonly runSchedulerLayer?: Layer.Layer<RunScheduler>;
  readonly runSchedulingWakeupLayer?: Layer.Layer<RunSchedulingWakeup>;
  readonly sessionId: SessionId;
  /** Explicit ID sequence (Deterministic); omit for counter-based Sequential IDs. */
  readonly ids?: ReadonlyArray<string>;
  /** Real/alternate provider layer; when absent, the fake stream provider is used. */
  readonly modelLayer?: Layer.Layer<LanguageModel.LanguageModel>;
  /** Replaces the external model-selection boundary when testing execution policy. */
  readonly modelResolverLayer?: Layer.Layer<ModelResolver>;
  /** Fake provider stream parts; defaults to an empty stream. Ignored when `modelLayer` is provided. */
  readonly parts?: TestModelParts;
  /** Optional fake generateText output for compaction/summarization tests. */
  readonly generateText?: string | ((input: { readonly prompt: Prompt.RawInput }) => string);
  /** Test hook for inspecting each fake generateText call. */
  readonly onGenerateText?: (input: { readonly prompt: Prompt.RawInput }) => void;
  /** Test hook for inspecting each fake streamText call. */
  readonly onStreamText?: (input: {
    readonly index: number;
    readonly prompt: Prompt.RawInput;
    readonly toolNames: ReadonlyArray<string>;
    readonly toolChoice?: LanguageModel.ToolChoice<string>;
  }) => void;
  /** Handler-backed Effect Toolkit; overrides `toolSchemas` when present. */
  readonly toolkit?: EDAModelToolkit;
  /** Full registry shape (handlers receive the EDA execution context); overrides `toolkit`. */
  readonly toolRegistry?: EDAToolRegistryShape;
  /** Test/convenience schema-only tools; execution fails unless `toolkit` is provided. */
  readonly toolSchemas?: ReadonlyMap<string, ToolParamsSchema>;
  /** Durable prefix used when constructing a fresh in-memory runtime for recovery tests. */
  readonly eventKeyExtractors?: ReadonlyArray<
    import("../services/session-store").EDAEventKeyExtractor
  >;
  readonly seedEvents?: ReadonlyArray<DurableEventEnvelope>;
  /** Fixed wall-clock for event timestamps; defaults to `testNowMs`. */
  readonly nowMs?: number;
  /** Use the ambient live Clock instead of pinning test time. Intended for offline trace latency runs. */
  readonly clock?: "fixed" | "live";
  /** Wrap the in-memory store shape, e.g. to inject one-shot failures. Test-only. */
  readonly wrapStore?: (inner: EDASessionStoreShape) => EDASessionStoreShape;
  /** Override host keepAlive tracking. Test-only. */
  readonly keepAliveLayer?: Layer.Layer<EDAKeepAlive>;
  /** Override compaction policy; defaults to disabled. */
  readonly compactionPolicyLayer?: Layer.Layer<CompactionPolicy>;
  /** Override compaction executor; defaults to disabled. */
  readonly compactionExecutorLayer?: Layer.Layer<CompactionExecutor>;
  /** App-specific durable metadata reducers. */
  readonly reducers?: ReadonlyArray<EDAReducer>;
  /** Application event union, registered on the store and checked at admission, as in hosts. */
  readonly appEvents?: EDAAppEvents;
  /** Deciders the runtime runs, as `makeEDARuntimeLayer` registers them. */
  readonly deciders?: ReadonlyArray<EDADecider>;
  /** Override state-to-LLM context projection. */
  readonly promptProjectorLayer?: Layer.Layer<EDAPromptProjector>;
  /** App-provided EDA sinks. */
  readonly sinks?: ReadonlyArray<EDASink>;
  /** Host publication observer, such as a WebSocket connection manager. */
  readonly sessionEventObserverLayer?: Layer.Layer<SessionEventObserver>;
  /** Maximum consecutive startup recoveries without forward progress before failing a command terminally. Defaults to `5`. */
  readonly maxConsecutiveRecoveries?: number;
  /** Optional shared session store layer for simulating restarts against one persistent store. */
  readonly sessionStoreLayer?: Layer.Layer<EDASessionStore>;
}

/**
 * One in-memory layer graph for the whole session runtime, exposing every
 * EDA service plus the fixed Clock. Layer constants are shared by reference,
 * so all services see the same store, bus, and ID counter.
 */
export const makeEdaTestLayer = (options: EdaTestLayerOptions) => {
  const BaseStore =
    options.sessionStoreLayer !== undefined
      ? options.sessionStoreLayer
      : options.seedEvents === undefined
        ? EDASessionStore.InMemory(options.sessionId, options)
        : EDASessionStore.InMemorySeeded(options.sessionId, options.seedEvents, options);
  const wrapStore =
    options.appEvents === undefined
      ? options.wrapStore
      : (inner: EDASessionStoreShape) => {
          const registered = registerAppEvents(inner, options.appEvents!);
          return options.wrapStore === undefined ? registered : options.wrapStore(registered);
        };
  const Store =
    wrapStore === undefined
      ? BaseStore
      : Layer.effect(
          EDASessionStore,
          Effect.gen(function* () {
            const inner = yield* EDASessionStore;
            return wrapStore(inner);
          }),
        ).pipe(Layer.provide(BaseStore));
  const effectiveLeaseMiddleware =
    options.leaseMiddleware === undefined
      ? undefined
      : options.clock !== "live" && options.leaseMiddleware.acquireTimeoutMs === undefined
        ? { ...options.leaseMiddleware, acquireTimeoutMs: Number.POSITIVE_INFINITY }
        : options.leaseMiddleware;
  const Admission = Layer.mergeAll(
    Layer.succeed(Middleware, {
      ...options,
      ...(effectiveLeaseMiddleware === undefined
        ? {}
        : { leaseMiddleware: effectiveLeaseMiddleware }),
    }),
    Layer.succeed(RegisteredAppEvents, options.appEvents),
    Layer.sync(EDADeciderRegistry, () =>
      makeEDADeciderRegistry(options.deciders ?? [], options.appEvents),
    ),
  );
  const Bus =
    options.sessionEventObserverLayer === undefined
      ? LiveEventBus.Noop
      : LiveEventBus.Live.pipe(Layer.provide(options.sessionEventObserverLayer));
  const KeepAlive = options.keepAliveLayer ?? EDAKeepAlive.Noop;
  const SinkCheckpoints = SinkCheckpointStore.InMemory;
  const Ids =
    options.ids === undefined ? IdGenerator.Sequential : IdGenerator.Deterministic(options.ids);
  const Session = SessionContext.Live(options.sessionId);
  const TestClock =
    options.clock === "live"
      ? Layer.empty
      : Layer.merge(
          FixedClock(options.nowMs ?? testNowMs),
          // FixedClock.sleep resolves immediately, so disable idle timeouts under FixedClock.
          Layer.succeed(InferenceResilienceConfig, {
            ...defaultInferenceResiliencePolicy,
            idleTimeout: Duration.infinity,
            jitter: false,
          }),
        );
  const Factory = EventFactory.Live.pipe(Layer.provideMerge(Layer.mergeAll(Session, Ids)));
  const ReducerRegistry = EDAReducerRegistry.Live(options.reducers ?? []);
  const PromptProjector = options.promptProjectorLayer ?? EDAPromptProjector.Default;
  const Model =
    options.modelLayer ??
    makeLanguageModelLayer({
      generateText: options.generateText,
      onGenerateText: options.onGenerateText,
      onStreamText: options.onStreamText,
      parts: options.parts ?? Stream.empty,
    });
  const CompactionPolicyLayer = options.compactionPolicyLayer ?? CompactionPolicy.Disabled;
  const Models = options.modelResolverLayer ?? ModelResolver.Fixed.pipe(Layer.provideMerge(Model));
  const CompactionExecutorLayer = options.compactionExecutorLayer ?? CompactionExecutor.Disabled;
  const Registry =
    options.toolRegistry !== undefined
      ? EDAToolRegistry.FromShape(options.toolRegistry)
      : options.toolkit !== undefined
        ? EDAToolRegistry.FromToolkit(options.toolkit)
        : options.toolSchemas === undefined
          ? EDAToolRegistry.Empty
          : EDAToolRegistry.FromSchemas(options.toolSchemas);
  const Compaction = CompactionRunner.Live.pipe(
    Layer.provideMerge(
      Layer.mergeAll(
        Store,
        Factory,
        Ids,
        KeepAlive,
        Models,
        Session,
        PromptProjector,
        Registry,
        CompactionPolicyLayer,
        CompactionExecutorLayer,
      ),
    ),
  );
  const SinkRegistry = EDASinkRegistry.Live(options.sinks ?? []).pipe(
    Layer.provideMerge(
      Layer.mergeAll(
        Session,
        Store,
        Bus,
        SinkCheckpoints,
        Factory,
        Ids,
        ReducerRegistry,
        KeepAlive,
      ),
    ),
  );
  const State = SessionState.live(
    options.maxConsecutiveRecoveries === undefined
      ? undefined
      : { maxConsecutiveRecoveries: options.maxConsecutiveRecoveries },
  ).pipe(
    Layer.provideMerge(
      Layer.mergeAll(
        Store,
        Bus,
        Session,
        ReducerRegistry,
        SinkRegistry,
        KeepAlive,
        Compaction,
        Models,
        PromptProjector,
        options.runSchedulerLayer ?? RunScheduler.Immediate,
        options.runSchedulingWakeupLayer ?? RunSchedulingWakeup.Unsupported,
      ),
    ),
  );
  const InferenceRunnerLayer = InferenceRunner.Live.pipe(
    Layer.provideMerge(Layer.mergeAll(Factory, Models, Registry, Ids)),
  );
  const ToolExec = ToolExecutor.Live.pipe(
    Layer.provideMerge(Layer.mergeAll(Factory, Registry, Ids, Session, Store)),
  );
  const Turn = TurnRunner.Live.pipe(
    Layer.provideMerge(Layer.mergeAll(InferenceRunnerLayer, ToolExec, Factory, Ids)),
  );
  const StateWithRun = State.pipe(Layer.provideMerge(Layer.mergeAll(Turn, Factory, Ids)));
  const Query = EDASessionQuery.Live.pipe(
    Layer.provideMerge(Layer.mergeAll(StateWithRun, Store, Bus)),
  );

  return Layer.mergeAll(StateWithRun, Query, InferenceRunnerLayer, ToolExec, TestClock).pipe(
    Layer.provide(Admission),
  );
};
