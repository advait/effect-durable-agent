import { Middleware, type EDAMiddlewareOptions } from "./middleware";
import { ModelResolver } from "./model-resolver";
import * as Layer from "effect/Layer";
import * as Tracer from "effect/Tracer";

import type { SessionId } from "../types/core";
import { CompactionExecutor, CompactionPolicy, CompactionRunner } from "./compaction";
import { EventFactory } from "./event-factory";
import { IdGenerator } from "./id-generator";
import { InferenceRunner } from "./inference-runner";
import { EDAKeepAlive } from "./keep-alive";
import { LiveEventBus } from "./live-event-bus";
import { EDAPromptProjector } from "./prompt-projector";
import { EDAReducerRegistry } from "./reducer-registry";
import { EDARuntime, type EDARuntimeConfig } from "./runtime";
import { RunScheduler } from "./run-scheduler";
import { RunSchedulingWakeup } from "./run-scheduling-wakeup";
import { SessionContext } from "./session-context";
import { SessionEventObserver } from "./session-event-observer";
import { EDASessionQuery } from "./session-query";
import * as Effect from "effect/Effect";
import {
  registerAppEvents,
  type EDAAppEvents,
  EDASessionStore,
  EDASessionStoreError,
} from "./session-store";
import { SessionState, type SessionCommandAdmissionError } from "./session-state";
import { RegisteredAppEvents } from "./session-admission";
import { EDADeciderRegistry, makeEDADeciderRegistry, type EDADecider } from "./decider";
import { SinkCheckpointStore } from "./sink-checkpoint-store";
import { EDASinkRegistry, type EDASink } from "./sink-registry";
import { ToolExecutor } from "./tool-executor";
import { EDAToolRegistry, type EDAModelToolkit, type EDAToolRegistryShape } from "./tool-registry";
import { TurnRunner } from "./turn-runner";

/**
 * Host-owned adapters and application policy needed to construct one EDA runtime.
 *
 * Core owns the service graph, while hosts supply only semantic persistence,
 * checkpoint, and lifecycle layers. Platform SDK types never cross this boundary.
 */
export interface EDARuntimeLayerOptions extends EDAMiddlewareOptions {
  /** Complete application event union with literal namespaces, decoded once at the store boundary. */
  readonly appEvents?: EDAAppEvents;
  readonly config: EDARuntimeConfig;
  /**
   * Deciders this runtime runs, by name. Construction fails on a duplicate or reserved name, or
   * when a decider emits an app namespace `appEvents` does not register.
   */
  readonly deciders?: ReadonlyArray<EDADecider>;
  /** Host-owned identity source, shared by every lifecycle service. Defaults to `IdGenerator.Live`. */
  readonly idGeneratorLayer?: Layer.Layer<IdGenerator>;
  readonly compactionExecutorLayer?: Layer.Layer<CompactionExecutor>;
  readonly compactionPolicyLayer?: Layer.Layer<CompactionPolicy>;
  readonly keepAliveLayer?: Layer.Layer<EDAKeepAlive>;
  /** Maximum consecutive startup recoveries without forward progress before failing a command terminally. Defaults to `5`. */
  readonly maxConsecutiveRecoveries?: number;
  /**
   * Defer startup reconciliation of pre-existing hydrated `AwaitingLease` records so hosts woken
   * directly by `grantLease` avoid speculative `acquire()` RPCs. Defaults to `false`.
   */
  readonly deferStartupLeaseReconcile?: boolean;
  readonly modelResolverLayer: Layer.Layer<ModelResolver>;
  readonly promptProjectorLayer?: Layer.Layer<EDAPromptProjector>;
  readonly reducerRegistryLayer?: Layer.Layer<EDAReducerRegistry>;
  readonly runSchedulerLayer?: Layer.Layer<RunScheduler>;
  readonly runSchedulingWakeupLayer?: Layer.Layer<RunSchedulingWakeup>;
  readonly sessionId: SessionId;
  readonly sessionEventObserverLayer?: Layer.Layer<SessionEventObserver>;
  readonly sessionStoreLayer: Layer.Layer<EDASessionStore, EDASessionStoreError>;
  readonly sinkCheckpointStoreLayer: Layer.Layer<SinkCheckpointStore, EDASessionStoreError>;
  readonly sinks?: ReadonlyArray<EDASink>;
  readonly toolkit?: EDAModelToolkit;
  readonly toolRegistry?: EDAToolRegistryShape;
  readonly tracer?: Tracer.Tracer;
}

/** Compose the complete platform-neutral EDA service graph for one session. */
export const makeEDARuntimeLayer = ({
  appEvents,
  config,
  policyMiddleware,
  inferenceMiddleware,
  leaseMiddleware,
  deciders,
  idGeneratorLayer,
  compactionExecutorLayer,
  compactionPolicyLayer,
  keepAliveLayer,
  maxConsecutiveRecoveries,
  deferStartupLeaseReconcile,
  modelResolverLayer,
  promptProjectorLayer,
  reducerRegistryLayer,
  runSchedulerLayer,
  runSchedulingWakeupLayer,
  sessionId,
  sessionEventObserverLayer,
  sessionStoreLayer,
  sinkCheckpointStoreLayer,
  sinks,
  toolkit,
  toolRegistry,
  tracer,
}: EDARuntimeLayerOptions): Layer.Layer<EDARuntime, SessionCommandAdmissionError> => {
  const Store =
    appEvents === undefined
      ? sessionStoreLayer
      : Layer.effect(
          EDASessionStore,
          Effect.gen(function* () {
            return registerAppEvents(yield* EDASessionStore, appEvents);
          }),
        ).pipe(Layer.provide(sessionStoreLayer));
  const Admission = Layer.mergeAll(
    Layer.succeed(Middleware, { policyMiddleware, inferenceMiddleware, leaseMiddleware }),
    Layer.succeed(RegisteredAppEvents, appEvents),
    Layer.sync(EDADeciderRegistry, () => makeEDADeciderRegistry(deciders ?? [], appEvents)),
  );
  const Models = modelResolverLayer;
  const EventObserver = sessionEventObserverLayer ?? SessionEventObserver.Noop;
  const Bus = LiveEventBus.Live.pipe(Layer.provide(EventObserver));
  const KeepAlive = keepAliveLayer ?? EDAKeepAlive.Noop;
  const Ids = idGeneratorLayer ?? IdGenerator.Live;
  const Session = SessionContext.Live(sessionId);
  const Factory = EventFactory.Live.pipe(Layer.provideMerge(Layer.mergeAll(Session, Ids)));
  const PromptProjector = promptProjectorLayer ?? EDAPromptProjector.Default;
  const ReducerRegistry = reducerRegistryLayer ?? EDAReducerRegistry.Empty;
  const CompactionPolicyLayer = compactionPolicyLayer ?? CompactionPolicy.Disabled;
  const CompactionExecutorLayer = compactionExecutorLayer ?? CompactionExecutor.Disabled;
  const Registry =
    toolRegistry !== undefined
      ? EDAToolRegistry.FromShape(toolRegistry)
      : toolkit === undefined
        ? EDAToolRegistry.Empty
        : EDAToolRegistry.FromToolkit(toolkit);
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
  const SinkRegistry = EDASinkRegistry.Live(sinks ?? []).pipe(
    Layer.provideMerge(
      Layer.mergeAll(
        Session,
        Store,
        Bus,
        sinkCheckpointStoreLayer,
        Factory,
        Ids,
        ReducerRegistry,
        KeepAlive,
      ),
    ),
  );
  const sessionStateOptions =
    maxConsecutiveRecoveries === undefined && deferStartupLeaseReconcile === undefined
      ? undefined
      : {
          ...(maxConsecutiveRecoveries === undefined ? {} : { maxConsecutiveRecoveries }),
          ...(deferStartupLeaseReconcile === undefined ? {} : { deferStartupLeaseReconcile }),
        };
  const State = SessionState.live(sessionStateOptions).pipe(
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
        runSchedulerLayer ?? RunScheduler.Immediate,
        runSchedulingWakeupLayer ?? RunSchedulingWakeup.Unsupported,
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
  const Runtime = EDARuntime.Live(config).pipe(
    Layer.provideMerge(Layer.mergeAll(StateWithRun, Query)),
  );

  const Admitted = Runtime.pipe(Layer.provide(Admission));
  return tracer === undefined
    ? Admitted
    : Admitted.pipe(Layer.provideMerge(Layer.succeed(Tracer.Tracer, tracer)));
};
