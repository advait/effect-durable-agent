import type { EDAMiddlewareOptions } from "effect-durable-agent";
import type { EDAAppEvents } from "effect-durable-agent/services/session-store";
import type { RunScheduler } from "effect-durable-agent/services/run-scheduler";
import { RunSchedulingWakeup } from "effect-durable-agent/services/run-scheduling-wakeup";
import { EDASessionStoreError } from "effect-durable-agent/services/session-store";
import * as Effect from "effect/Effect";
import type { ModelResolver } from "effect-durable-agent/services/model-resolver";
import * as Layer from "effect/Layer";
import type * as Tracer from "effect/Tracer";

import { CompactionExecutor, CompactionPolicy } from "effect-durable-agent/services/compaction";
import type { IdGenerator } from "effect-durable-agent/services/id-generator";
import { EDAKeepAlive } from "effect-durable-agent/services/keep-alive";
import { EDAPromptProjector } from "effect-durable-agent/services/prompt-projector";
import {
  EDAReducerRegistry,
  type EDAReducer,
} from "effect-durable-agent/services/reducer-registry";
import { EDARuntime, type EDARuntimeConfig } from "effect-durable-agent/services/runtime";
import { makeEDARuntimeLayer } from "effect-durable-agent/services/runtime-layer";
import type { SessionEventObserver } from "effect-durable-agent/services/session-event-observer";
import type { SessionCommandAdmissionError } from "effect-durable-agent/services/session-state";
import type { EDASink } from "effect-durable-agent/services/sink-registry";
import type { EDADecider } from "effect-durable-agent/services/decider";
import type {
  EDAModelToolkit,
  EDAToolRegistryShape,
} from "effect-durable-agent/services/tool-registry";
import type { SessionId } from "effect-durable-agent/types/core";
import {
  DurableObjectKeepAlive,
  type DurableObjectAlarmStorage,
} from "../durable-object-keepalive";
import { DurableObjectSinkCheckpointStore } from "../durable-object-sink-checkpoints";
import type { DurableObjectSessionStorage } from "../durable-object-storage";
import { DurableObjectSessionStore } from "../durable-object-store";
import type { DurableObjectTranscriptOptions } from "../durable-object-transcript-maintenance";

/** Storage capabilities used by one EDA session Durable Object. */
export type EDASessionDurableObjectStorage = DurableObjectSessionStorage &
  DurableObjectAlarmStorage;

/** Host adapters and application policy needed to build one session runtime. */
export interface EDADurableObjectRuntimeLayerOptions extends EDAMiddlewareOptions {
  readonly eventKeyExtractors?:
    | ReadonlyArray<import("effect-durable-agent/services/session-store").EDAEventKeyExtractor>
    | undefined;
  readonly appEvents?: EDAAppEvents;
  readonly config: EDARuntimeConfig;
  /** Deciders this session runs; the `decide` RPC and `EDARuntime.decide` share the registry. */
  readonly deciders?: ReadonlyArray<EDADecider>;
  /** Host-owned identity source, shared by every lifecycle service. Defaults to `IdGenerator.Live`. */
  readonly idGeneratorLayer?: Layer.Layer<IdGenerator>;
  readonly compactionExecutorLayer?: Layer.Layer<CompactionExecutor>;
  readonly compactionPolicyLayer?: Layer.Layer<CompactionPolicy>;
  readonly keepAlive?: DurableObjectKeepAlive;
  /** Maximum consecutive startup recoveries without forward progress before failing a command terminally. Defaults to `5`. */
  readonly maxConsecutiveRecoveries?: number;
  /** Defer startup reconciliation of hydrated `AwaitingLease` records so `grantLease` wakes need zero `acquire` RPCs. */
  readonly deferStartupLeaseReconcile?: boolean;
  readonly modelResolverLayer: Layer.Layer<ModelResolver>;
  readonly promptProjectorLayer?: Layer.Layer<EDAPromptProjector>;
  readonly runSchedulerLayer?: Layer.Layer<RunScheduler>;
  readonly reducers?: ReadonlyArray<EDAReducer>;
  readonly sessionEventObserverLayer?: Layer.Layer<SessionEventObserver>;
  readonly sessionId: SessionId;
  readonly sinks?: ReadonlyArray<EDASink>;
  readonly storage: EDASessionDurableObjectStorage;
  readonly toolkit?: EDAModelToolkit;
  readonly toolRegistry?: EDAToolRegistryShape;
  readonly tracer?: Tracer.Tracer;
  /** Transcript definitions the session store maintains in every append. */
  readonly transcript?: DurableObjectTranscriptOptions;
}

/** Compose the platform-neutral runtime with Cloudflare persistence and lifecycle adapters. */
export const makeEDADurableObjectRuntimeLayer = ({
  appEvents,
  config,
  policyMiddleware,
  inferenceMiddleware,
  leaseMiddleware,
  deciders,
  idGeneratorLayer,
  compactionExecutorLayer,
  compactionPolicyLayer,
  keepAlive,
  maxConsecutiveRecoveries,
  deferStartupLeaseReconcile,
  modelResolverLayer,
  promptProjectorLayer,
  reducers,
  eventKeyExtractors,
  runSchedulerLayer,
  sessionEventObserverLayer,
  sessionId,
  sinks,
  storage,
  toolkit,
  toolRegistry,
  tracer,
  transcript,
}: EDADurableObjectRuntimeLayerOptions): Layer.Layer<EDARuntime, SessionCommandAdmissionError> => {
  const lifecycle = keepAlive ?? new DurableObjectKeepAlive(storage);
  const keepAliveLayer = EDAKeepAlive.FromAcquire(() => lifecycle.acquire());
  return makeEDARuntimeLayer({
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
    runSchedulerLayer,
    runSchedulingWakeupLayer: Layer.succeed(RunSchedulingWakeup, {
      setPending: (pending) =>
        Effect.tryPromise({
          try: () => lifecycle.setRunSchedulingPending(pending),
          catch: (error) =>
            new EDASessionStoreError({
              message: `Persisting run scheduling wakeup: ${String(error)}`,
            }),
        }),
    }),
    reducerRegistryLayer: EDAReducerRegistry.Live(reducers ?? []),
    sessionEventObserverLayer,
    sessionId,
    sessionStoreLayer: DurableObjectSessionStore.layer({
      eventKeyExtractors,
      sessionId,
      storage,
      ...(transcript === undefined ? {} : { transcript }),
    }),
    sinkCheckpointStoreLayer: DurableObjectSinkCheckpointStore.layer(storage),
    sinks,
    toolkit,
    toolRegistry,
    tracer,
  });
};
