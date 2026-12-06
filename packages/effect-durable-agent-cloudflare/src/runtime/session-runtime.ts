import * as Cause from "effect/Cause";
import * as Exit from "effect/Exit";
import { classifyRecoverableWork } from "effect-durable-agent/domain/reduced-state";
import type {
  EDALeaseGrantInput,
  EDALeaseGrantResult,
  EDAMiddlewareOptions,
} from "effect-durable-agent";
import type { IdGenerator } from "effect-durable-agent/services/id-generator";
import {
  hasEDASessionStoreError,
  type EDAAppEvents,
} from "effect-durable-agent/services/session-store";
import type { RunScheduler } from "effect-durable-agent/services/run-scheduler";
import type { ModelResolver } from "effect-durable-agent/services/model-resolver";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";
import type * as Tracer from "effect/Tracer";

import type {
  CompactionExecutor,
  CompactionPolicy,
} from "effect-durable-agent/services/compaction";
import {
  EDARuntime,
  type EDARuntimeConfig,
  type EDARuntimeShape,
} from "effect-durable-agent/services/runtime";
import type { EDAPromptProjector } from "effect-durable-agent/services/prompt-projector";
import type { EDAReducer } from "effect-durable-agent/services/reducer-registry";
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
  type DurableObjectBackgroundWaiter,
} from "../durable-object-keepalive";
import type { DurableObjectTranscriptOptions } from "../durable-object-transcript-maintenance";
import { DurableObjectSinkCheckpointStore } from "../durable-object-sink-checkpoints";
import { DurableObjectSessionStore } from "../durable-object-store";
import {
  makeEDADurableObjectRuntimeLayer,
  type EDASessionDurableObjectStorage,
} from "./runtime-layer";

export type EDAToolkitFactory = (input: { readonly sessionId: SessionId }) => EDAModelToolkit;
export type EDAToolRegistryFactory = (input: {
  readonly sessionId: SessionId;
}) => EDAToolRegistryShape;
export type EDATracerFactory = (input: { readonly sessionId: SessionId }) => Tracer.Tracer;

/** Structured event emitted whenever the warm-runtime Watchdog recycles a runtime. */
export interface EDAWatchdogRecycleEvent {
  readonly sessionId: SessionId;
  readonly reason: "no-progress" | "fatal-error" | "host-invalidated";
  readonly version: number;
  readonly lastSeq: number;
  readonly consecutiveNoProgress: number;
  readonly detail: string;
}

/** Configuration for the warm-runtime Watchdog on `EDASessionRuntime`. */
export interface EDASessionWatchdogOptions {
  /**
   * Opt-in consecutive alarms with open work and zero durable progress before recycle.
   * Disabled when omitted so long provider waits (including 125 s gateway timeouts) and
   * long-running tools are never interrupted unless a host explicitly chooses a threshold.
   */
  readonly maxConsecutiveNoProgress?: number;
  /** Minimum milliseconds between recycles to prevent thrashing. Default `60_000`. */
  readonly minRecycleIntervalMs?: number;
  /** Clock for cooldown calculations; defaults to `Date.now`. */
  readonly now?: () => number;
  /** Observer invoked whenever the Watchdog recycles a warm runtime. */
  readonly onRecycle?: (event: EDAWatchdogRecycleEvent) => void;
}

/** Observable Watchdog bookkeeping snapshot for diagnostics and tests. */
export interface EDAWatchdogStatus {
  readonly version: number;
  readonly lastSeq: number;
  readonly consecutiveNoProgress: number;
  readonly lastRecycleAtMs: number | undefined;
}

/** Configuration owned by the lazy per-isolate Effect runtime. */
export interface EDASessionRuntimeOptions extends EDAMiddlewareOptions {
  readonly eventKeyExtractors?:
    | ReadonlyArray<import("effect-durable-agent/services/session-store").EDAEventKeyExtractor>
    | undefined;
  /** Rebuild a warm session after repeated alarms without durable progress. */
  readonly watchdog?: EDASessionWatchdogOptions;
  /**
   * The runtime's own view of the object's alarm. Hosts that share the alarm with other owners
   * (the session Durable Object shares it with the transcript builder) pass that owner's view, so
   * the keep-alive heartbeat never deletes another owner's wakeup. Defaults to `storage`.
   */
  readonly alarmStorage?: DurableObjectAlarmStorage;
  readonly background?: DurableObjectBackgroundWaiter;
  readonly appEvents?: EDAAppEvents;
  readonly config: EDARuntimeConfig;
  /**
   * Deciders this session runs, called in process with `EDARuntime.decide` or over the `decide`
   * RPC by name. Construction fails on a duplicate or reserved name, or when a decider emits an
   * app namespace `appEvents` does not register.
   */
  readonly deciders?: ReadonlyArray<EDADecider>;
  /** Host-owned identity source, shared by every lifecycle service. Defaults to `IdGenerator.Live`. */
  readonly idGeneratorLayer?: Layer.Layer<IdGenerator>;
  readonly compactionExecutorLayer?: Layer.Layer<CompactionExecutor>;
  readonly compactionPolicyLayer?: Layer.Layer<CompactionPolicy>;
  readonly keepAlive?: DurableObjectKeepAlive;
  /** Maximum consecutive startup recoveries without forward progress before failing a command terminally. Defaults to `5`. */
  readonly maxConsecutiveRecoveries?: number;
  readonly modelResolverLayer: Layer.Layer<ModelResolver>;
  readonly promptProjectorLayer?: Layer.Layer<EDAPromptProjector>;
  readonly runSchedulerLayer?: Layer.Layer<RunScheduler>;
  readonly reducers?: ReadonlyArray<EDAReducer>;
  readonly sessionEventObserverLayer: Layer.Layer<SessionEventObserver>;
  readonly sinks?: ReadonlyArray<EDASink>;
  readonly storage: EDASessionDurableObjectStorage;
  readonly toolkit?: EDAModelToolkit | EDAToolkitFactory;
  readonly toolRegistry?: EDAToolRegistryShape | EDAToolRegistryFactory;
  readonly tracer?: Tracer.Tracer | EDATracerFactory;
  /**
   * Transcript definitions the session store maintains in every append, or a factory that
   * returns none for a session whose transcript is not enabled.
   */
  readonly transcript?:
    | DurableObjectTranscriptOptions
    | ((input: { readonly sessionId: SessionId }) => DurableObjectTranscriptOptions | undefined);
}

interface RuntimeState {
  readonly runtime: ManagedRuntime.ManagedRuntime<EDARuntime, SessionCommandAdmissionError>;
  readonly sessionId: SessionId;
  pendingColdLeaseReconcile: boolean;
}

/** Owns the disposable ManagedRuntime and nothing about WebSocket transport. */
export class EDASessionRuntime {
  readonly keepAlive: DurableObjectKeepAlive;
  private generation = 0;
  private lastSeq = 0;
  private consecutiveNoProgress = 0;
  private lastRecycleAt = Number.NEGATIVE_INFINITY;
  private disposing: Promise<void> | undefined;
  get version(): number {
    return this.generation;
  }

  /** Observable Watchdog health and recycle status. */
  get watchdog(): EDAWatchdogStatus {
    return {
      version: this.generation,
      lastSeq: this.lastSeq,
      consecutiveNoProgress: this.consecutiveNoProgress,
      lastRecycleAtMs: Number.isFinite(this.lastRecycleAt) ? this.lastRecycleAt : undefined,
    };
  }

  /** Explicitly invalidate the current warm runtime; the next call rebuilds from SQLite. */
  async invalidateRuntime(reason = "invalidated by host"): Promise<void> {
    const current = this.state;
    if (current !== undefined) {
      await this.invalidate(current, reason, "host-invalidated");
    }
  }

  private state: RuntimeState | undefined;
  private building: Promise<RuntimeState> | undefined;

  constructor(private readonly options: EDASessionRuntimeOptions) {
    this.keepAlive =
      options.keepAlive ??
      new DurableObjectKeepAlive(options.alarmStorage ?? options.storage, options.background);
  }

  static readonly migrate = (
    storage: EDASessionDurableObjectStorage,
  ): Effect.Effect<
    void,
    import("effect-durable-agent/services/session-store").EDASessionStoreError
  > =>
    Effect.gen(function* () {
      yield* DurableObjectSessionStore.migrate(storage);
      yield* DurableObjectSinkCheckpointStore.migrate(storage);
    });

  isReady(sessionId: SessionId): boolean {
    return this.state?.sessionId === sessionId;
  }

  async prepare(
    sessionId: SessionId,
    options?: { readonly deferLeaseReconcile?: boolean },
  ): Promise<void> {
    const state = await this.get(sessionId);
    if (!options?.deferLeaseReconcile) {
      await this.reconcileColdLeaseIfNeeded(state);
    }
  }

  /** Deliver a coordinator lease grant (`unblock`) into this session's runtime. */
  grantLease(grant: EDALeaseGrantInput): Promise<EDALeaseGrantResult> {
    return this.runGrantLease(grant.sessionId, (eda) => eda.grantLease(grant));
  }

  /**
   * Deliver a coordinator `grantLease` RPC without racing a speculative startup `acquire()`
   * on an evicted DO woken directly by the grant. If the grant is rejected while a different
   * hydrated `AwaitingLease` remains pending, reconciles it afterward.
   */
  async runGrantLease(
    sessionId: SessionId,
    operation: (runtime: EDARuntimeShape) => Effect.Effect<EDALeaseGrantResult, unknown>,
  ): Promise<EDALeaseGrantResult> {
    const result = await this.run(sessionId, operation, { deferLeaseReconcile: true });
    const current = this.state;
    if (current !== undefined && current.sessionId === sessionId) {
      if (result._tag === "Accepted") {
        current.pendingColdLeaseReconcile = false;
      } else if (current.pendingColdLeaseReconcile) {
        await this.reconcileColdLeaseIfNeeded(current);
      }
    }
    return result;
  }

  async run<A>(
    sessionId: SessionId,
    operation: (runtime: EDARuntimeShape) => Effect.Effect<A, unknown>,
    options?: { readonly deferLeaseReconcile?: boolean },
  ): Promise<A> {
    const state = await this.get(sessionId);
    if (!options?.deferLeaseReconcile) {
      await this.reconcileColdLeaseIfNeeded(state);
    }
    const result = await state.runtime.runPromiseExit(
      Effect.gen(function* () {
        return yield* operation(yield* EDARuntime);
      }),
    );
    if (Exit.isSuccess(result)) return result.value;
    if (Cause.hasDies(result.cause) || hasEDASessionStoreError(result.cause))
      await this.invalidate(state, Cause.pretty(result.cause));
    return Effect.runPromise(Effect.failCause(result.cause));
  }

  private async reconcileColdLeaseIfNeeded(state: RuntimeState): Promise<void> {
    if (!state.pendingColdLeaseReconcile || this.state !== state) return;
    state.pendingColdLeaseReconcile = false;
    const result = await state.runtime.runPromiseExit(
      Effect.flatMap(EDARuntime, (eda) => eda.reconcileAwaitingLease()),
    );
    if (Exit.isFailure(result)) {
      if (Cause.hasDies(result.cause) || hasEDASessionStoreError(result.cause)) {
        await this.invalidate(state, Cause.pretty(result.cause));
      }
      await Effect.runPromise(Effect.failCause(result.cause));
    }
  }

  async alarm(sessionId?: SessionId): Promise<void> {
    const warm = this.state;
    const resolved = sessionId ?? warm?.sessionId;
    if (resolved !== undefined) {
      const state = await this.get(resolved);
      try {
        const { state: snapshot } = await this.run(resolved, (runtime) => runtime.snapshot());
        if (this.state === state) {
          const active =
            this.keepAlive.hasPendingWork ||
            (snapshot.awaitingLease === undefined &&
              snapshot.commandQueues.pendingCommands.length > 0) ||
            (snapshot.runSchedulingRequest !== undefined &&
              snapshot.runSchedulingRequest.deliveredSeq === undefined) ||
            Object.values(classifyRecoverableWork(snapshot)).some((records) => records.length > 0);
          this.consecutiveNoProgress =
            active && state === warm && snapshot.lastSeq === this.lastSeq
              ? this.consecutiveNoProgress + 1
              : 0;
          this.lastSeq = snapshot.lastSeq;
          const noProgressLimit = this.options.watchdog?.maxConsecutiveNoProgress;
          const now = (this.options.watchdog?.now ?? Date.now)();
          if (
            noProgressLimit !== undefined &&
            active &&
            this.consecutiveNoProgress >= Math.max(1, noProgressLimit) &&
            now - this.lastRecycleAt >= (this.options.watchdog?.minRecycleIntervalMs ?? 60_000)
          ) {
            // Rearm before releasing this generation's last lease so SQLite recovery gets a wake.
            await this.keepAlive.runWhileActive(() =>
              this.invalidate(state, "No durable progress across alarms", "no-progress"),
            );
            return;
          }
          await this.run(resolved, (runtime) => runtime.retryRunSchedulingDelivery());
        }
      } catch (error) {
        await this.invalidate(state, String(error), "fatal-error");
        throw error;
      }
    }
    await this.keepAlive.alarm();
  }

  async destroy(): Promise<void> {
    await this.keepAlive.shutdown();
    await this.dispose();
  }

  async dispose(): Promise<void> {
    if (this.disposing !== undefined) return this.disposing;
    const building = this.building;
    const current = this.state;
    this.state = undefined;
    this.building = undefined;
    const disposal = (async () => {
      const state = current ?? (await building?.catch(() => undefined));
      if (state !== undefined) await state.runtime.dispose();
    })();
    this.disposing = disposal;
    try {
      await disposal;
    } finally {
      if (this.disposing === disposal) this.disposing = undefined;
    }
  }

  private async invalidate(
    state: RuntimeState,
    detail: string,
    reason: EDAWatchdogRecycleEvent["reason"] = "fatal-error",
  ): Promise<void> {
    if (state !== this.state) return;
    const event: EDAWatchdogRecycleEvent = {
      sessionId: state.sessionId,
      reason,
      version: this.generation,
      lastSeq: this.lastSeq,
      consecutiveNoProgress: this.consecutiveNoProgress,
      detail,
    };
    this.lastRecycleAt = (this.options.watchdog?.now ?? Date.now)();
    this.consecutiveNoProgress = 0;
    this.generation++;
    // Start disposal before calling user observers so an observer failure never leaves
    // the broken runtime installed or masks the original fatal cause.
    const disposal = this.dispose();
    try {
      this.options.watchdog?.onRecycle?.(event);
    } catch (observerError) {
      await Effect.runPromise(
        Effect.logWarning("EDA watchdog onRecycle observer threw", {
          sessionId: state.sessionId,
          reason,
          error: String(observerError),
        }),
      );
    }
    await Effect.runPromise(Effect.logWarning("EDA watchdog recycled session runtime", event));
    await disposal;
  }

  private async get(sessionId: SessionId): Promise<RuntimeState> {
    if (this.disposing) await this.disposing;
    if (this.state !== undefined) {
      if (this.state.sessionId !== sessionId) {
        throw new Error(
          `EDA session runtime is scoped to session ${this.state.sessionId}; received ${sessionId}`,
        );
      }
      return this.state;
    }

    this.keepAlive.restart();
    const building = this.building ?? this.build(sessionId);
    this.building = building;
    try {
      const state = await building;
      if (this.building !== building) throw new Error("Session runtime disposed during startup");
      if (state.sessionId !== sessionId)
        throw new Error(`Session runtime belongs to ${state.sessionId}; received ${sessionId}`);
      this.state = state;
      return state;
    } catch (error) {
      if (this.building === building && this.state === undefined) this.building = undefined;
      throw error;
    }
  }

  private async build(sessionId: SessionId): Promise<RuntimeState> {
    const runtime = ManagedRuntime.make(
      makeEDADurableObjectRuntimeLayer({
        appEvents: this.options.appEvents,
        config: this.options.config,
        policyMiddleware: this.options.policyMiddleware,
        inferenceMiddleware: this.options.inferenceMiddleware,
        leaseMiddleware: this.options.leaseMiddleware,
        deciders: this.options.deciders,
        idGeneratorLayer: this.options.idGeneratorLayer,
        compactionExecutorLayer: this.options.compactionExecutorLayer,
        compactionPolicyLayer: this.options.compactionPolicyLayer,
        keepAlive: this.keepAlive,
        maxConsecutiveRecoveries: this.options.maxConsecutiveRecoveries,
        deferStartupLeaseReconcile: true,
        modelResolverLayer: this.options.modelResolverLayer,
        promptProjectorLayer: this.options.promptProjectorLayer,
        reducers: this.options.reducers,
        eventKeyExtractors: this.options.eventKeyExtractors,
        runSchedulerLayer: this.options.runSchedulerLayer,
        sessionEventObserverLayer: this.options.sessionEventObserverLayer,
        sessionId,
        sinks: this.options.sinks,
        storage: this.options.storage,
        toolkit: resolveFactory(this.options.toolkit, sessionId),
        toolRegistry: resolveFactory(this.options.toolRegistry, sessionId),
        tracer: resolveFactory(this.options.tracer, sessionId),
        transcript: resolveFactory(this.options.transcript, sessionId),
      }),
    );
    try {
      const snapshot = await runtime.runPromise(Effect.flatMap(EDARuntime, (r) => r.snapshot()));
      this.lastSeq = snapshot.state.lastSeq;
      this.consecutiveNoProgress = 0;
      this.generation++;
      return {
        runtime,
        sessionId,
        pendingColdLeaseReconcile:
          this.options.leaseMiddleware !== undefined && snapshot.state.awaitingLease !== undefined,
      } satisfies RuntimeState;
    } catch (error) {
      await runtime.dispose().catch(() => undefined);
      throw error;
    }
  }
}

const resolveFactory = <A>(
  value: A | ((input: { readonly sessionId: SessionId }) => A) | undefined,
  sessionId: SessionId,
): A | undefined =>
  typeof value === "function"
    ? (value as (input: { readonly sessionId: SessionId }) => A)({ sessionId })
    : value;
