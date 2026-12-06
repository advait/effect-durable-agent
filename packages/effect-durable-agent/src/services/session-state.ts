import { hydrateSessionState, buildReducerCheckpointSnapshot } from "./session-hydration";
export { hydrateSessionState, buildReducerCheckpointSnapshot } from "./session-hydration";
import {
  EDALeaseError,
  Middleware,
  decorate,
  type EDALeaseAcquireContext,
  type EDALeaseCancelWaiterInput,
  type EDALeaseGrantInput,
  type EDALeaseGrantResult,
  type EDALeaseReleaseInput,
  type EDARunStartDecision,
  type EDATurnContinuation,
} from "./middleware";
import { AtomRegistry } from "effect/reactivity";
import {
  foldRunBudgets,
  publishSessionAtoms,
  sessionAtoms,
  type EDASessionRegistry,
} from "./session-atoms";
import { CommandAdmittedEvent } from "../types/events";
import { durableEventEnvelope } from "../types/events/durable";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import type * as Tracer from "effect/Tracer";
import * as Prompt from "effect/ai/Prompt";

import { assertNeverError } from "../domain/assert-never";
import {
  DispatchActiveCommand,
  decideDispatch,
  promotionNeedsResumeCommand,
  type DispatchCommandCandidate,
} from "../domain/dispatch-policy";
import {
  activeTurnIdentityForCommand,
  classifyRecoverableWork,
  foldFrameworkBatch,
  type CommandRecord,
  type ReducedState,
  type ToolCallRecord,
} from "../domain/reduced-state";
import { ContextProjection, emptyContextProjection } from "../domain/context-projection";
import {
  decideRunContinuation,
  defaultMaxConsecutiveToolRejectionCorrections,
  defaultMaxTotalToolRejectionCorrections,
} from "../domain/run-continuation-policy";
import { ModelResolver } from "./model-resolver";
import {
  isSessionRecoveryPlanEmpty,
  normalizeMaxConsecutiveRecoveries,
  planSessionRecovery,
  stepRunLastTurn,
  type RunLastTurn,
} from "../domain/recovery-policy";
import { planRunFailure, planUserInterruption } from "../domain/run-terminal-policy";
import {
  GrantRunCommand,
  CancelPendingMessageCommand,
  PromotePendingMessageCommand,
  ResumePendingMessagesCommand,
  StopTurnCommand,
  SubmitMessageCommand,
  type EDACommand,
} from "../types/commands";
import {
  CommandId,
  LeaseRequestId,
  LeaseToken,
  MessageId,
  Position,
  RunId,
  SequenceNumber,
  SubSequenceNumber,
  TurnId,
} from "../types/core";
import {
  DurableEventEnvelope,
  EphemeralEventEnvelope,
  FailurePayload,
  ModelSelectionPayload,
  NonNegativeInt,
  PositionedEvent,
  SystemPromptText,
  DeciderAcceptedEvent,
  EventDedupeKey,
  UnixEpochMillis,
  deciderAcceptedEventType,
  effectDurableAgentNamespace,
  schemaV1,
  turnFailedEventType,
  type ToolCallFailedPayload,
  type TurnFailedEvent,
} from "../types/events";
import {
  CommittedDurableEvent,
  DurableAppendEntry,
  EDASessionStore,
  EDASessionStoreError,
  hasEDASessionStoreError,
  type SinkCursorCommit,
} from "./session-store";
import { CompactionRunner } from "./compaction";
import { EventFactory } from "./event-factory";
import { IdGenerator } from "./id-generator";
import { EDAKeepAlive } from "./keep-alive";
import { LiveEventBus } from "./live-event-bus";
import { buildEDAPrompt, EDAPromptProjector } from "./prompt-projector";
import { EDAReducerRegistry, type EDAReducerStateSnapshot } from "./reducer-registry";
import { EDASinkRegistry } from "./sink-registry";
import { SessionContext } from "./session-context";
import { RunScheduler } from "./run-scheduler";
import { RunSchedulingWakeup } from "./run-scheduling-wakeup";
import {
  planRunSchedulingCancellation,
  planWaitingRunInterruption,
  runGrantability,
  runSchedulingInputMessageIds,
  waitingLeaseControl,
  waitingRunControl,
  type RunGrantResult,
  type RunSchedulingWork,
} from "../domain/run-scheduling";
import type { SessionEventSink } from "./session-event-sink";
import { failurePayloadFromCause, makeStartedBoundaryGuard } from "./started-boundary-guard";
import {
  annotateEdaSpan,
  committedBatchAttributes,
  currentOrRootEDAEventTrace,
  edaTraceContextFromSpan,
  eventBatchAttributes,
  makeEDARunTrace,
  toEdaExternalSpan,
} from "./tracing";
import type { EDARunTrace, EDATraceLink } from "../types/tracing";
import { TurnRunner, type TurnRunResult } from "./turn-runner";
import { maxToolCallAttempts } from "./tool-registry";
import {
  appEventConflict,
  jsonBytes,
  makeAppEventAdmission,
  RegisteredAppEvents,
  type AdmittedAppEvent,
  SessionCommandAdmissionConflict,
} from "./session-admission";
import {
  deciderIdempotencyKeyViolation,
  deciderMarkerDedupeKey,
  EDADeciderError,
  encodeDeciderJson,
  EDADeciderRegistry,
  maxDeciderResultBytes,
  type EDADecider,
  type EDADeciderOutcome,
  type EDADeciderView,
} from "./decider";
import type { TurnRunnerError } from "./turn-runner";

interface EphemeralAnchorState {
  readonly anchorSeq: SequenceNumber;
  readonly lastSubSeq: SubSequenceNumber;
}

interface SessionStateData {
  readonly reduced: ReducedState;
  readonly reducerStates: EDAReducerStateSnapshot;
  readonly ephemeral: EphemeralAnchorState;
}

interface ReducerCheckpointSnapshot {
  readonly reason: "turn-boundary" | "startup-recovery-complete";
  readonly reduced: ReducedState;
  readonly reducerStates: EDAReducerStateSnapshot;
  readonly updatedAtMs: number;
}

interface PublishedDurables {
  readonly head: SequenceNumber;
}

/** Authoritative framework and app reducer state snapshot. */
export interface SessionStateSnapshotData {
  readonly reduced: ReducedState;
  readonly reducerStates: EDAReducerStateSnapshot;
}

interface StartTurnInput {
  readonly extraEvents?: ReadonlyArray<DurableEventEnvelope>;
  readonly commandId: CommandId;
  readonly commandStarted: CommittedDurableEvent;
  readonly inputMessageIds: ReadonlyArray<MessageId>;
  readonly runId: RunId;
  readonly modelSelection: ModelSelectionPayload;
  readonly maxToolCallsPerRun?: NonNegativeInt;
  readonly runScope: Scope.Closeable;
  readonly runSpan: Tracer.Span;
}

interface ActiveRunTrace {
  readonly runScope: Scope.Closeable;
  readonly runSpan: Tracer.Span;
  readonly runTrace: EDARunTrace;
}

/** Input for one session control pass or long-lived control process. */
export const SessionRunInput = Schema.Struct({
  modelSelection: ModelSelectionPayload,
  maxToolCallsPerRun: Schema.optionalKey(NonNegativeInt),
  systemPrompt: Schema.optionalKey(SystemPromptText),
});
export type SessionRunInput = typeof SessionRunInput.Type;

/** Command outcome when the command's run completed and the command was completed. */
export const SessionCommandCompleted = Schema.TaggedStruct("SessionCommandCompleted", {
  committed: CommittedDurableEvent,
});
export type SessionCommandCompleted = typeof SessionCommandCompleted.Type;

/** Command outcome when the command's run failed and the command was failed. */
export const SessionCommandFailed = Schema.TaggedStruct("SessionCommandFailed", {
  committed: CommittedDurableEvent,
});
export type SessionCommandFailed = typeof SessionCommandFailed.Type;

/** Command outcome when command work was cancelled by stop, interrupt, or recovery. */
export const SessionCommandCancelled = Schema.TaggedStruct("SessionCommandCancelled", {
  committed: CommittedDurableEvent,
});
export type SessionCommandCancelled = typeof SessionCommandCancelled.Type;

/** Terminal command-processing variants returned from one control action. */
export const SessionCommandOutcome = Schema.Union([
  SessionCommandCompleted,
  SessionCommandFailed,
  SessionCommandCancelled,
]);
export type SessionCommandOutcome = typeof SessionCommandOutcome.Type;

/** Summary returned after processing one admitted command. */
export interface SessionCommandResult {
  readonly started: CommittedDurableEvent;
  readonly outcome: SessionCommandOutcome;
}

/** Why a control drain stopped without starting more command work. */
export const SessionNoRunnableReason = Schema.Literals([
  "active-command",
  "no-pending-command",
  "awaiting-run-authorization",
  "acquiring-lease",
  "awaiting-lease",
]);
export type SessionNoRunnableReason = typeof SessionNoRunnableReason.Type;

/** Session control result when no admitted command is runnable. */
export const SessionNoRunnableCommand = Schema.TaggedStruct("SessionNoRunnableCommand", {
  reason: SessionNoRunnableReason,
  active: Schema.optionalKey(DispatchActiveCommand),
});
export type SessionNoRunnableCommand = typeof SessionNoRunnableCommand.Type;

/** Control result when command execution was started in an active child scope. */
export const SessionForkedCommand = Schema.TaggedStruct("SessionForkedCommand", {
  commandId: CommandId,
});
export type SessionForkedCommand = typeof SessionForkedCommand.Type;

/** One processed control-loop action from a drain pass. */
export type SessionDrainProcessed = SessionCommandResult | SessionForkedCommand;

/** Summary of a control-loop drain pass and the reason it stopped. */
export interface SessionDrainResult {
  readonly _tag: "SessionDrainResult";
  readonly processed: ReadonlyArray<SessionDrainProcessed>;
  readonly stop: SessionNoRunnableCommand;
}

type ExecutionState =
  | { readonly _tag: "Idle" }
  | {
      readonly _tag: "Running";
      readonly commandId: CommandId;
      readonly commandStarted: CommittedDurableEvent;
      readonly runId: RunId;
      readonly turnId: TurnId;
      readonly modelSelection: ModelSelectionPayload;
      readonly maxToolCallsPerRun?: NonNegativeInt;
      readonly runScope: Scope.Closeable;
      readonly runSpan: Tracer.Span;
      readonly turnScope: Scope.Closeable;
      readonly fiber: Fiber.Fiber<TurnRunResult, SessionStateError>;
    }
  | {
      readonly _tag: "Completed";
      readonly commandId: CommandId;
      readonly commandStarted: CommittedDurableEvent;
      readonly runId: RunId;
      readonly turnId: TurnId;
      readonly modelSelection: ModelSelectionPayload;
      readonly maxToolCallsPerRun?: NonNegativeInt;
      readonly runScope: Scope.Closeable;
      readonly runSpan: Tracer.Span;
      readonly turn: TurnRunResult;
    };

type RunningExecution = Extract<ExecutionState, { readonly _tag: "Running" }>;
type CompletedExecution = Extract<ExecutionState, { readonly _tag: "Completed" }>;

type ExecutionInspection =
  | { readonly _tag: "RunningTurn"; readonly active: RunningExecution }
  | {
      readonly _tag: "CompletedTurn";
      readonly active: CompletedExecution;
      readonly turn: TurnRunResult;
    }
  | {
      readonly _tag: "FailedTurn";
      readonly result: SessionCommandResult;
    };

/** Error surface for session control-loop execution. */
export type SessionStateError = EDASessionStoreError | TurnRunnerError;

export { SessionCommandAdmissionConflict };

/** Error surface for durable command admission and batched submit. */
export type SessionCommandAdmissionError = EDASessionStoreError | SessionCommandAdmissionConflict;

/** Error surface for a decider call. */
export type SessionDecideError = SessionCommandAdmissionError | EDADeciderError;

/** Ordered item admitted through the public runtime submit batch. */
export type EDASubmittable = EDACommand | DurableEventEnvelope;

/** Internal live-process authority for commands, durable writes, and scheduling. */
export interface SessionStateShape extends SessionEventSink {
  readonly registry: EDASessionRegistry;
  readonly sessionAtoms: typeof sessionAtoms;
  /** Trusted permission entrypoint, serialized with control actions and revalidated before commit. */
  readonly grantRun: (
    command: GrantRunCommand,
    input: SessionRunInput,
  ) => Effect.Effect<RunGrantResult, SessionStateError>;
  /** Trusted coordinator lease-grant (`unblock`) entrypoint with atomic CAS revalidation. */
  readonly grantLease: (
    grant: EDALeaseGrantInput,
    input: SessionRunInput,
  ) => Effect.Effect<EDALeaseGrantResult, SessionStateError>;
  /**
   * Reconcile a durable `AwaitingLease` record by issuing an idempotent `acquire(reqId)` with the
   * same `requestId`. Hosts that wake directly on `grantLease` can defer this until non-grant wakeups.
   */
  readonly reconcileAwaitingLease: (
    input: SessionRunInput,
  ) => Effect.Effect<void, EDASessionStoreError>;
  /** Host alarm callback for strict, at-least-once delivery of the current persisted request. */
  readonly retryRunSchedulingDelivery: () => Effect.Effect<void, EDASessionStoreError>;
  /** Commit session-initial context, such as app-owned system prompt, before command work starts. */
  readonly initialize: (
    input: SessionRunInput,
  ) => Effect.Effect<void, SessionCommandAdmissionError>;
  /** Submit commands and/or app durable events as one ordered durable batch. */
  readonly submitBatch: (
    input: ReadonlyArray<EDASubmittable>,
  ) => Effect.Effect<ReadonlyArray<CommittedDurableEvent>, SessionCommandAdmissionError>;
  /** Admit an external command durably and wake the control loop. */
  readonly admitCommand: (
    command: EDACommand,
  ) => Effect.Effect<CommittedDurableEvent, SessionCommandAdmissionError>;
  /** Observe the authoritative live reduced state. Use for reads only, not detached mutation. */
  readonly snapshot: () => Effect.Effect<ReducedState>;
  /** Observe the authoritative framework state plus app reducer states. */
  readonly snapshotData: () => Effect.Effect<SessionStateSnapshotData>;
  /**
   * Process runnable work until blocked or empty after startup recovery has completed.
   *
   * This is a post-recovery dispatch helper. If durable replay says a command is
   * already active while no in-memory execution owner exists, that is a fatal
   * live-runtime invariant violation rather than an inline recovery case.
   */
  readonly drainReadyWork: (
    input: SessionRunInput,
  ) => Effect.Effect<SessionDrainResult, SessionStateError>;
  /** Initialize, recover exactly once, then enter the long-lived live control loop. */
  readonly start: (input: SessionRunInput) => Effect.Effect<void, SessionCommandAdmissionError>;
}

/** Configuration for one live `SessionState` service instance. */
export interface SessionStateOptions {
  /** Maximum consecutive startup recoveries without forward progress before failing a command terminally. Defaults to `5`. */
  readonly maxConsecutiveRecoveries?: number;
  /** Maximum consecutive rejection-only turns allowed per run. Defaults to `2`. */
  readonly maxToolRejectionCorrections?: number;
  /** Maximum run-wide rejection-only turns allowed per run. Defaults to `5`. */
  readonly maxTotalToolRejectionCorrections?: number;
  /**
   * When true, `start()` leaves pre-existing hydrated `AwaitingLease` records unreconciled so a
   * host waking directly for `grantLease` can deliver the grant with zero extra `acquire()` RPCs.
   * Newly created recovery-continuation `AwaitingLease` records are still acquired immediately.
   */
  readonly deferStartupLeaseReconcile?: boolean;
}

/** Internal authoritative live state and root control loop for one session. */
export class SessionState extends Context.Service<SessionState, SessionStateShape>()(
  "@effect-durable-agent/SessionState",
) {
  static readonly live = (options?: SessionStateOptions) => {
    const maxConsecutiveRecoveries = normalizeMaxConsecutiveRecoveries(
      options?.maxConsecutiveRecoveries,
    );
    return Layer.effect(
      SessionState,
      Effect.suspend(() =>
        makeLiveSessionState(
          options === undefined ? undefined : { ...options, maxConsecutiveRecoveries },
        ),
      ),
    );
  };

  static readonly Live = SessionState.live();
}

const defaultMaxToolCallsPerRun = NonNegativeInt.make(20);
const defaultLeaseAcquireTimeoutMs = 15_000;
const defaultLeaseRetryDelayMs = 2_000;
const defaultLeaseStaleBackoffMs: ReadonlyArray<number> = [50, 100, 200, 500];

const toolCancelledPromptPartFromRecord = (
  tool: ToolCallRecord,
  error: FailurePayload,
): ToolCallFailedPayload["promptPart"] => {
  const decision = tool.decision;
  if (decision?._tag !== "Created") {
    throw new Error(
      "Cannot build cancellation failure prompt part without a created tool decision",
    );
  }
  return {
    ...Prompt.toolResultPart({
      id: decision.providerPartId,
      name: decision.toolName,
      isFailure: true,
      providerExecuted: false,
      result: error,
    }),
    id: decision.providerPartId,
    name: decision.toolName,
    isFailure: true,
    result: error,
  };
};

const toolCancelledFailureFromRecord = (tool: ToolCallRecord, reason: string): FailurePayload =>
  FailurePayload.make({
    message: `tool call interrupted: ${reason}`,
    code: "tool.interrupted",
    details: { reason, toolCallId: tool.toolCallId },
  });

/** Build the canonical failed-terminal payload for an interrupted lifecycle. */
const interruptionFailure = (
  lifecycle: "turn" | "run",
  reason: string,
  details: Readonly<Record<string, unknown>>,
  recoverable = reason === startupRecoveryReason,
): FailurePayload =>
  FailurePayload.make({
    message: `${lifecycle} interrupted: ${reason}`,
    code: `${lifecycle}.interrupted`,
    details: { ...details, reason, recoverable },
  });

const startupRecoveryReason = "runtime restarted before lifecycle completed";
const recoveryExhaustedCode = "run.recovery_exhausted";
const makeLiveSessionState = Effect.fnUntraced(function* (options?: SessionStateOptions) {
  const recoveryPolicyOptions =
    options?.maxConsecutiveRecoveries === undefined
      ? undefined
      : {
          maxConsecutiveRecoveries: normalizeMaxConsecutiveRecoveries(
            options.maxConsecutiveRecoveries,
          ),
        };
  const maxToolRejectionCorrections =
    options?.maxToolRejectionCorrections ?? defaultMaxConsecutiveToolRejectionCorrections;
  const maxTotalToolRejectionCorrections =
    options?.maxTotalToolRejectionCorrections ?? defaultMaxTotalToolRejectionCorrections;
  const store = yield* EDASessionStore;
  const liveBus = yield* LiveEventBus;
  const keepAlive = yield* EDAKeepAlive;
  const ids = yield* IdGenerator;
  const events = yield* EventFactory;
  const models = yield* ModelResolver;
  const normalizeModelSelection = (selection: ModelSelectionPayload): ModelSelectionPayload =>
    models.normalizeSelection?.(selection) ?? selection;
  const turnRunner = yield* TurnRunner;
  const compactionRunner = yield* CompactionRunner;
  const promptProjector = yield* EDAPromptProjector;
  const sessionContext = yield* SessionContext;
  const runScheduler = yield* RunScheduler;
  const schedulingWakeup = yield* RunSchedulingWakeup;
  const reducerRegistry = yield* EDAReducerRegistry;
  const sinkRegistry = yield* EDASinkRegistry;
  const middlewareConfig = yield* Middleware;
  const policies = middlewareConfig.policyMiddleware ?? [];
  const leaseMiddleware = middlewareConfig.leaseMiddleware;
  const dispatchHooks = policies.flatMap((p) => p.wrapDispatch ?? []);
  const startHooks = policies.flatMap((p) => p.wrapRunStart ?? []);
  const continuationHooks = policies.flatMap((p) => p.wrapTurnContinuation ?? []);
  let dispatchDeferred = false;
  const appEventAdmission = makeAppEventAdmission(yield* RegisteredAppEvents);
  const deciders = yield* EDADeciderRegistry;
  const hydrated = yield* Effect.gen(function* () {
    const result = yield* hydrateSessionState(store, reducerRegistry.reducers);
    yield* Effect.annotateCurrentSpan({
      "eda.seq.head": result.state.lastSeq,
      "eda.checkpoint.framework_seq": result.frameworkCheckpointSeq,
      ...(result.appCheckpointSeq === undefined
        ? {}
        : { "eda.checkpoint.app_min_seq": result.appCheckpointSeq }),
    });
    return result;
  }).pipe(
    Effect.withSpan("agent.session.hydrate", {
      attributes: {
        sessionId: sessionContext.sessionId,
        "eda.session.id": sessionContext.sessionId,
        "eda.reducers.count": reducerRegistry.reducers.length,
      },
    }),
  );
  if (leaseMiddleware === undefined || hydrated.state.runSchedulingRequest !== undefined) {
    yield* schedulingWakeup.setPending(
      hydrated.state.runSchedulingRequest !== undefined &&
        hydrated.state.runSchedulingRequest.deliveredSeq === undefined,
    );
  }
  const startupRecoveryCheckpointSeq =
    hydrated.appCheckpointSeq === undefined
      ? hydrated.frameworkCheckpointSeq
      : SequenceNumber.make(Math.min(hydrated.frameworkCheckpointSeq, hydrated.appCheckpointSeq));
  const registry = yield* Effect.acquireRelease(
    Effect.sync(() => AtomRegistry.make()),
    (registry) => Effect.sync(() => registry.dispose()),
  );
  const reduced = publishSessionAtoms(
    registry,
    hydrated.state,
    true,
    hydrated.budgets,
    hydrated.reducerStates,
    true,
  );
  const state = yield* Ref.make<SessionStateData>({
    reduced,
    reducerStates: hydrated.reducerStates,
    ephemeral: {
      anchorSeq: SequenceNumber.make(0),
      lastSubSeq: SubSequenceNumber.make(0),
    },
  });
  const gate = yield* Semaphore.make(1);
  // Control actions and trusted grants share ownership; append serialization remains separate.
  const controlGate = yield* Semaphore.make(1);
  /**
   * Admission versus startup repair: recovery plans its repair batch from a snapshot and then
   * checks the result reached a fixed point, so no command may be admitted in between. Recovery
   * that finishes in the background (re-invoked tools) would otherwise race live admission.
   */
  const admissionGate = yield* Semaphore.make(1);
  /** Set while startup recovery finishes in the background holding the control gate. */
  const recoveringInBackground = yield* Ref.make(false);
  const deliveryGate = yield* Semaphore.make(1);
  const ingressSignals = yield* Queue.sliding<void>(1);
  // Checkpoints are derived caches: keep only the latest pending boundary snapshot
  // so slow storage writes cannot back up the session engine. Dropping older
  // pending snapshots is intentional; replay from the durable event log repairs gaps.
  const reducerCheckpointSnapshots = yield* Queue.sliding<ReducerCheckpointSnapshot>(1);
  const executionState = yield* Ref.make<ExecutionState>({ _tag: "Idle" });
  interface AcquiringLeaseState {
    readonly commandId: CommandId;
    readonly requestId: LeaseRequestId;
    readonly work: RunSchedulingWork;
    readonly command: EDACommand;
    readonly modelSelection: ModelSelectionPayload;
    readonly maxToolCallsPerRun?: NonNegativeInt;
    readonly inputMessageIds: ReadonlyArray<MessageId>;
    readonly reconcilingAwaiting?: boolean;
    readonly admissionTrace?: DispatchCommandCandidate["admissionTrace"];
  }
  const deferStartupLeaseReconcile = options?.deferStartupLeaseReconcile === true;
  const acquiringLease = yield* Ref.make<AcquiringLeaseState | undefined>(undefined);
  const leaseRetryWakeupPending = yield* Ref.make(false);
  const leaseRetryTimerScheduled = yield* Ref.make(false);
  let lastStartInput: SessionRunInput | undefined;
  let lastAllocatedLeaseRequestId = hydrated.state.lastLeaseRequestId ?? 0;
  const allocateLeaseRequestId = (
    reducedState: ReducedState,
  ): Effect.Effect<LeaseRequestId, EDASessionStoreError> =>
    Effect.gen(function* () {
      const minNext =
        Math.max(lastAllocatedLeaseRequestId, reducedState.lastLeaseRequestId ?? 0) + 1;
      const next =
        store.allocateLeaseRequestId !== undefined
          ? yield* store.allocateLeaseRequestId(minNext)
          : minNext;
      lastAllocatedLeaseRequestId = Math.max(lastAllocatedLeaseRequestId, next);
      return LeaseRequestId.make(next);
    });
  const startupRecoveryCheckpointRequested = yield* Ref.make(false);
  const fatalCause = yield* Ref.make<Cause.Cause<EDASessionStoreError> | undefined>(undefined);
  const fatalInvariantViolation = yield* Ref.make<string | undefined>(undefined);
  const runtimeScope = yield* Effect.acquireRelease(Scope.make("sequential"), (scope) =>
    Scope.close(scope, Exit.void),
  );

  const failIfFatal = Effect.gen(function* () {
    const invariantViolation = yield* Ref.get(fatalInvariantViolation);
    if (invariantViolation !== undefined) {
      return yield* Effect.die(invariantViolation);
    }
    const cause = yield* Ref.get(fatalCause);
    if (cause !== undefined) {
      return yield* Effect.failCause(cause);
    }
  });

  const markFatalIfDurable = (cause: Cause.Cause<unknown>) =>
    hasEDASessionStoreError(cause)
      ? Ref.set(fatalCause, cause as Cause.Cause<EDASessionStoreError>)
      : Effect.void;

  const withAppendGate = <A, E>(effect: Effect.Effect<A, E>) =>
    gate.withPermits(1)(
      Effect.uninterruptible(
        Effect.gen(function* () {
          yield* failIfFatal;
          return yield* effect;
        }).pipe(
          Effect.catchCause((cause) =>
            Effect.gen(function* () {
              yield* markFatalIfDurable(cause);
              return yield* Effect.failCause(cause);
            }),
          ),
        ),
      ),
    );

  const withFatalRecording = <A, E extends SessionStateError, R>(effect: Effect.Effect<A, E, R>) =>
    Effect.catchCause(effect, (cause) =>
      Effect.gen(function* () {
        yield* markFatalIfDurable(cause);
        return yield* Effect.failCause(cause);
      }),
    );

  const writeReducerCheckpointSnapshot = Effect.fnUntraced(function* (
    snapshot: ReducerCheckpointSnapshot,
  ) {
    const checkpoints = yield* Effect.sync(() =>
      buildReducerCheckpointSnapshot(reducerRegistry.reducers, snapshot),
    );
    yield* store.saveReducerCheckpoints(checkpoints).pipe(
      Effect.catchCause((cause) =>
        Effect.logError("EDA reducer checkpoint snapshot skipped", {
          cause: Cause.pretty(cause),
          reducerNames: checkpoints.map((checkpoint) => checkpoint.name),
          reason: snapshot.reason,
          throughSeq: snapshot.reduced.lastSeq,
        }),
      ),
    );
  });

  yield* Effect.forever(
    Effect.gen(function* () {
      const snapshot = yield* Queue.take(reducerCheckpointSnapshots);
      yield* Effect.yieldNow;
      yield* writeReducerCheckpointSnapshot(snapshot).pipe(
        Effect.catchCause((cause) =>
          Effect.logError("EDA reducer checkpoint snapshot worker recovered from defect", {
            cause: Cause.pretty(cause),
            reason: snapshot.reason,
            throughSeq: snapshot.reduced.lastSeq,
          }),
        ),
      );
    }),
  ).pipe(Effect.forkIn(runtimeScope), Effect.asVoid);

  const requestReducerCheckpointSnapshot = (snapshot: ReducerCheckpointSnapshot) =>
    Queue.offer(reducerCheckpointSnapshots, snapshot).pipe(Effect.asVoid);

  const publishFreshDurables = (
    committed: ReadonlyArray<CommittedDurableEvent>,
  ): Effect.Effect<PublishedDurables | undefined> =>
    Effect.gen(function* () {
      const current = yield* Ref.get(state);
      // A batch can resolve two entries to one position (a repeated `eventId` or dedupe key);
      // fold and publish each position once so live state stays the fold of the log.
      const fresh = committed.filter((entry) => entry.position.seq > current.reduced.lastSeq);
      // New rows are usually in strict append order. Only a dedupe hit can put the same
      // position earlier in this batch; sort and compact that exceptional case in place.
      if (fresh.some((entry, i) => i > 0 && entry.position.seq <= fresh[i - 1]!.position.seq)) {
        fresh.sort((a, b) => a.position.seq - b.position.seq);
        let unique = 0;
        for (const entry of fresh) {
          if (unique === 0 || fresh[unique - 1]!.position.seq !== entry.position.seq)
            fresh[unique++] = entry;
        }
        fresh.length = unique;
      }
      if (fresh.length === 0) {
        return undefined;
      }

      const folded = foldFrameworkBatch(current.reduced, fresh, { skipCommandQueues: true });
      const nextReducerStates = reducerRegistry.reduce(current.reducerStates, fresh);
      const nextReduced = publishSessionAtoms(
        registry,
        folded.state,
        folded.queuesDirty,
        foldRunBudgets(registry.get(sessionAtoms.runBudgets), fresh),
        nextReducerStates,
      );
      yield* Ref.set(state, {
        reduced: nextReduced,
        reducerStates: nextReducerStates,
        ephemeral: current.ephemeral,
      });
      for (const entry of fresh) {
        yield* liveBus.publish(
          PositionedEvent.make({
            position: entry.position,
            event: durableEventEnvelope(entry.event),
          }),
          nextReduced,
        );
      }
      return { head: nextReduced.lastSeq } satisfies PublishedDurables;
    });

  const snapshot = () => Ref.get(state).pipe(Effect.map((state) => state.reduced));
  const snapshotData = () =>
    Ref.get(state).pipe(
      Effect.map((state) => ({
        reduced: state.reduced,
        reducerStates: state.reducerStates,
      })),
    );

  /**
   * Append, fold, and publish one durable batch under the session append gate.
   *
   * `EDASessionStore` owns durable atomicity; `SessionState` deliberately owns
   * the post-commit fold/live-publish step so storage never depends on the live
   * bus and a crash after commit can be recovered by replay.
   */
  const commitDurableEntriesWithinGate = Effect.fn(function* (
    entries: ReadonlyArray<DurableAppendEntry>,
    checkpoint?: SinkCursorCommit,
  ) {
    if (entries.length === 0 && checkpoint === undefined) {
      return [];
    }
    yield* annotateEdaSpan(eventBatchAttributes(entries.map((entry) => entry.event)));
    const committed = yield* store.append({ entries }, checkpoint);
    yield* annotateEdaSpan(committedBatchAttributes(committed));
    const published = yield* publishFreshDurables(committed);
    if (published !== undefined) {
      yield* sinkRegistry.notifyDurableHeadAdvanced(published.head);
      if (dispatchDeferred) yield* Queue.offer(ingressSignals, undefined);
    }
    return committed;
  });

  const appendDurableEntries = (entries: ReadonlyArray<DurableAppendEntry>) =>
    withAppendGate(commitDurableEntriesWithinGate(entries));

  const appendDurableBatch = (durableEvents: ReadonlyArray<DurableEventEnvelope>) =>
    appendDurableEntries(durableEvents.map((event) => ({ event })));

  const appendDurable = (event: DurableEventEnvelope) =>
    Effect.gen(function* () {
      const committed = yield* appendDurableBatch([event]);
      return committed[0] as CommittedDurableEvent;
    });

  const commitInitialSystemPrompt = (systemPrompt: SystemPromptText | undefined) =>
    Effect.gen(function* () {
      if (systemPrompt === undefined) {
        return;
      }
      const current = yield* Ref.get(state);
      if (current.reduced.lastSeq > SequenceNumber.make(0)) {
        return;
      }
      const event = yield* events.systemMessageCommitted({
        messageId: yield* ids.makeMessageId(),
        content: systemPrompt,
      });
      yield* appendDurable(event);
    });

  const publishEphemeralCore = (event: EphemeralEventEnvelope) =>
    withAppendGate(
      Effect.gen(function* () {
        const current = yield* Ref.get(state);
        const head = current.reduced.lastSeq;
        const nextSubSeq = SubSequenceNumber.make(
          current.ephemeral.anchorSeq === head ? current.ephemeral.lastSubSeq + 1 : 1,
        );
        const positioned = PositionedEvent.make({
          position: Position.make({ seq: head, subSeq: nextSubSeq }),
          event,
        });
        yield* Ref.set(state, {
          reduced: current.reduced,
          reducerStates: current.reducerStates,
          ephemeral: { anchorSeq: head, lastSubSeq: nextSubSeq },
        });
        yield* liveBus.publish(positioned, current.reduced);
        yield* sinkRegistry.publishEphemeralToSinks(positioned);
        return positioned;
      }),
    );

  const publishEphemeral = publishEphemeralCore;

  const wakeAfterCommandAdmission = () => Queue.offer(ingressSignals, undefined);

  /** Use indexed store lookup for command idempotency instead of genesis replay. */
  const findExistingCommandAdmission = (command: EDACommand) =>
    Effect.gen(function* () {
      if (command.idempotencyKey === undefined && command.commandId === undefined) {
        return undefined;
      }
      return yield* store.findCommandAdmission({
        ...(command.commandId === undefined ? {} : { commandId: command.commandId }),
        ...(command.idempotencyKey === undefined ? {} : { idempotencyKey: command.idempotencyKey }),
      });
    });

  const prepareCommandAdmission = (
    command: EDACommand,
    preparedByIdempotencyKey: Map<string, DurableEventEnvelope>,
    preparedByCommandId: Map<string, DurableEventEnvelope>,
  ) =>
    Effect.gen(function* () {
      if (command.idempotencyKey !== undefined) {
        const prepared = preparedByIdempotencyKey.get(command.idempotencyKey);
        if (prepared !== undefined) {
          return [prepared];
        }
      }
      if (command.commandId !== undefined) {
        const prepared = preparedByCommandId.get(command.commandId);
        if (prepared !== undefined) {
          return [prepared];
        }
      }

      const existing = yield* findExistingCommandAdmission(command);
      if (existing !== undefined) {
        rememberPreparedCommand(
          durableEventEnvelope(existing.event),
          preparedByIdempotencyKey,
          preparedByCommandId,
        );
        return [durableEventEnvelope(existing.event)];
      }

      const commandId = command.commandId ?? (yield* ids.makeCommandId());
      const admitted = commandWithId(command, commandId);
      const event = yield* events.commandAdmitted({ command: admitted });
      rememberPreparedCommand(event, preparedByIdempotencyKey, preparedByCommandId);
      if (admitted._tag !== "SubmitMessage" || admitted.disposition === "interrupt") {
        return [event];
      }
      const current = yield* Ref.get(state);
      const pausedMessageIds = current.reduced.commandQueues.pausedQueue.map(
        (message) => message.messageId,
      );
      const requestedClear = admitted.expectedPausedMessageIdsToCancel;
      // A pause holds only its members: ordinary work is admitted beside them. A clear names the
      // exact set the user approved, so a set that changed since they saw it refuses the clear.
      if (requestedClear !== undefined && !sameMessageIdSet(requestedClear, pausedMessageIds)) {
        return yield* new SessionCommandAdmissionConflict({
          code: "paused_queue_changed",
          message: "Paused queue changed; confirm the current messages before clearing",
          pausedMessageIds,
        });
      }
      const messageId = yield* ids.makeMessageId();
      const submitted = yield* events.userMessageSubmitted({
        commandId,
        messageId,
        disposition: admitted.disposition,
        content: admitted.content,
      });
      const clearEvents: Array<DurableEventEnvelope> = [];
      if (requestedClear !== undefined) {
        for (const pausedMessageId of requestedClear) {
          const pausedMessage = current.reduced.messages.get(pausedMessageId);
          if (pausedMessage?._tag !== "User" && pausedMessage?._tag !== "Steering") {
            continue;
          }
          clearEvents.push(
            yield* events.userMessageCancelled({
              commandId,
              messageId: pausedMessageId,
              reason: "clear-paused-queue",
            }),
          );
          const origin = current.reduced.commands.get(pausedMessage.commandId);
          if (
            origin !== undefined &&
            origin.startedSeq === undefined &&
            origin.terminal === undefined
          ) {
            clearEvents.push(
              yield* events.commandCancelled({
                commandId: origin.commandId,
                reason: "paused queue cleared by replacement message",
              }),
            );
          }
        }
      }
      return [event, ...clearEvents, submitted];
    });

  const submitBatch = (input: ReadonlyArray<EDASubmittable>) =>
    admissionGate.withPermits(1)(submitBatchAdmitted(input));

  const submitBatchAdmitted = Effect.fn(function* (input: ReadonlyArray<EDASubmittable>) {
    const commandCount = input.filter(isEDACommand).length;
    yield* annotateEdaSpan({
      "eda.command.submittable_count": input.length,
      "eda.command.count": commandCount,
      "eda.event.app_owned_count": input.length - commandCount,
    });
    const admitted: Array<EDACommand | AdmittedAppEvent> = [];
    for (const item of input) {
      if (isEDACommand(item)) {
        admitted.push(item);
        continue;
      }
      const event = appEventAdmission.admit(item);
      if (Result.isFailure(event)) return yield* appEventConflict(event.failure);
      admitted.push(event.success);
    }
    const committed = yield* withAppendGate(
      Effect.gen(function* () {
        const preparedByIdempotencyKey = new Map<string, DurableEventEnvelope>();
        const preparedByCommandId = new Map<string, DurableEventEnvelope>();
        const durableEventGroups = yield* Effect.forEach(admitted, (item) =>
          isEDACommand(item)
            ? prepareCommandAdmission(item, preparedByIdempotencyKey, preparedByCommandId)
            : Effect.succeed([item]),
        );
        const durableEvents = durableEventGroups.flat();
        return yield* commitDurableEntriesWithinGate(durableEvents.map((event) => ({ event })));
      }),
    );
    yield* annotateEdaSpan(committedBatchAttributes(committed));
    if (commandCount > 0) {
      yield* wakeAfterCommandAdmission();
    }
    return committed;
  });

  const admitCommand = (command: EDACommand) =>
    Effect.gen(function* () {
      const committed = yield* submitBatch([command]);
      return committed[0] as CommittedDurableEvent;
    });

  /** A tool's app fact: the same admission rules as `submit`, then the framework path. */
  const appendAppDurable = (event: DurableEventEnvelope) =>
    Effect.gen(function* () {
      const admitted = appEventAdmission.admit(event);
      if (Result.isFailure(admitted)) return yield* appEventConflict(admitted.failure);
      return yield* appendDurable(admitted.success);
    });

  /**
   * Run a registered decider: read the committed fold and append its marker and items as one
   * batch under the admission and append gates `submitBatch` takes, so nothing interleaves
   * between the read and the write. A retry with the same key finds the marker and returns the
   * stored result without deciding again. No decider error is a store error, so none is fatal.
   */
  const decide = <Input, Result, Rejection>(
    decider: EDADecider<string, Input, Result, Rejection>,
    input: Input,
  ): Effect.Effect<EDADeciderOutcome<Result, Rejection>, SessionDecideError> =>
    Effect.gen(function* () {
      const fail = (reason: EDADeciderError["reason"], message: string) =>
        new EDADeciderError({ decider: decider.name, reason, message });
      if (deciders.get(decider.name) !== decider) {
        return yield* fail("unknown_decider", `EDA decider ${decider.name} is not registered`);
      }
      const idempotencyKey = yield* Effect.try({
        try: () => decider.idempotencyKey(input),
        catch: (cause) => fail("invalid_input", `idempotencyKey threw: ${String(cause)}`),
      });
      const keyViolation = deciderIdempotencyKeyViolation(idempotencyKey);
      if (keyViolation !== undefined) return yield* fail("invalid_input", keyViolation);
      const markerKey = EventDedupeKey.make(deciderMarkerDedupeKey(decider.name, idempotencyKey));
      yield* annotateEdaSpan({ "eda.decider.name": decider.name });

      const decided = yield* admissionGate.withPermits(1)(
        withAppendGate(
          Effect.gen(function* () {
            const accepted = yield* store.findEventByDedupeKey({
              namespace: effectDurableAgentNamespace,
              type: deciderAcceptedEventType,
              dedupeKey: markerKey,
            });
            if (accepted !== undefined) {
              const marker = durableEventEnvelope(accepted.event);
              const stored = Schema.is(DeciderAcceptedEvent)(marker)
                ? marker.payload.result
                : undefined;
              const result = yield* Schema.decodeUnknownEffect(decider.result)(stored).pipe(
                Effect.mapError((cause) =>
                  fail("invalid_output", `stored result does not decode: ${cause.message}`),
                ),
              );
              return {
                outcome: {
                  _tag: "Accepted",
                  result,
                  acceptedSeq: accepted.position.seq,
                  replayed: true,
                } satisfies EDADeciderOutcome<Result, Rejection>,
                wake: false,
              };
            }

            const current = yield* Ref.get(state);
            const nowMs = yield* Clock.currentTimeMillis;
            const view: EDADeciderView = {
              sessionId: sessionContext.sessionId,
              nowMs,
              state: current.reduced,
              reducerStates: current.reducerStates,
            };
            const decision = yield* Effect.try({
              try: () => decider.decide(view, input),
              catch: (cause) => fail("decide_threw", `decide threw: ${String(cause)}`),
            });
            if (decision._tag === "Reject") {
              return {
                outcome: {
                  _tag: "Rejected",
                  rejection: decision.rejection,
                } satisfies EDADeciderOutcome<Result, Rejection>,
                wake: false,
              };
            }

            // The marker stores the result's JSON form. Every replay decodes that form, so this
            // call returns it decoded too, and refuses here a result the replays could not read.
            const storedResult = encodeDeciderJson(decider.result, decision.result);
            if (Result.isFailure(storedResult)) {
              return yield* fail("invalid_output", `result ${storedResult.failure}`);
            }
            const resultBytes = jsonBytes(storedResult.success);
            if (resultBytes > maxDeciderResultBytes) {
              return yield* fail(
                "invalid_output",
                `encoded result is ${resultBytes} bytes; the limit is ${maxDeciderResultBytes} bytes`,
              );
            }
            const result = yield* Schema.decodeUnknownEffect(decider.result)(
              storedResult.success,
            ).pipe(
              Effect.mapError((cause) =>
                fail(
                  "invalid_output",
                  `result does not decode from its stored JSON: ${cause.message}`,
                ),
              ),
            );
            // The host's decide RPC encodes the decoded result again; prove that cannot fail.
            const wireResult = encodeDeciderJson(decider.result, result);
            if (Result.isFailure(wireResult)) {
              return yield* fail(
                "invalid_output",
                `result decoded from its stored JSON ${wireResult.failure}`,
              );
            }

            const trace = yield* currentOrRootEDAEventTrace;
            const createdAtMs = UnixEpochMillis.make(nowMs);
            const preparedByIdempotencyKey = new Map<string, DurableEventEnvelope>();
            const preparedByCommandId = new Map<string, DurableEventEnvelope>();
            const items: Array<DurableEventEnvelope> = [];
            let hasCommand = false;
            for (const [index, item] of decision.items.entries()) {
              if (isDecidedCommand(item)) {
                hasCommand = true;
                items.push(
                  ...(yield* prepareCommandAdmission(
                    item,
                    preparedByIdempotencyKey,
                    preparedByCommandId,
                  )),
                );
                continue;
              }
              const eventId =
                "eventId" in item && typeof item.eventId === "string"
                  ? item.eventId
                  : yield* ids.makeEventId();
              const event = yield* Effect.try({
                try: () =>
                  Schema.decodeUnknownSync(DurableEventEnvelope)(
                    decider.encodeEvent({
                      ...item,
                      eventId,
                      sessionId: sessionContext.sessionId,
                      createdAtMs,
                      trace,
                      durability: "durable",
                    }),
                  ),
                catch: (cause) =>
                  fail(
                    "invalid_output",
                    `item ${index} is not an event of the decider's events schema: ${String(cause)}`,
                  ),
              });
              const admitted = appEventAdmission.admit(event);
              if (Result.isFailure(admitted)) {
                return yield* fail("invalid_output", `item ${index}: ${admitted.failure.message}`);
              }
              items.push(admitted.success);
            }

            const marker = yield* Schema.decodeUnknownEffect(DeciderAcceptedEvent)({
              namespace: effectDurableAgentNamespace,
              type: deciderAcceptedEventType,
              schemaVersion: schemaV1,
              durability: "durable",
              eventId: yield* ids.makeEventId(),
              sessionId: sessionContext.sessionId,
              createdAtMs,
              trace,
              dedupeKey: markerKey,
              payload: { decider: decider.name, idempotencyKey, result: storedResult.success },
            }).pipe(
              Effect.mapError((cause) =>
                fail("invalid_output", `encoded result is not JSON: ${cause.message}`),
              ),
            );
            const committed = yield* commitDurableEntriesWithinGate(
              [marker, ...items].map((event) => ({ event })),
            );
            const acceptedSeq = committed[0]?.position.seq;
            if (acceptedSeq === undefined) {
              return yield* Effect.die(new Error("decider marker was not committed"));
            }
            return {
              outcome: {
                _tag: "Accepted",
                result,
                acceptedSeq,
                replayed: false,
              } satisfies EDADeciderOutcome<Result, Rejection>,
              wake: hasCommand,
            };
          }),
        ),
      );
      if (decided.wake) yield* wakeAfterCommandAdmission();
      return decided.outcome;
    });

  const initialize = (input: SessionRunInput) => commitInitialSystemPrompt(input.systemPrompt);

  const sessionApi: SessionStateShape = {
    registry,
    sessionAtoms,
    grantRun: (command, input) => grantRun(command, input),
    grantLease: (grant, input) => grantLease(grant, input),
    reconcileAwaitingLease: (input) => reconcileAwaitingLease(input),
    retryRunSchedulingDelivery: () => retryRunSchedulingDelivery(),
    initialize,
    submitBatch,
    decide,
    admitCommand,
    snapshot,
    snapshotData,
    appendDurable,
    appendAppDurable,
    appendDurableBatch,
    publishEphemeral,
    drainReadyWork: (input) => drainReadyWork(input),
    start: (input) => start(input),
  };

  const startedBoundaryGuard = makeStartedBoundaryGuard(sessionApi);

  const currentReduced = () => Ref.get(state).pipe(Effect.map((state) => state.reduced));
  const currentData = () => Ref.get(state);
  const contextProjectionFor = (reduced: ReducedState) =>
    Effect.gen(function* () {
      const summaryId = reduced.context.currentSummaryId;
      if (summaryId === undefined) {
        return emptyContextProjection;
      }
      const summary = yield* store.loadSummaryArtifact(summaryId);
      if (summary === undefined) {
        return yield* new EDASessionStoreError({
          message: `ReducedState references missing summary ${summaryId}`,
        });
      }
      return ContextProjection.make({
        contextVersion: reduced.context.version,
        currentSummary: summary,
      });
    });

  const requestCurrentReducerCheckpointSnapshot = (reason: ReducerCheckpointSnapshot["reason"]) =>
    Effect.gen(function* () {
      const current = yield* currentData();
      if (current.reduced.lastSeq <= SequenceNumber.make(0)) {
        return;
      }
      yield* requestReducerCheckpointSnapshot({
        reason,
        reduced: current.reduced,
        reducerStates: current.reducerStates,
        updatedAtMs: yield* Clock.currentTimeMillis,
      });
    });

  const requestStartupRecoveryCheckpointIfNeeded = () =>
    Effect.gen(function* () {
      if (yield* Ref.get(startupRecoveryCheckpointRequested)) {
        return;
      }
      const current = yield* currentData();
      if (current.reduced.lastSeq <= startupRecoveryCheckpointSeq) {
        return;
      }
      yield* Ref.set(startupRecoveryCheckpointRequested, true);
      yield* requestCurrentReducerCheckpointSnapshot("startup-recovery-complete");
    });

  const maybeCompactAtBoundary = () =>
    Effect.gen(function* () {
      const data = yield* currentData();
      const current = data.reduced;
      const committed = yield* compactionRunner.maybeCompact({
        state: current,
        reducerStates: data.reducerStates,
        context: yield* contextProjectionFor(current),
        appendDurableEntries,
      });
      const next = committed.length === 0 ? current : yield* currentReduced();
      yield* requestCurrentReducerCheckpointSnapshot("turn-boundary");
      return next;
    });

  const cancelCommand = (commandId: CommandId, reason: string) =>
    Effect.gen(function* () {
      const event = yield* events.commandCancelled({ commandId, reason });
      const committed = yield* appendDurable(event);
      return SessionCommandCancelled.make({ committed });
    });

  const failInterruptedTurnIfOpen = (
    active: { readonly runId: RunId; readonly turnId: TurnId },
    reason: string,
  ) =>
    Effect.gen(function* () {
      const current = yield* currentReduced();
      const turn = current.turns.get(active.turnId);
      if (turn?.terminal !== undefined) {
        return undefined;
      }
      const event = yield* events.turnFailed({
        runId: active.runId,
        turnId: active.turnId,
        error: interruptionFailure("turn", reason, {
          runId: active.runId,
          turnId: active.turnId,
        }),
      });
      return yield* appendDurable(event);
    });

  const leaseRetrySchedule = Schedule.jittered(Schedule.exponential(Duration.millis(50))).pipe(
    Schedule.while(({ attempt }) => attempt <= 2),
  );

  const releaseLeaseBestEffort = (input: EDALeaseReleaseInput) =>
    Effect.gen(function* () {
      if (leaseMiddleware === undefined) return;
      const result = yield* Effect.result(
        keepAlive.withActiveWork(
          `lease-release:${input.leaseToken}`,
          Effect.suspend(() => leaseMiddleware.release(input)).pipe(
            Effect.retry({
              schedule: leaseRetrySchedule,
              while: (error) => error._tag === "EDALeaseError",
            }),
          ),
        ),
      );
      if (Result.isFailure(result)) {
        yield* Effect.logWarning("EDA lease release failed (durable sink provides backup)", {
          sessionId: input.sessionId,
          leaseToken: input.leaseToken,
          reason: input.reason,
          error: result.failure.message,
        });
      }
    });

  const cancelWaiterBestEffort = (input: EDALeaseCancelWaiterInput) =>
    Effect.gen(function* () {
      if (leaseMiddleware === undefined) return;
      const result = yield* Effect.result(
        keepAlive.withActiveWork(
          `lease-cancel:${input.requestId}`,
          Effect.suspend(() => leaseMiddleware.cancelWaiter(input)).pipe(
            Effect.retry({
              schedule: leaseRetrySchedule,
              while: (error) => error._tag === "EDALeaseError",
            }),
          ),
        ),
      );
      if (Result.isFailure(result)) {
        yield* Effect.logWarning("EDA lease cancelWaiter failed", {
          sessionId: input.sessionId,
          requestId: input.requestId,
          error: result.failure.message,
        });
      }
    });

  const releaseRunLeaseIfHeld = (
    leaseToken: LeaseToken | undefined,
    runId: RunId,
    reason: string,
    commandId?: CommandId,
  ) =>
    leaseToken === undefined
      ? Effect.void
      : releaseLeaseBestEffort({
          sessionId: sessionContext.sessionId,
          leaseToken,
          runId,
          ...(commandId === undefined ? {} : { commandId }),
          reason,
        });

  const completeRunAndCommand = (
    commandId: CommandId,
    runId: RunId,
    extraEvents: ReadonlyArray<DurableEventEnvelope> = [],
  ) =>
    Effect.gen(function* () {
      const leaseToken = (yield* currentReduced()).runs.get(runId)?.leaseToken;
      const runCompleted = yield* events.runCompleted({ runId });
      const commandCompleted = yield* events.commandCompleted({ commandId });
      const committed = yield* appendDurableBatch([...extraEvents, runCompleted, commandCompleted]);
      yield* releaseRunLeaseIfHeld(leaseToken, runId, "run-completed", commandId);
      return SessionCommandCompleted.make({ committed: committed.at(-1)! });
    });

  const failRunAndCommandWithError = (
    commandId: CommandId,
    runId: RunId,
    error: TurnFailedEvent["payload"]["error"],
    extraEvents: ReadonlyArray<DurableEventEnvelope> = [],
  ) =>
    Effect.gen(function* () {
      const current = yield* currentReduced();
      const leaseToken = current.runs.get(runId)?.leaseToken;
      const runFailed = yield* events.runFailed({ runId, error });
      const commandFailed = yield* events.commandFailed({ commandId, error });
      const failurePlan = planRunFailure(current);
      const resumeEvents: Array<DurableEventEnvelope> = [];
      if (failurePlan.messageIdsToResume.length > 0) {
        const resumeCommandId = yield* ids.makeCommandId();
        resumeEvents.push(
          yield* events.commandAdmitted({
            command: new ResumePendingMessagesCommand({
              commandId: resumeCommandId,
              messageIds: failurePlan.messageIdsToResume as [MessageId, ...MessageId[]],
            }),
          }),
        );
      }
      const committed = yield* appendDurableBatch([
        ...extraEvents,
        runFailed,
        commandFailed,
        ...resumeEvents,
      ]);
      yield* releaseRunLeaseIfHeld(leaseToken, runId, "run-failed", commandId);
      return SessionCommandFailed.make({ committed: committed.at(-1)! });
    });

  const failRunAndCommand = (commandId: CommandId, runId: RunId, turn: TurnRunResult) =>
    Effect.gen(function* () {
      if (turn.outcome._tag !== "TurnRunFailed") {
        return yield* Effect.die(new Error("Cannot fail run from a completed turn"));
      }
      const failed = yield* requireTurnFailed(turn.outcome.committed);
      return yield* failRunAndCommandWithError(commandId, runId, failed.event.payload.error);
    });

  const interruptRunAndCommand = (
    active: { readonly commandId: CommandId; readonly runId: RunId },
    reason: string,
  ) =>
    Effect.gen(function* () {
      const current = yield* currentReduced();
      const leaseToken = current.runs.get(active.runId)?.leaseToken;
      const failurePlan = planRunFailure(current);
      const runFailed = yield* events.runFailed({
        runId: active.runId,
        error: interruptionFailure("run", reason, { runId: active.runId }),
      });
      const commandCancelled = yield* events.commandCancelled({
        commandId: active.commandId,
        reason,
      });
      const resume =
        failurePlan.messageIdsToResume.length === 0
          ? []
          : [
              yield* events.commandAdmitted({
                command: new ResumePendingMessagesCommand({
                  commandId: yield* ids.makeCommandId(),
                  messageIds: failurePlan.messageIdsToResume as [MessageId, ...MessageId[]],
                }),
              }),
            ];
      const committed = yield* appendDurableBatch([runFailed, commandCancelled, ...resume]);
      yield* releaseRunLeaseIfHeld(leaseToken, active.runId, "run-interrupted", active.commandId);
      return SessionCommandCancelled.make({ committed: committed.at(-1)! });
    });

  const userInterruptionEvents = (
    active: {
      readonly commandId: CommandId;
      readonly runId: RunId;
      readonly turnId: TurnId;
    },
    interruptionCommandId: CommandId,
    reason: string,
  ) =>
    Effect.gen(function* () {
      const current = yield* currentReduced();
      const plan = planUserInterruption(current);
      const turn = current.turns.get(active.turnId);
      const terminalEvents: Array<DurableEventEnvelope> = [];
      if (turn?.terminal === undefined) {
        terminalEvents.push(
          yield* events.turnFailed({
            runId: active.runId,
            turnId: active.turnId,
            error: interruptionFailure("turn", reason, {
              runId: active.runId,
              turnId: active.turnId,
            }),
          }),
        );
      }
      terminalEvents.push(
        yield* events.runFailed({
          runId: active.runId,
          error: interruptionFailure("run", reason, { runId: active.runId }),
        }),
        yield* events.commandCancelled({ commandId: active.commandId, reason }),
      );
      if (plan.messageIdsToPause.length > 0) {
        terminalEvents.push(
          yield* events.pendingMessagesPaused({
            interruptionCommandId,
            runId: active.runId,
            messageIds: plan.messageIdsToPause as [MessageId, ...MessageId[]],
            reason: "user-interrupted",
          }),
        );
      }
      return terminalEvents;
    });

  const appendUserInterruption = (
    active: {
      readonly commandId: CommandId;
      readonly runId: RunId;
      readonly turnId: TurnId;
    },
    interruptionCommandId: CommandId,
    reason: string,
  ) =>
    Effect.gen(function* () {
      const leaseToken = (yield* currentReduced()).runs.get(active.runId)?.leaseToken;
      yield* appendDurableBatch(
        yield* userInterruptionEvents(active, interruptionCommandId, reason),
      );
      yield* releaseRunLeaseIfHeld(leaseToken, active.runId, "run-interrupted", active.commandId);
    });

  const startRunTrace = Effect.fn(function* (input: {
    readonly admissionTrace?: DispatchCommandCandidate["admissionTrace"];
    readonly commandId: CommandId;
    readonly modelSelection: ModelSelectionPayload;
    readonly runId: RunId;
  }) {
    const runScope = yield* Scope.fork(runtimeScope, "sequential");
    return yield* Effect.gen(function* () {
      const links: ReadonlyArray<EDATraceLink> =
        input.admissionTrace === undefined
          ? []
          : [
              {
                context: input.admissionTrace.span,
                attributes: {
                  "eda.trace.link_type": "command_admission",
                  "eda.command.id": input.commandId,
                },
              },
            ];
      const runSpan = yield* Effect.makeSpanScoped("agent.run", {
        root: true,
        attributes: {
          "eda.session.id": sessionContext.sessionId,
          "eda.command.id": input.commandId,
          "eda.run.id": input.runId,
          "eda.model.provider": input.modelSelection.provider,
          "eda.model.id": input.modelSelection.modelId,
        },
        links: links.map((link) => ({
          span: toEdaExternalSpan(link.context),
          attributes: link.attributes,
        })),
      }).pipe(Scope.provide(runScope));
      return {
        runScope,
        runSpan,
        runTrace: makeEDARunTrace(edaTraceContextFromSpan(runSpan), links),
      } satisfies ActiveRunTrace;
    }).pipe(
      Effect.onExit((exit) => (Exit.isFailure(exit) ? Scope.close(runScope, exit) : Effect.void)),
    );
  });

  const closeRunTraceOnFailure = <A, E, R>(
    trace: Pick<ActiveRunTrace, "runScope">,
    effect: Effect.Effect<A, E, R>,
  ): Effect.Effect<A, E, R> =>
    effect.pipe(
      Effect.onExit((exit) =>
        Exit.isFailure(exit) ? Scope.close(trace.runScope, exit) : Effect.void,
      ),
    );

  const startTurn = Effect.fn(function* (input: StartTurnInput) {
    const turnId = yield* ids.makeTurnId();
    const startedBatch = yield* appendDurableBatch([
      ...(input.extraEvents ?? []),
      yield* events.turnStarted({
        runId: input.runId,
        turnId,
        ...(input.inputMessageIds.length === 0 ? {} : { inputMessageIds: input.inputMessageIds }),
      }),
    ]);
    const started = startedBatch.at(-1)!;
    const promptState = yield* currentData();
    const prompt = yield* buildEDAPrompt(promptProjector, {
      sessionId: sessionContext.sessionId,
      state: promptState.reduced,
      reducerStates: promptState.reducerStates,
      context: yield* contextProjectionFor(promptState.reduced),
    });
    const budget = registry.get(sessionAtoms.runBudgets).get(input.runId);
    const remainingToolCalls = NonNegativeInt.make(
      Math.max(
        0,
        (input.maxToolCallsPerRun ?? defaultMaxToolCallsPerRun) - (budget?.toolCalls ?? 0),
      ),
    );
    const priorConsecutiveRejections = budget?.consecutiveRejectionOnlyTurns ?? 0;
    const priorTotalRejections = budget?.rejectionOnlyTurnIds.size ?? 0;
    const remainingToolRejectionCorrections = NonNegativeInt.make(
      Math.min(
        Math.max(0, maxToolRejectionCorrections - priorConsecutiveRejections),
        Math.max(0, maxTotalToolRejectionCorrections - priorTotalRejections),
      ),
    );
    yield* annotateEdaSpan({
      "eda.command.id": input.commandId,
      "eda.run.id": input.runId,
      "eda.turn.id": turnId,
      "eda.message.input_count": input.inputMessageIds.length,
    });
    const turnScope = yield* Scope.fork(input.runScope, "sequential");
    const fiber = yield* keepAlive
      .withActiveWork(
        `turn:${turnId}`,
        turnRunner.runTurn({
          runId: input.runId,
          turnId,
          prompt,
          eventSink: sessionApi,
          started,
          modelSelection: input.modelSelection,
          maxToolCallsPerRun: remainingToolCalls,
          remainingToolRejectionCorrections,
          maxToolRejectionCorrections: NonNegativeInt.make(maxToolRejectionCorrections),
        }),
      )
      .pipe(Effect.withParentSpan(input.runSpan), Effect.forkIn(turnScope));
    yield* Ref.set(executionState, {
      _tag: "Running",
      commandId: input.commandId,
      commandStarted: input.commandStarted,
      runId: input.runId,
      turnId,
      modelSelection: input.modelSelection,
      ...(input.maxToolCallsPerRun === undefined
        ? {}
        : { maxToolCallsPerRun: input.maxToolCallsPerRun }),
      runScope: input.runScope,
      runSpan: input.runSpan,
      turnScope,
      fiber,
    });
    return SessionForkedCommand.make({ commandId: input.commandId });
  });

  const scheduleInProcessLeaseRetry = Effect.fnUntraced(function* (): Effect.fn.Return<void> {
    const alreadyScheduled = yield* Ref.getAndSet(leaseRetryTimerScheduled, true);
    if (alreadyScheduled) return;
    const delayMs = Math.max(1, leaseMiddleware?.retryDelayMs ?? defaultLeaseRetryDelayMs);
    yield* Effect.sleep(Duration.millis(delayMs)).pipe(
      Effect.ensuring(Ref.set(leaseRetryTimerScheduled, false)),
      Effect.andThen(retryRunSchedulingDelivery()),
      Effect.catchCause((cause) =>
        Effect.gen(function* () {
          yield* markFatalIfDurable(cause);
          yield* Effect.logError("In-process lease retry timer failed", {
            cause: Cause.pretty(cause),
          });
        }),
      ),
      Effect.forkIn(runtimeScope),
      Effect.asVoid,
    );
  });

  const reconcileSchedulingWakeup = Effect.fnUntraced(function* (): Effect.fn.Return<
    void,
    EDASessionStoreError
  > {
    const request = (yield* currentReduced()).runSchedulingRequest;
    const needsSchedulerWakeup = request !== undefined && request.deliveredSeq === undefined;
    if (needsSchedulerWakeup) {
      yield* schedulingWakeup.setPending(true);
      return;
    }
    const leaseRetry = yield* Ref.get(leaseRetryWakeupPending);
    if (!leaseRetry) {
      yield* schedulingWakeup.setPending(false);
      return;
    }
    const exit = yield* Effect.exit(schedulingWakeup.setPending(true));
    if (Exit.isSuccess(exit)) {
      return;
    }
    if (hasEDASessionStoreError(exit.cause)) {
      return yield* Effect.failCause(exit.cause);
    }
    yield* scheduleInProcessLeaseRetry();
  });

  const retryRunSchedulingDelivery = Effect.fnUntraced(function* (): Effect.fn.Return<
    void,
    EDASessionStoreError
  > {
    // Background recovery holds the control gate for as long as re-invoked tools run, and forks
    // delivery itself when it finishes. Waiting here would hold the host's alarm handler, and
    // with it the keep-alive re-arm and transcript maintenance, until then.
    if (yield* Ref.get(recoveringInBackground)) return;
    const leaseRetryOutcome = yield* controlGate.withPermits(1)(
      Effect.gen(function* () {
        const retryPending = yield* Ref.get(leaseRetryWakeupPending);
        const current = yield* currentReduced();
        const awaiting = current.awaitingLease;
        if (!retryPending && awaiting?.reason !== "lease-acquire-retry") {
          return undefined;
        }
        yield* Ref.set(leaseRetryWakeupPending, false);
        if (awaiting === undefined || awaiting.reason !== "lease-acquire-retry") {
          yield* reconcileSchedulingWakeup();
          return undefined;
        }
        if ((yield* Ref.get(acquiringLease)) !== undefined) {
          yield* reconcileSchedulingWakeup();
          return undefined;
        }
        if (runGrantability(current, awaiting.work)._tag !== "Grantable") {
          yield* reconcileSchedulingWakeup();
          return undefined;
        }
        yield* reconcileSchedulingWakeup();
        const predecessor =
          awaiting.work._tag === "Recovery"
            ? current.runs.get(awaiting.work.interruptedRunId)
            : undefined;
        const fallbackSelection = predecessor?.modelSelection ??
          current.modelSelection ??
          lastStartInput?.modelSelection ?? { provider: "unknown", modelId: "unknown" };
        yield* reconcileAwaitingLeaseWithinControl({
          ...(lastStartInput === undefined ? {} : lastStartInput),
          modelSelection: normalizeModelSelection(fallbackSelection),
        });
        return awaiting.work._tag === "Recovery"
          ? ("retried-recovery" as const)
          : ("retried-command" as const);
      }),
    );
    if (leaseRetryOutcome !== undefined) {
      yield* wakeAfterCommandAdmission();
      return;
    }
    yield* deliveryGate.withPermitsIfAvailable(1)(
      Effect.gen(function* () {
        const request = yield* controlGate.withPermits(1)(
          Effect.gen(function* () {
            const current = (yield* currentReduced()).runSchedulingRequest;
            // Reconcile even an empty request, so a grant racing a wakeup cannot leave a stray alarm.
            yield* reconcileSchedulingWakeup();
            return current?.deliveredSeq === undefined ? current : undefined;
          }),
        );
        if (request === undefined) return;
        const delivered = yield* Effect.exit(
          keepAlive.withActiveWork(
            "run-scheduling-delivery",
            runScheduler
              .deliver({
                sessionId: sessionContext.sessionId,
                request: { requestId: request.requestId, work: request.work },
              })
              .pipe(Effect.timeout("10 seconds")),
          ),
        );
        if (Exit.isFailure(delivered)) {
          if (Cause.hasInterruptsOnly(delivered.cause)) return yield* Effect.interrupt;
          yield* controlGate.withPermits(1)(reconcileSchedulingWakeup());
          yield* Effect.logWarning(
            "Run authorization delivery will retry on the durable host wakeup",
            {
              requestId: request.requestId,
              cause: Cause.pretty(delivered.cause),
            },
          );
          return;
        }
        yield* controlGate.withPermits(1)(
          Effect.gen(function* () {
            const current = (yield* currentReduced()).runSchedulingRequest;
            if (current?.requestId === request.requestId && current.deliveredSeq === undefined) {
              yield* appendDurable(
                yield* events.runSchedulingDelivered({ requestId: request.requestId }),
              );
            }
            yield* reconcileSchedulingWakeup();
          }),
        );
      }),
    );
  });

  const forkSchedulingDelivery = () =>
    retryRunSchedulingDelivery().pipe(
      Effect.catchCause((cause) =>
        Effect.gen(function* () {
          yield* markFatalIfDurable(cause);
          yield* Effect.logError("Run authorization delivery worker failed", {
            cause: Cause.pretty(cause),
          });
        }),
      ),
      Effect.forkIn(runtimeScope),
      Effect.asVoid,
    );

  const prepareRunSchedulingRequest = Effect.fnUntraced(function* (work: RunSchedulingWork) {
    // A crash before append leaves a harmless wakeup; the reverse order could strand work.
    yield* schedulingWakeup.setPending(true);
    return yield* events.runSchedulingRequested({
      requestId: yield* ids.makeRunRequestId(),
      work,
    });
  });

  const deferRun = Effect.fnUntraced(function* (work: RunSchedulingWork) {
    yield* appendDurable(yield* prepareRunSchedulingRequest(work));
    yield* forkSchedulingDelivery();
    return SessionNoRunnableCommand.make({ reason: "awaiting-run-authorization" });
  });

  const policyContext = () => ({
    sessionId: sessionContext.sessionId,
    state: registry.get(sessionAtoms.reducedState),
    reducerStates: registry.get(sessionAtoms.reducerStates),
    registry,
  });
  const runStartPolicy = (input: {
    readonly commandId: CommandId;
    readonly command: EDACommand;
    readonly runId: RunId;
    readonly modelSelection: ModelSelectionPayload;
    readonly inputMessageIds: ReadonlyArray<MessageId>;
  }) =>
    decorate(startHooks, { ...policyContext(), ...input }, (): EDARunStartDecision => ({
      _tag: "StartRun",
    }));
  const admitPolicyEvents = Effect.fnUntraced(function* (
    hookName: string,
    extra: ReadonlyArray<DurableEventEnvelope> | undefined,
  ): Effect.fn.Return<Result.Result<ReadonlyArray<AdmittedAppEvent>, string>> {
    if (extra === undefined || extra.length === 0) return Result.succeed([]);
    const admitted: Array<AdmittedAppEvent> = [];
    for (const event of extra) {
      const result = appEventAdmission.admit(event);
      if (Result.isFailure(result)) {
        const conflict = appEventConflict(result.failure);
        yield* Effect.logError("EDA policy middleware returned an inadmissible app event", {
          hook: hookName,
          code: conflict.code,
          message: conflict.message,
          namespace: event.namespace,
          type: event.type,
        });
        return Result.fail(conflict.message);
      }
      admitted.push(result.success);
    }
    return Result.succeed(admitted);
  });
  const skippedRunEvents = Effect.fnUntraced(function* (
    decision: Exclude<EDARunStartDecision, { _tag: "StartRun" }>,
    commandId: CommandId,
    messageIds: ReadonlyArray<MessageId>,
  ) {
    const admitted = yield* admitPolicyEvents("wrapRunStart", decision.events);
    const retired = yield* Effect.forEach(messageIds, (messageId) =>
      events.userMessageCancelled({ messageId, commandId, reason: "user-cancel" }),
    );
    if (Result.isFailure(admitted)) {
      const terminal = yield* events.commandCancelled({
        commandId,
        reason: `Policy middleware rejected app event: ${admitted.failure}`,
      });
      return [...retired, terminal];
    }
    const terminal =
      decision._tag === "CompleteCommand"
        ? yield* events.commandCompleted({ commandId })
        : yield* events.commandCancelled({ commandId, reason: decision.reason });
    return [...admitted.success, ...retired, terminal];
  });
  // Re-read app state after acquiring the write gate. The decision's facts and its
  // command or run boundary share the same SQLite transaction.
  const commitRunStart = (
    commandId: CommandId,
    command: EDACommand,
    runId: RunId,
    modelSelection: ModelSelectionPayload,
    messageIds: ReadonlyArray<MessageId>,
    batch: ReadonlyArray<DurableEventEnvelope>,
  ) =>
    withAppendGate(
      Effect.gen(function* () {
        const decision = runStartPolicy({
          commandId,
          command,
          runId,
          modelSelection,
          inputMessageIds: messageIds,
        });
        let entries: ReadonlyArray<DurableEventEnvelope>;
        let terminalTag: "StartRun" | "CompleteCommand" | "CancelCommand" = decision._tag;
        if (decision._tag === "StartRun") {
          const admitted = yield* admitPolicyEvents("wrapRunStart", decision.events);
          if (Result.isSuccess(admitted)) {
            entries = [...batch, ...admitted.success];
          } else {
            terminalTag = "CancelCommand";
            const retired = yield* Effect.forEach(messageIds, (messageId) =>
              events.userMessageCancelled({ messageId, commandId, reason: "user-cancel" }),
            );
            const cancelled = yield* events.commandCancelled({
              commandId,
              reason: `Policy middleware rejected app event: ${admitted.failure}`,
            });
            entries = [batch[0]!, ...retired, cancelled];
          }
        } else {
          entries = [batch[0]!, ...(yield* skippedRunEvents(decision, commandId, messageIds))];
        }
        const committed = yield* commitDurableEntriesWithinGate(
          entries.map((event) => ({ event })),
        );
        if (terminalTag === "StartRun") return { started: committed[0]! };
        const last = committed.at(-1)!;
        const outcome =
          terminalTag === "CompleteCommand"
            ? SessionCommandCompleted.make({ committed: last })
            : SessionCommandCancelled.make({ committed: last });
        return { started: committed[0]!, outcome };
      }),
    );
  const startSubmitCommand = Effect.fn(function* (
    command: DispatchCommandCandidate,
    input: SessionRunInput,
  ) {
    if (command.command._tag !== "SubmitMessage") {
      return yield* Effect.die(new Error("startSubmitCommand requires SubmitMessage"));
    }
    const submit = command.command;
    const commandId = command.commandId;
    if (leaseMiddleware !== undefined) {
      return yield* startLeaseAcquisitionForCommand(command, input);
    }
    const resolution = yield* runScheduler.resolve({
      sessionId: sessionContext.sessionId,
      commandId,
    });
    if (resolution._tag === "Deferred") return yield* deferRun({ _tag: "Command", commandId });
    yield* annotateEdaSpan({
      "eda.command.id": commandId,
      "eda.command.disposition": submit.disposition,
      "eda.model.provider": input.modelSelection.provider,
      "eda.model.id": input.modelSelection.modelId,
    });
    const commandStarted = yield* events.commandStarted({ commandId });
    const beforeStart = yield* currentReduced();
    const submittedMessage = Array.from(beforeStart.messages.values()).find(
      (message) => message._tag === "User" && message.commandId === commandId,
    );
    const messageId = submittedMessage?.messageId ?? (yield* ids.makeMessageId());
    const userMessage =
      submittedMessage === undefined
        ? yield* events.userMessageCommitted({
            commandId,
            messageId,
            content: submit.content,
          })
        : undefined;
    const runId = yield* ids.makeRunId();
    const activeRunTrace = yield* startRunTrace({
      admissionTrace: command.admissionTrace,
      commandId,
      modelSelection: input.modelSelection,
      runId,
    });
    return yield* closeRunTraceOnFailure(
      activeRunTrace,
      Effect.gen(function* () {
        const runStarted = yield* events.runStarted({
          runId,
          commandIds: [commandId],
          modelSelection: input.modelSelection,
          trace: activeRunTrace.runTrace,
        });
        const result = yield* commitRunStart(
          commandId,
          submit,
          runId,
          input.modelSelection,
          [messageId],
          [commandStarted, ...(userMessage === undefined ? [] : [userMessage]), runStarted],
        );
        if (result.outcome !== undefined) {
          yield* Scope.close(activeRunTrace.runScope, Exit.void);
          return { started: result.started, outcome: result.outcome };
        }
        return yield* startTurn({
          commandId,
          commandStarted: result.started,
          inputMessageIds: [messageId],
          runId,
          modelSelection: input.modelSelection,
          ...(input.maxToolCallsPerRun === undefined
            ? {}
            : { maxToolCallsPerRun: input.maxToolCallsPerRun }),
          runScope: activeRunTrace.runScope,
          runSpan: activeRunTrace.runSpan,
        });
      }),
    );
  });

  const startResumePendingMessages = Effect.fn(function* (
    command: DispatchCommandCandidate,
    input: SessionRunInput,
  ) {
    if (command.command._tag !== "ResumePendingMessages") {
      return yield* Effect.die(new Error("Resume dispatch requires ResumePendingMessages"));
    }
    const current = yield* currentReduced();
    // The same inputs a deferred grant revalidates, so a reservation made here can be granted.
    const pending = runSchedulingInputMessageIds(current, {
      _tag: "Command",
      commandId: command.commandId,
    }).flatMap((messageId) => {
      const message = current.messages.get(messageId);
      return message?._tag === "User" || message?._tag === "Steering" ? [message] : [];
    });
    if (pending.length === 0) {
      return yield* processInactiveStopCommand(command);
    }
    if (leaseMiddleware !== undefined) {
      return yield* startLeaseAcquisitionForCommand(command, input);
    }
    const resolution = yield* runScheduler.resolve({
      sessionId: sessionContext.sessionId,
      commandId: command.commandId,
    });
    if (resolution._tag === "Deferred")
      return yield* deferRun({ _tag: "Command", commandId: command.commandId });
    const commandStarted = yield* events.commandStarted({ commandId: command.commandId });
    const runId = yield* ids.makeRunId();
    const activeRunTrace = yield* startRunTrace({
      admissionTrace: command.admissionTrace,
      commandId: command.commandId,
      modelSelection: input.modelSelection,
      runId,
    });
    return yield* closeRunTraceOnFailure(
      activeRunTrace,
      Effect.gen(function* () {
        const runStarted = yield* events.runStarted({
          runId,
          commandIds: [command.commandId, ...pending.map((message) => message.commandId)],
          modelSelection: input.modelSelection,
          trace: activeRunTrace.runTrace,
        });
        const result = yield* commitRunStart(
          command.commandId,
          command.command,
          runId,
          input.modelSelection,
          pending.map((m) => m.messageId),
          [commandStarted, runStarted],
        );
        if (result.outcome !== undefined) {
          yield* Scope.close(activeRunTrace.runScope, Exit.void);
          return { started: result.started, outcome: result.outcome };
        }
        return yield* startTurn({
          commandId: command.commandId,
          commandStarted: result.started,
          inputMessageIds: pending.map((message) => message.messageId),
          runId,
          modelSelection: input.modelSelection,
          ...(input.maxToolCallsPerRun === undefined
            ? {}
            : { maxToolCallsPerRun: input.maxToolCallsPerRun }),
          runScope: activeRunTrace.runScope,
          runSpan: activeRunTrace.runSpan,
        });
      }),
    );
  });

  const startLeaseAcquisitionForCommand = Effect.fnUntraced(function* (
    command: DispatchCommandCandidate,
    input: SessionRunInput,
  ) {
    const work: RunSchedulingWork = { _tag: "Command", commandId: command.commandId };
    if (startHooks.length > 0) {
      const preflightRunId = yield* ids.makeRunId();
      const skippedResult = yield* withAppendGate(
        Effect.gen(function* () {
          const latest = yield* currentReduced();
          const latestInputs = runSchedulingInputMessageIds(latest, work);
          const decision = runStartPolicy({
            commandId: command.commandId,
            command: command.command,
            runId: preflightRunId,
            modelSelection: input.modelSelection,
            inputMessageIds: latestInputs,
          });
          const admitted =
            decision._tag === "StartRun"
              ? yield* admitPolicyEvents("wrapRunStart", decision.events)
              : undefined;
          const effectiveDecision: Exclude<EDARunStartDecision, { _tag: "StartRun" }> | undefined =
            decision._tag !== "StartRun"
              ? decision
              : admitted !== undefined && Result.isFailure(admitted)
                ? {
                    _tag: "CancelCommand",
                    reason: `Policy middleware rejected app event: ${admitted.failure}`,
                  }
                : undefined;
          if (effectiveDecision === undefined) {
            return undefined;
          }
          const commandStarted = yield* events.commandStarted({ commandId: command.commandId });
          const skipped = yield* skippedRunEvents(
            effectiveDecision,
            command.commandId,
            latestInputs,
          );
          const committed = yield* commitDurableEntriesWithinGate(
            [commandStarted, ...skipped].map((event) => ({ event })),
          );
          const last = committed.at(-1)!;
          const outcome =
            effectiveDecision._tag === "CompleteCommand"
              ? SessionCommandCompleted.make({ committed: last })
              : SessionCommandCancelled.make({ committed: last });
          return { started: committed[0]!, outcome } satisfies SessionCommandResult;
        }),
      );
      if (skippedResult !== undefined) {
        return skippedResult;
      }
    }
    const current = yield* currentReduced();
    const inputMessageIds = runSchedulingInputMessageIds(current, work);
    const requestId = yield* allocateLeaseRequestId(current);
    const acquiring: AcquiringLeaseState = {
      commandId: command.commandId,
      requestId,
      work,
      command: command.command,
      modelSelection: input.modelSelection,
      ...(input.maxToolCallsPerRun === undefined
        ? {}
        : { maxToolCallsPerRun: input.maxToolCallsPerRun }),
      inputMessageIds,
      ...(command.admissionTrace === undefined ? {} : { admissionTrace: command.admissionTrace }),
    };
    yield* Ref.set(acquiringLease, acquiring);
    yield* forkLeaseAcquisition(acquiring);
    return SessionNoRunnableCommand.make({ reason: "acquiring-lease" });
  });

  const reconcileAwaitingLeaseWithinControl = Effect.fnUntraced(function* (
    input: SessionRunInput,
  ): Effect.fn.Return<void> {
    if (leaseMiddleware === undefined) return;
    const current = yield* currentReduced();
    const awaiting = current.awaitingLease;
    if (awaiting === undefined) return;
    const alreadyAcquiring = yield* Ref.get(acquiringLease);
    if (alreadyAcquiring !== undefined) return;
    const commandRecord = current.commands.get(awaiting.commandId);
    if (commandRecord?.command === undefined || commandRecord.terminal !== undefined) {
      return;
    }
    if (runGrantability(current, awaiting.work)._tag !== "Grantable") {
      return;
    }
    const predecessor =
      awaiting.work._tag === "Recovery"
        ? current.runs.get(awaiting.work.interruptedRunId)
        : undefined;
    const modelSelection = normalizeModelSelection(
      predecessor?.modelSelection ?? current.modelSelection ?? input.modelSelection,
    );
    const inputMessageIds = runSchedulingInputMessageIds(current, awaiting.work);
    const acquiring: AcquiringLeaseState = {
      commandId: awaiting.commandId,
      requestId: awaiting.requestId,
      work: awaiting.work,
      command: commandRecord.command,
      modelSelection,
      ...(input.maxToolCallsPerRun === undefined
        ? {}
        : { maxToolCallsPerRun: input.maxToolCallsPerRun }),
      inputMessageIds,
      reconcilingAwaiting: true,
      ...(commandRecord.admissionTrace === undefined
        ? {}
        : { admissionTrace: commandRecord.admissionTrace }),
    };
    yield* Ref.set(acquiringLease, acquiring);
    yield* forkLeaseAcquisition(acquiring);
  });

  const reconcileAwaitingLease = Effect.fnUntraced(function* (input: SessionRunInput) {
    if (leaseMiddleware === undefined) return;
    if (yield* Ref.get(recoveringInBackground)) return;
    yield* controlGate.withPermits(1)(
      Effect.gen(function* () {
        yield* failIfFatal;
        yield* reconcileAwaitingLeaseWithinControl(input);
      }),
    );
  });

  const commitGrantedLeaseRun = Effect.fnUntraced(function* (params: {
    readonly commandId: CommandId;
    readonly requestId: LeaseRequestId;
    readonly leaseToken: LeaseToken;
    readonly work: RunSchedulingWork;
    readonly expectedSource: "acquiring" | "awaiting";
    readonly modelSelection: ModelSelectionPayload;
    readonly maxToolCallsPerRun?: NonNegativeInt;
    readonly admissionTrace?: DispatchCommandCandidate["admissionTrace"];
  }): Effect.fn.Return<EDALeaseGrantResult, SessionStateError> {
    const initial = yield* currentReduced();
    // Idempotent no-op if the run already started with this exact leaseToken (e.g. grantLease
    // raced ahead of acquire() returning Granted with the same token). NEVER release this token!
    const alreadyStartedInitial = Array.from(initial.runs.values()).some(
      (run) =>
        run.leaseToken === params.leaseToken &&
        (run.terminal === undefined || run.leaseRequestId === params.requestId),
    );
    if (alreadyStartedInitial) {
      yield* Ref.update(acquiringLease, (current) =>
        current?.requestId === params.requestId ? undefined : current,
      );
      return { _tag: "Accepted" };
    }
    const command = initial.commands.get(params.commandId);
    if (command?.command === undefined || command.terminal !== undefined) {
      return {
        _tag: "Rejected",
        reason: command?.terminal?._tag === "Cancelled" ? "cancelled" : "stale",
      };
    }
    const admitted = command.command;
    const predecessor =
      params.work._tag === "Recovery" ? initial.runs.get(params.work.interruptedRunId) : undefined;
    const runId = yield* ids.makeRunId();
    const trace = yield* startRunTrace({
      commandId: command.commandId,
      admissionTrace: params.admissionTrace ?? command.admissionTrace,
      modelSelection: params.modelSelection,
      runId,
    });
    return yield* closeRunTraceOnFailure(
      trace,
      Effect.gen(function* () {
        const started = yield* withAppendGate(
          Effect.gen(function* () {
            const current = yield* currentReduced();
            const currentAcquiring = yield* Ref.get(acquiringLease);
            const alreadyStartedCurrent = Array.from(current.runs.values()).some(
              (run) =>
                run.leaseToken === params.leaseToken &&
                (run.terminal === undefined || run.leaseRequestId === params.requestId),
            );
            if (alreadyStartedCurrent) {
              if (currentAcquiring?.requestId === params.requestId) {
                yield* Ref.set(acquiringLease, undefined);
              }
              return { _tag: "AlreadyStarted" as const };
            }
            const sourceMatches =
              params.expectedSource === "awaiting"
                ? current.awaitingLease?.commandId === params.commandId &&
                  current.awaitingLease.requestId === params.requestId
                : currentAcquiring?.commandId === params.commandId &&
                  currentAcquiring.requestId === params.requestId;
            if (!sourceMatches) {
              const liveCmd = current.commands.get(params.commandId);
              return {
                _tag: "Rejected" as const,
                reason:
                  liveCmd?.terminal?._tag === "Cancelled"
                    ? ("cancelled" as const)
                    : ("stale" as const),
              };
            }
            const revalidated = runGrantability(current, params.work);
            if (revalidated._tag !== "Grantable") {
              if (currentAcquiring?.requestId === params.requestId) {
                yield* Ref.set(acquiringLease, undefined);
              }
              return {
                _tag: "Rejected" as const,
                reason:
                  revalidated._tag === "Blocked" && revalidated.reason === "pending-control"
                    ? ("cancelled" as const)
                    : ("stale" as const),
              };
            }
            const inputMessageIds = [...revalidated.inputMessageIds];
            const syntheticMessageId =
              params.work._tag !== "Recovery" &&
              admitted._tag === "SubmitMessage" &&
              inputMessageIds.length === 0
                ? yield* ids.makeMessageId()
                : undefined;
            if (syntheticMessageId !== undefined) {
              inputMessageIds.push(syntheticMessageId);
            }
            const policy = runStartPolicy({
              commandId: command.commandId,
              command: admitted,
              runId,
              modelSelection: params.modelSelection,
              inputMessageIds,
            });
            const policyAdmitted =
              policy._tag === "StartRun"
                ? yield* admitPolicyEvents("wrapRunStart", policy.events)
                : undefined;
            const effectiveDecision:
              | Exclude<EDARunStartDecision, { _tag: "StartRun" }>
              | undefined =
              policy._tag !== "StartRun"
                ? policy
                : policyAdmitted !== undefined && Result.isFailure(policyAdmitted)
                  ? {
                      _tag: "CancelCommand",
                      reason: `Policy middleware rejected app event: ${policyAdmitted.failure}`,
                    }
                  : undefined;
            if (effectiveDecision !== undefined) {
              const skipped = yield* skippedRunEvents(
                effectiveDecision,
                command.commandId,
                inputMessageIds,
              );
              const cancelLease =
                current.awaitingLease?.requestId === params.requestId
                  ? [
                      yield* events.runLeaseCancelled({
                        commandId: command.commandId,
                        requestId: params.requestId,
                        reason: "policy-skipped",
                      }),
                    ]
                  : [];
              const liveCommand = current.commands.get(command.commandId);
              const startEvents =
                params.work._tag === "Recovery" || liveCommand?.startedSeq !== undefined
                  ? []
                  : [yield* events.commandStarted({ commandId: command.commandId })];
              if (currentAcquiring?.requestId === params.requestId) {
                yield* Ref.set(acquiringLease, undefined);
              }
              yield* commitDurableEntriesWithinGate(
                [...cancelLease, ...startEvents, ...skipped].map((event) => ({ event })),
              );
              return { _tag: "Rejected" as const, reason: "cancelled" as const };
            }
            const batch: Array<DurableEventEnvelope> = [];
            let commandStarted: CommittedDurableEvent | undefined;
            if (params.work._tag === "Recovery") {
              if (command.startedSeq === undefined || predecessor === undefined) {
                return yield* Effect.die(
                  new Error("Recovery lease grant requires its started command and predecessor"),
                );
              }
              [commandStarted] = yield* store.loadCommittedEventsBySeq([command.startedSeq]);
              if (commandStarted?.event.type !== "CommandStarted") {
                return yield* Effect.die(
                  new Error("Recovery lease grant is missing CommandStarted"),
                );
              }
            } else {
              batch.push(yield* events.commandStarted({ commandId: command.commandId }));
              if (admitted._tag === "SubmitMessage" && syntheticMessageId !== undefined) {
                batch.push(
                  yield* events.userMessageCommitted({
                    commandId: command.commandId,
                    messageId: syntheticMessageId,
                    content: admitted.content,
                  }),
                );
              }
            }
            const commandIds = predecessor?.commandIds ?? [
              command.commandId,
              ...(admitted._tag === "ResumePendingMessages"
                ? inputMessageIds.flatMap((messageId) => {
                    const message = current.messages.get(messageId);
                    return message?._tag === "User" || message?._tag === "Steering"
                      ? [message.commandId]
                      : [];
                  })
                : []),
            ];
            batch.push(
              yield* events.runStarted({
                runId,
                commandIds,
                modelSelection: params.modelSelection,
                trace: trace.runTrace,
                leaseToken: params.leaseToken,
                leaseRequestId: params.requestId,
              }),
            );
            if (params.work._tag === "Recovery") {
              batch.push(
                yield* events.recoveryCompleted({
                  trigger: "runtime-restart",
                  continuation: {
                    commandId: command.commandId,
                    interruptedRunId: params.work.interruptedRunId,
                    replacementRunId: runId,
                  },
                }),
              );
            }
            if (policyAdmitted !== undefined && Result.isSuccess(policyAdmitted)) {
              batch.push(...policyAdmitted.success);
            }
            if (currentAcquiring?.requestId === params.requestId) {
              yield* Ref.set(acquiringLease, undefined);
            }
            const committed = yield* commitDurableEntriesWithinGate(
              batch.map((event) => ({ event })),
            );
            commandStarted ??= committed[0];
            if (commandStarted === undefined) {
              return yield* Effect.die(new Error("Granted lease run must have CommandStarted"));
            }
            return {
              _tag: "Accepted" as const,
              commandStarted,
              inputMessageIds,
            };
          }),
        );
        if (started._tag === "AlreadyStarted") {
          yield* Scope.close(trace.runScope, Exit.void);
          return { _tag: "Accepted" as const };
        }
        if (started._tag === "Rejected") {
          yield* Scope.close(trace.runScope, Exit.void);
          return started;
        }
        yield* startTurn({
          commandId: command.commandId,
          commandStarted: started.commandStarted,
          inputMessageIds: started.inputMessageIds,
          runId,
          modelSelection: params.modelSelection,
          ...(params.maxToolCallsPerRun === undefined
            ? {}
            : { maxToolCallsPerRun: params.maxToolCallsPerRun }),
          runScope: trace.runScope,
          runSpan: trace.runSpan,
        });
        return { _tag: "Accepted" as const };
      }),
    );
  });

  const forkLeaseAcquisition = (initialAcquiring: AcquiringLeaseState) =>
    keepAlive
      .withActiveWork(
        `lease-acquire:${initialAcquiring.requestId}`,
        Effect.gen(function* () {
          const lease = leaseMiddleware;
          if (lease === undefined) return;
          const rawAcquireTimeoutMs = lease.acquireTimeoutMs ?? defaultLeaseAcquireTimeoutMs;
          const staleBackoffMs = lease.staleBackoffMs ?? defaultLeaseStaleBackoffMs;
          let acquiring = initialAcquiring;
          let staleAttempt = 0;

          while (true) {
            const snap = yield* currentData();
            const stillTracking = yield* Ref.get(acquiringLease);
            if (
              stillTracking?.requestId !== acquiring.requestId ||
              stillTracking.commandId !== acquiring.commandId
            ) {
              return;
            }
            if (
              acquiring.reconcilingAwaiting &&
              snap.reduced.awaitingLease?.requestId !== acquiring.requestId
            ) {
              yield* Ref.update(acquiringLease, (current) =>
                current?.requestId === acquiring.requestId ? undefined : current,
              );
              return;
            }
            const acquireContext: EDALeaseAcquireContext = {
              sessionId: sessionContext.sessionId,
              commandId: acquiring.commandId,
              command: acquiring.command,
              requestId: acquiring.requestId,
              work: acquiring.work,
              modelSelection: acquiring.modelSelection,
              inputMessageIds: acquiring.inputMessageIds,
              state: snap.reduced,
              reducerStates: snap.reducerStates,
              registry,
            };
            const acquireRetrySchedule = Schedule.jittered(
              Schedule.exponential(Duration.millis(100)),
            ).pipe(Schedule.while(({ attempt }) => attempt <= 2));
            const acquireAttempt = Number.isFinite(rawAcquireTimeoutMs)
              ? Effect.suspend(() => lease.acquire(acquireContext)).pipe(
                  Effect.timeoutOrElse({
                    duration: Duration.millis(Math.max(1, rawAcquireTimeoutMs)),
                    orElse: () =>
                      Effect.fail(
                        new EDALeaseError({
                          message: `Lease acquire timed out after ${Math.max(1, rawAcquireTimeoutMs)}ms`,
                        }),
                      ),
                  }),
                )
              : Effect.suspend(() => lease.acquire(acquireContext));
            const acquireResult = yield* Effect.result(
              acquireAttempt.pipe(
                Effect.retry({
                  schedule: acquireRetrySchedule,
                  while: (error) => error._tag === "EDALeaseError",
                }),
              ),
            );

            if (Result.isFailure(acquireResult)) {
              const error = acquireResult.failure;
              const committedRetryWait = yield* withAppendGate(
                Effect.gen(function* () {
                  const stillAcquiring = yield* Ref.get(acquiringLease);
                  const current = yield* currentReduced();
                  const alreadyStarted = Array.from(current.runs.values()).some(
                    (run) => run.leaseRequestId === acquiring.requestId,
                  );
                  if (alreadyStarted) {
                    if (stillAcquiring?.requestId === acquiring.requestId) {
                      yield* Ref.set(acquiringLease, undefined);
                    }
                    return false;
                  }
                  const awaitingMatches =
                    !acquiring.reconcilingAwaiting ||
                    (current.awaitingLease?.requestId === acquiring.requestId &&
                      current.awaitingLease.commandId === acquiring.commandId);
                  if (
                    stillAcquiring?.requestId !== acquiring.requestId ||
                    stillAcquiring.commandId !== acquiring.commandId ||
                    !awaitingMatches ||
                    runGrantability(current, acquiring.work)._tag !== "Grantable"
                  ) {
                    if (stillAcquiring?.requestId === acquiring.requestId) {
                      yield* Ref.set(acquiringLease, undefined);
                    }
                    return false;
                  }
                  yield* Ref.set(acquiringLease, undefined);
                  if (
                    current.awaitingLease?.requestId !== acquiring.requestId ||
                    current.awaitingLease.reason !== "lease-acquire-retry"
                  ) {
                    const awaited = yield* events.runLeaseAwaited({
                      commandId: acquiring.commandId,
                      requestId: acquiring.requestId,
                      work: acquiring.work,
                      reason: "lease-acquire-retry",
                      details: { message: error.message },
                    });
                    yield* commitDurableEntriesWithinGate([{ event: awaited }]);
                  }
                  return true;
                }),
              );
              if (committedRetryWait) {
                yield* Ref.set(leaseRetryWakeupPending, true);
                yield* reconcileSchedulingWakeup();
              }
              yield* wakeAfterCommandAdmission();
              return;
            }

            const result = acquireResult.success;

            if (result._tag === "Stale") {
              const delayMs =
                staleAttempt < staleBackoffMs.length ? staleBackoffMs[staleAttempt] : undefined;
              const staleOutcome = yield* withAppendGate(
                Effect.gen(function* () {
                  const stillAcquiring = yield* Ref.get(acquiringLease);
                  const current = yield* currentReduced();
                  const alreadyStarted = Array.from(current.runs.values()).some(
                    (run) => run.leaseRequestId === acquiring.requestId,
                  );
                  if (alreadyStarted) {
                    if (stillAcquiring?.requestId === acquiring.requestId) {
                      yield* Ref.set(acquiringLease, undefined);
                    }
                    return { _tag: "Done" as const };
                  }
                  const awaitingMatches =
                    !acquiring.reconcilingAwaiting ||
                    (current.awaitingLease?.requestId === acquiring.requestId &&
                      current.awaitingLease.commandId === acquiring.commandId);
                  if (
                    stillAcquiring?.requestId !== acquiring.requestId ||
                    stillAcquiring.commandId !== acquiring.commandId ||
                    !awaitingMatches ||
                    runGrantability(current, acquiring.work)._tag !== "Grantable"
                  ) {
                    if (stillAcquiring?.requestId === acquiring.requestId) {
                      yield* Ref.set(acquiringLease, undefined);
                    }
                    return { _tag: "Done" as const };
                  }
                  const nextRequestId = yield* allocateLeaseRequestId(current);
                  if (acquiring.reconcilingAwaiting) {
                    const nextReason =
                      delayMs === undefined
                        ? "lease-acquire-retry"
                        : current.awaitingLease?.reason === "lease-acquire-retry"
                          ? undefined
                          : current.awaitingLease?.reason;
                    yield* commitDurableEntriesWithinGate([
                      {
                        event: yield* events.runLeaseCancelled({
                          commandId: acquiring.commandId,
                          requestId: acquiring.requestId,
                          reason: "stale",
                        }),
                      },
                      {
                        event: yield* events.runLeaseAwaited({
                          commandId: acquiring.commandId,
                          requestId: nextRequestId,
                          work: acquiring.work,
                          ...(nextReason === undefined ? {} : { reason: nextReason }),
                          ...(delayMs === undefined ? { details: { reason: "stale" } } : {}),
                        }),
                      },
                    ]);
                    if (delayMs !== undefined) {
                      const nextAcquiring: AcquiringLeaseState = {
                        ...acquiring,
                        requestId: nextRequestId,
                      };
                      yield* Ref.set(acquiringLease, nextAcquiring);
                      return { _tag: "Retry" as const, nextAcquiring, delayMs };
                    }
                    yield* Ref.set(acquiringLease, undefined);
                    return { _tag: "ScheduleRetryWakeup" as const };
                  }
                  if (delayMs !== undefined) {
                    const nextAcquiring: AcquiringLeaseState = {
                      ...acquiring,
                      requestId: nextRequestId,
                    };
                    yield* Ref.set(acquiringLease, nextAcquiring);
                    return { _tag: "Retry" as const, nextAcquiring, delayMs };
                  }
                  yield* Ref.set(acquiringLease, undefined);
                  yield* commitDurableEntriesWithinGate([
                    {
                      event: yield* events.runLeaseAwaited({
                        commandId: acquiring.commandId,
                        requestId: nextRequestId,
                        work: acquiring.work,
                        reason: "lease-acquire-retry",
                        details: { reason: "stale" },
                      }),
                    },
                  ]);
                  return { _tag: "ScheduleRetryWakeup" as const };
                }),
              );
              if (staleOutcome._tag === "Retry") {
                yield* Effect.sleep(Duration.millis(staleOutcome.delayMs));
                acquiring = staleOutcome.nextAcquiring;
                staleAttempt += 1;
                continue;
              }
              if (staleOutcome._tag === "ScheduleRetryWakeup") {
                yield* Ref.set(leaseRetryWakeupPending, true);
                yield* reconcileSchedulingWakeup();
              }
              yield* wakeAfterCommandAdmission();
              return;
            }

            if (result._tag === "Wait") {
              const outcome = yield* withAppendGate(
                Effect.gen(function* () {
                  const stillAcquiring = yield* Ref.get(acquiringLease);
                  const current = yield* currentReduced();
                  const alreadyStarted = Array.from(current.runs.values()).some(
                    (run) => run.leaseRequestId === acquiring.requestId,
                  );
                  if (alreadyStarted) {
                    if (stillAcquiring?.requestId === acquiring.requestId) {
                      yield* Ref.set(acquiringLease, undefined);
                    }
                    return "already-started" as const;
                  }
                  if (acquiring.reconcilingAwaiting) {
                    if (
                      current.awaitingLease?.requestId !== acquiring.requestId ||
                      current.awaitingLease.commandId !== acquiring.commandId ||
                      runGrantability(current, acquiring.work)._tag !== "Grantable"
                    ) {
                      if (stillAcquiring?.requestId === acquiring.requestId) {
                        yield* Ref.set(acquiringLease, undefined);
                      }
                      return "cas-failed" as const;
                    }
                    if (stillAcquiring?.requestId === acquiring.requestId) {
                      yield* Ref.set(acquiringLease, undefined);
                    }
                    if (current.awaitingLease.reason === "lease-acquire-retry") {
                      const awaited = yield* events.runLeaseAwaited({
                        commandId: acquiring.commandId,
                        requestId: acquiring.requestId,
                        work: acquiring.work,
                        ...(result.reason === undefined ? {} : { reason: result.reason }),
                        ...(result.details !== undefined
                          ? { details: result.details }
                          : result.position === undefined
                            ? {}
                            : { details: { position: result.position } }),
                      });
                      yield* commitDurableEntriesWithinGate([{ event: awaited }]);
                    }
                    return "awaited" as const;
                  }
                  if (
                    stillAcquiring?.requestId !== acquiring.requestId ||
                    stillAcquiring.commandId !== acquiring.commandId ||
                    runGrantability(current, acquiring.work)._tag !== "Grantable"
                  ) {
                    if (stillAcquiring?.requestId === acquiring.requestId) {
                      yield* Ref.set(acquiringLease, undefined);
                    }
                    return "cas-failed" as const;
                  }
                  yield* Ref.set(acquiringLease, undefined);
                  const awaited = yield* events.runLeaseAwaited({
                    commandId: acquiring.commandId,
                    requestId: acquiring.requestId,
                    work: acquiring.work,
                    ...(result.reason === undefined ? {} : { reason: result.reason }),
                    ...(result.details !== undefined
                      ? { details: result.details }
                      : result.position === undefined
                        ? {}
                        : { details: { position: result.position } }),
                  });
                  yield* commitDurableEntriesWithinGate([{ event: awaited }]);
                  return "awaited" as const;
                }),
              );
              if (outcome === "cas-failed") {
                yield* cancelWaiterBestEffort({
                  sessionId: sessionContext.sessionId,
                  requestId: acquiring.requestId,
                  commandId: acquiring.commandId,
                });
              } else if (outcome === "awaited") {
                const hadRetryWakeup = yield* Ref.getAndSet(leaseRetryWakeupPending, false);
                if (hadRetryWakeup) yield* reconcileSchedulingWakeup();
              }
              yield* wakeAfterCommandAdmission();
              return;
            }

            // Fast path: Granted -> CAS revalidate and start turn inside controlGate + withAppendGate!
            const grantOutcome = yield* controlGate.withPermits(1)(
              commitGrantedLeaseRun({
                commandId: acquiring.commandId,
                requestId: acquiring.requestId,
                leaseToken: result.leaseToken,
                work: acquiring.work,
                expectedSource: acquiring.reconcilingAwaiting ? "awaiting" : "acquiring",
                modelSelection: acquiring.modelSelection,
                ...(acquiring.maxToolCallsPerRun === undefined
                  ? {}
                  : { maxToolCallsPerRun: acquiring.maxToolCallsPerRun }),
                ...(acquiring.admissionTrace === undefined
                  ? {}
                  : { admissionTrace: acquiring.admissionTrace }),
              }),
            );
            if (grantOutcome._tag === "Accepted") {
              const hadRetryWakeup = yield* Ref.getAndSet(leaseRetryWakeupPending, false);
              if (hadRetryWakeup) yield* reconcileSchedulingWakeup();
            } else {
              yield* releaseLeaseBestEffort({
                sessionId: sessionContext.sessionId,
                leaseToken: result.leaseToken,
                commandId: acquiring.commandId,
                reason: "cas-aborted",
              });
            }
            yield* wakeAfterCommandAdmission();
            return;
          }
        }),
      )
      .pipe(
        Effect.catchCause((cause) =>
          Effect.gen(function* () {
            yield* Ref.update(acquiringLease, (current) =>
              current?.commandId === initialAcquiring.commandId ? undefined : current,
            );
            yield* markFatalIfDurable(cause);
            yield* Effect.logError("Lease acquisition worker failed", {
              requestId: initialAcquiring.requestId,
              commandId: initialAcquiring.commandId,
              cause: Cause.pretty(cause),
            });
          }),
        ),
        Effect.forkIn(runtimeScope),
        Effect.asVoid,
      );

  const grantLease = Effect.fn("agent.lease.grant")(function* (
    grant: EDALeaseGrantInput,
    input: SessionRunInput,
  ): Effect.fn.Return<EDALeaseGrantResult, SessionStateError> {
    if (grant.sessionId !== sessionContext.sessionId) {
      return { _tag: "Rejected", reason: "stale" };
    }
    const outcome = yield* controlGate.withPermits(1)(
      keepAlive
        .withActiveWork(
          "lease-grant",
          Effect.gen(function* () {
            yield* failIfFatal;
            const initial = yield* currentReduced();
            // Idempotent duplicate delivery for an already-active run holding this exact leaseToken.
            const alreadyActive = Array.from(initial.runs.values()).some(
              (run) => run.terminal === undefined && run.leaseToken === grant.leaseToken,
            );
            if (alreadyActive) {
              return { _tag: "Accepted" as const, releaseReason: undefined };
            }
            if (
              grant.expiresAtMs !== undefined &&
              (yield* Clock.currentTimeMillis) >= grant.expiresAtMs
            ) {
              return {
                _tag: "Rejected" as const,
                reason: "expired" as const,
                releaseReason: "expired-grant",
              };
            }
            const acquiring = yield* Ref.get(acquiringLease);
            const matchedAwaiting =
              initial.awaitingLease !== undefined &&
              initial.awaitingLease.commandId === grant.commandId &&
              initial.awaitingLease.requestId === grant.requestId
                ? initial.awaitingLease
                : undefined;
            const matchedAcquiring =
              acquiring !== undefined &&
              acquiring.commandId === grant.commandId &&
              acquiring.requestId === grant.requestId
                ? acquiring
                : undefined;
            if (matchedAwaiting === undefined && matchedAcquiring === undefined) {
              const cmd = initial.commands.get(grant.commandId);
              return {
                _tag: "Rejected" as const,
                reason:
                  cmd?.terminal?._tag === "Cancelled" ? ("cancelled" as const) : ("stale" as const),
                releaseReason: "stale-unblock",
              };
            }
            const work = matchedAwaiting?.work ?? matchedAcquiring!.work;
            const predecessor =
              work._tag === "Recovery" ? initial.runs.get(work.interruptedRunId) : undefined;
            const modelSelection = normalizeModelSelection(
              matchedAcquiring?.modelSelection ??
                predecessor?.modelSelection ??
                initial.modelSelection ??
                input.modelSelection,
            );
            const committed = yield* commitGrantedLeaseRun({
              commandId: grant.commandId,
              requestId: grant.requestId,
              leaseToken: grant.leaseToken,
              work,
              expectedSource: matchedAwaiting !== undefined ? "awaiting" : "acquiring",
              modelSelection,
              ...(matchedAcquiring?.maxToolCallsPerRun !== undefined
                ? { maxToolCallsPerRun: matchedAcquiring.maxToolCallsPerRun }
                : input.maxToolCallsPerRun === undefined
                  ? {}
                  : { maxToolCallsPerRun: input.maxToolCallsPerRun }),
              ...(matchedAcquiring?.admissionTrace === undefined
                ? {}
                : { admissionTrace: matchedAcquiring.admissionTrace }),
            });
            if (committed._tag === "Accepted") {
              const hadRetryWakeup = yield* Ref.getAndSet(leaseRetryWakeupPending, false);
              if (hadRetryWakeup) yield* reconcileSchedulingWakeup();
              yield* wakeAfterCommandAdmission();
              return { _tag: "Accepted" as const, releaseReason: undefined };
            }
            if ((yield* currentReduced()).awaitingLease === undefined) {
              const hadRetryWakeup = yield* Ref.getAndSet(leaseRetryWakeupPending, false);
              if (hadRetryWakeup) yield* reconcileSchedulingWakeup();
              yield* wakeAfterCommandAdmission();
            }
            return {
              _tag: "Rejected" as const,
              reason: committed.reason,
              releaseReason: "stale-unblock",
            };
          }),
        )
        .pipe(
          Effect.catchCause((cause) =>
            Effect.gen(function* () {
              yield* markFatalIfDurable(cause);
              return yield* Effect.failCause(cause);
            }),
          ),
        ),
    );
    if (outcome._tag === "Rejected") {
      yield* releaseLeaseBestEffort({
        sessionId: sessionContext.sessionId,
        leaseToken: grant.leaseToken,
        commandId: grant.commandId,
        reason: outcome.releaseReason,
      });
      return { _tag: "Rejected", reason: outcome.reason };
    }
    return { _tag: "Accepted" };
  });

  const interruptLeaseCommand = Effect.fnUntraced(function* (
    control: DispatchCommandCandidate,
    target:
      | {
          readonly kind: "acquiring";
          readonly state: AcquiringLeaseState;
        }
      | {
          readonly kind: "awaiting";
          readonly awaiting: NonNullable<ReducedState["awaitingLease"]>;
          readonly acquiring?: AcquiringLeaseState;
        },
    reason: "stopped" | "interrupted",
  ) {
    const current = yield* currentReduced();
    const isStop = control.command._tag === "StopTurn";
    const ownerCommandId =
      target.kind === "acquiring" ? target.state.commandId : target.awaiting.commandId;
    const ownerWork = target.kind === "acquiring" ? target.state.work : target.awaiting.work;
    const ownerMessageIds = runSchedulingInputMessageIds(current, ownerWork);
    const ownerMessageSet = new Set(ownerMessageIds);
    const otherPendingMessageIds = [
      ...current.commandQueues.pendingQueue,
      ...current.commandQueues.pendingSteers,
    ]
      .filter(
        (message) =>
          message.commandId !== control.commandId && !ownerMessageSet.has(message.messageId),
      )
      .map((message) => message.messageId);

    const batch: Array<DurableEventEnvelope> = [];
    if (isStop) batch.push(yield* events.commandStarted({ commandId: control.commandId }));
    if (target.kind === "awaiting") {
      batch.push(
        yield* events.runLeaseCancelled({
          commandId: target.awaiting.commandId,
          requestId: target.awaiting.requestId,
          reason,
        }),
      );
    }
    for (const messageId of ownerMessageIds) {
      batch.push(
        yield* events.userMessageCancelled({
          commandId: control.commandId,
          messageId,
          reason: "user-cancel",
        }),
      );
    }
    const [firstOther, ...restOther] = otherPendingMessageIds;
    if (firstOther !== undefined) {
      batch.push(
        yield* events.pendingMessagesPaused({
          leaseRequestId:
            target.kind === "acquiring" ? target.state.requestId : target.awaiting.requestId,
          interruptionCommandId: control.commandId,
          messageIds: [firstOther, ...restOther],
          reason: "user-interrupted",
        }),
      );
    }
    batch.push(yield* events.commandCancelled({ commandId: ownerCommandId, reason }));
    if (isStop) batch.push(yield* events.commandCompleted({ commandId: control.commandId }));

    if (target.kind === "acquiring" || target.acquiring !== undefined) {
      yield* Ref.set(acquiringLease, undefined);
    }
    const committed = yield* appendDurableBatch(batch);
    if (target.kind === "awaiting") {
      const hadRetryWakeup = yield* Ref.getAndSet(leaseRetryWakeupPending, false);
      if (hadRetryWakeup) yield* reconcileSchedulingWakeup();
      yield* cancelWaiterBestEffort({
        sessionId: sessionContext.sessionId,
        requestId: target.awaiting.requestId,
        commandId: target.awaiting.commandId,
      }).pipe(Effect.forkIn(runtimeScope));
    }
    return committed;
  });

  /**
   * Retire the current reservation when no grant can ever satisfy it, and cancel its owner, so the
   * next-run slot it holds is freed. Histories written before 0.2.2 can hold such a reservation,
   * and a queued message that clears the paused queue cancels its inputs at admission, outside the
   * cancellation plan. Drain and grant both call this, so the next wake heals either. It decides
   * under the append gate from the reservation it finds there, so repeated or concurrent calls
   * append one invalidation, and a `Blocked` reservation is left to clear.
   */
  const retireIneligibleRequest = Effect.fnUntraced(function* () {
    if ((yield* currentReduced()).runSchedulingRequest === undefined) return false;
    const retired = yield* withAppendGate(
      Effect.gen(function* () {
        const current = yield* currentReduced();
        const request = current.runSchedulingRequest;
        if (request === undefined) return undefined;
        const grantability = runGrantability(current, request.work);
        if (grantability._tag !== "Ineligible") return undefined;
        const owner = current.commands.get(request.work.commandId);
        const batch = [
          yield* events.runSchedulingInvalidated({
            requestId: request.requestId,
            reason: "ineligible",
          }),
          ...(owner?.command === undefined || owner.terminal !== undefined
            ? []
            : [
                yield* events.commandCancelled({
                  commandId: owner.commandId,
                  reason: "run request ineligible",
                }),
              ]),
        ];
        yield* commitDurableEntriesWithinGate(batch.map((event) => ({ event })));
        return { requestId: request.requestId, reason: grantability.reason };
      }),
    );
    if (retired === undefined) return false;
    yield* Effect.logWarning("Retired a run reservation no grant can satisfy", retired);
    yield* reconcileSchedulingWakeup();
    return true;
  });

  const grantRun = Effect.fn("agent.run.grant")(function* (
    grant: GrantRunCommand,
    input: SessionRunInput,
  ): Effect.fn.Return<RunGrantResult, SessionStateError> {
    yield* annotateEdaSpan({
      "eda.session.id": sessionContext.sessionId,
      "eda.run_request.id": grant.requestId,
    });
    return yield* controlGate.withPermits(1)(
      keepAlive
        .withActiveWork(
          "run-authorization-grant",
          Effect.gen(function* () {
            yield* failIfFatal;
            const initial = yield* currentReduced();
            const request = initial.runSchedulingRequest;
            if (request?.requestId !== grant.requestId) return { _tag: "Stale" } as const;
            const grantability = runGrantability(initial, request.work);
            if (grantability._tag === "Ineligible") {
              if (yield* retireIneligibleRequest()) yield* wakeAfterCommandAdmission();
              return { _tag: "Stale" } as const;
            }
            if (grantability._tag === "Blocked") return { _tag: "Stale" } as const;
            const command = initial.commands.get(request.work.commandId);
            if (command?.command === undefined) return { _tag: "Stale" } as const;
            const admitted = command.command;
            const predecessor =
              request.work._tag === "Recovery"
                ? initial.runs.get(request.work.interruptedRunId)
                : undefined;
            const modelSelection = normalizeModelSelection(
              predecessor?.modelSelection ?? initial.modelSelection ?? input.modelSelection,
            );
            const runId = yield* ids.makeRunId();
            const trace = yield* startRunTrace({
              commandId: command.commandId,
              admissionTrace: command.admissionTrace,
              modelSelection,
              runId,
            });
            return yield* closeRunTraceOnFailure(
              trace,
              Effect.gen(function* () {
                // Ingress may commit while spans/IDs are prepared. Revalidate under the append gate.
                const started = yield* withAppendGate(
                  Effect.gen(function* () {
                    const current = yield* currentReduced();
                    const revalidated =
                      current.runSchedulingRequest?.requestId === grant.requestId
                        ? runGrantability(current, request.work)
                        : undefined;
                    if (revalidated?._tag !== "Grantable") return undefined;
                    const inputMessageIds = [...revalidated.inputMessageIds];
                    const syntheticMessageId =
                      request.work._tag !== "Recovery" &&
                      admitted._tag === "SubmitMessage" &&
                      inputMessageIds.length === 0
                        ? yield* ids.makeMessageId()
                        : undefined;
                    if (syntheticMessageId !== undefined) {
                      inputMessageIds.push(syntheticMessageId);
                    }
                    const policy = runStartPolicy({
                      commandId: command.commandId,
                      command: admitted,
                      runId,
                      modelSelection,
                      inputMessageIds,
                    });
                    const policyAdmitted =
                      policy._tag === "StartRun"
                        ? yield* admitPolicyEvents("wrapRunStart", policy.events)
                        : undefined;
                    if (policy._tag !== "StartRun" || Result.isFailure(policyAdmitted!)) {
                      const effectiveDecision: Exclude<EDARunStartDecision, { _tag: "StartRun" }> =
                        policy._tag !== "StartRun"
                          ? policy
                          : {
                              _tag: "CancelCommand",
                              reason: `Policy middleware rejected app event: ${(policyAdmitted as Result.Failure<ReadonlyArray<AdmittedAppEvent>, string>).failure}`,
                            };
                      const skipped = yield* skippedRunEvents(
                        effectiveDecision,
                        command.commandId,
                        inputMessageIds,
                      );
                      const invalidated = yield* events.runSchedulingInvalidated({
                        requestId: grant.requestId,
                        reason: "ineligible",
                      });
                      yield* commitDurableEntriesWithinGate(
                        [invalidated, ...skipped].map((event) => ({ event })),
                      );
                      return undefined;
                    }
                    const batch: Array<DurableEventEnvelope> = [];
                    let commandStarted: CommittedDurableEvent | undefined;
                    if (request.work._tag === "Recovery") {
                      if (command.startedSeq === undefined || predecessor === undefined) {
                        return yield* Effect.die(
                          new Error(
                            "Recovery authorization requires its started command and predecessor",
                          ),
                        );
                      }
                      [commandStarted] = yield* store.loadCommittedEventsBySeq([
                        command.startedSeq,
                      ]);
                      if (commandStarted?.event.type !== "CommandStarted") {
                        return yield* Effect.die(
                          new Error("Recovery authorization is missing CommandStarted"),
                        );
                      }
                    } else {
                      batch.push(yield* events.commandStarted({ commandId: command.commandId }));
                      if (admitted._tag === "SubmitMessage" && syntheticMessageId !== undefined) {
                        batch.push(
                          yield* events.userMessageCommitted({
                            commandId: command.commandId,
                            messageId: syntheticMessageId,
                            content: admitted.content,
                          }),
                        );
                      }
                    }
                    batch.push(
                      yield* events.runSchedulingGranted({ requestId: request.requestId, runId }),
                    );
                    const commandIds = predecessor?.commandIds ?? [
                      command.commandId,
                      ...(admitted._tag === "ResumePendingMessages"
                        ? inputMessageIds.flatMap((messageId) => {
                            const message = current.messages.get(messageId);
                            return message?._tag === "User" || message?._tag === "Steering"
                              ? [message.commandId]
                              : [];
                          })
                        : []),
                    ];
                    batch.push(
                      yield* events.runStarted({
                        runId,
                        commandIds,
                        modelSelection,
                        trace: trace.runTrace,
                      }),
                    );
                    if (request.work._tag === "Recovery") {
                      batch.push(
                        yield* events.recoveryCompleted({
                          trigger: "runtime-restart",
                          continuation: {
                            commandId: command.commandId,
                            interruptedRunId: request.work.interruptedRunId,
                            replacementRunId: runId,
                          },
                        }),
                      );
                    }
                    if (policyAdmitted !== undefined && Result.isSuccess(policyAdmitted)) {
                      batch.push(...policyAdmitted.success);
                    }
                    const committed = yield* commitDurableEntriesWithinGate(
                      batch.map((event) => ({ event })),
                    );
                    commandStarted ??= committed[0];
                    if (commandStarted === undefined)
                      return yield* Effect.die(new Error("Granted run must have CommandStarted"));
                    return { commandStarted, inputMessageIds };
                  }),
                );
                if (started === undefined) {
                  yield* reconcileSchedulingWakeup();
                  yield* wakeAfterCommandAdmission();
                  yield* Scope.close(trace.runScope, Exit.void);
                  return { _tag: "Stale" } as const;
                }
                yield* reconcileSchedulingWakeup();
                yield* startTurn({
                  commandId: command.commandId,
                  commandStarted: started.commandStarted,
                  inputMessageIds: started.inputMessageIds,
                  runId,
                  modelSelection,
                  ...(input.maxToolCallsPerRun === undefined
                    ? {}
                    : { maxToolCallsPerRun: input.maxToolCallsPerRun }),
                  runScope: trace.runScope,
                  runSpan: trace.runSpan,
                });
                yield* wakeAfterCommandAdmission();
                return { _tag: "Granted", runId } as const;
              }),
            );
          }),
        )
        .pipe(
          Effect.catchCause((cause) =>
            Effect.gen(function* () {
              yield* markFatalIfDurable(cause);
              return yield* Effect.failCause(cause);
            }),
          ),
        ),
    );
  });

  const processInactiveStopCommand = Effect.fn(function* (command: DispatchCommandCandidate) {
    const commandId = command.commandId;
    const guarded = yield* startedBoundaryGuard({
      start: events.commandStarted({ commandId }),
      body: (started) =>
        Effect.gen(function* () {
          const outcome = yield* cancelCommand(commandId, "no active turn");
          return { started, outcome } satisfies SessionCommandResult;
        }),
      onFailure: (error) => events.commandFailed({ commandId, error }),
      onInterrupt: events.commandCancelled({ commandId, reason: "interrupted" }),
    });
    return guarded.value;
  });

  const inspectExecutionState = () =>
    Effect.gen(function* () {
      const current = yield* Ref.get(executionState);
      if (current._tag === "Idle") {
        return undefined;
      }
      if (current._tag === "Completed") {
        return {
          _tag: "CompletedTurn",
          active: current,
          turn: current.turn,
        } satisfies ExecutionInspection;
      }

      const exit = current.fiber.pollUnsafe();
      if (exit === undefined) {
        return { _tag: "RunningTurn", active: current } satisfies ExecutionInspection;
      }

      yield* Scope.close(current.turnScope, exit);
      if (Exit.isFailure(exit)) {
        yield* Ref.set(executionState, { _tag: "Idle" });
        if (hasEDASessionStoreError(exit.cause)) {
          yield* Scope.close(current.runScope, exit);
          return yield* Effect.failCause(exit.cause);
        }
        if (Cause.hasInterruptsOnly(exit.cause)) {
          yield* failInterruptedTurnIfOpen(current, "interrupted");
          const outcome = yield* interruptRunAndCommand(current, "interrupted");
          yield* Scope.close(current.runScope, exit);
          return {
            _tag: "FailedTurn",
            result: { started: current.commandStarted, outcome } satisfies SessionCommandResult,
          } satisfies ExecutionInspection;
        }
        const outcome = yield* failRunAndCommandWithError(
          current.commandId,
          current.runId,
          failurePayloadFromCause(exit.cause),
        );
        yield* Scope.close(current.runScope, exit);
        return {
          _tag: "FailedTurn",
          result: { started: current.commandStarted, outcome } satisfies SessionCommandResult,
        } satisfies ExecutionInspection;
      }
      const completed: CompletedExecution = {
        _tag: "Completed",
        commandId: current.commandId,
        commandStarted: current.commandStarted,
        runId: current.runId,
        turnId: current.turnId,
        modelSelection: current.modelSelection,
        ...(current.maxToolCallsPerRun === undefined
          ? {}
          : { maxToolCallsPerRun: current.maxToolCallsPerRun }),
        runScope: current.runScope,
        runSpan: current.runSpan,
        turn: exit.value,
      };
      yield* Ref.set(executionState, completed);
      return {
        _tag: "CompletedTurn",
        active: completed,
        turn: exit.value,
      } satisfies ExecutionInspection;
    });

  /**
   * Before failing what the dead runtime left open, re-invoke each started tool call whose tool
   * declares `ToolRecovery: "reinvoke"` and still has attempts left. Each commits its next start
   * before running, so a runtime that dies again mid-reinvocation spends that attempt. Calls that
   * finish here are terminal by the time recovery plans its batch; the rest are failed as before.
   */
  const plannedReinvocations = Effect.fnUntraced(function* (reduced: ReducedState) {
    const plan = planSessionRecovery(reduced, undefined, recoveryPolicyOptions);
    const exhaustedRunId = plan.exhaustion?.run.runId;
    const calls: Array<{
      readonly seq: SequenceNumber;
      readonly resume: {
        readonly attempt: number;
        readonly firstStartedAtMs: number;
        readonly firstStartedSeq: SequenceNumber;
      };
    }> = [];
    for (const tool of plan.openToolCalls) {
      const decision = tool.decision;
      if (decision?._tag !== "Created" || decision.providerExecuted) continue;
      if (exhaustedRunId !== undefined && decision.runId === exhaustedRunId) continue;
      if (tool.startedSeq === undefined || tool.startedAtMs === undefined) continue;
      const attempt = (tool.attempt ?? 1) + 1;
      if (attempt > maxToolCallAttempts) continue;
      if ((yield* turnRunner.toolRecoveryPolicy(decision.toolName)) !== "reinvoke") continue;
      calls.push({
        seq: decision.seq,
        resume: {
          attempt,
          firstStartedAtMs: tool.startedAtMs,
          firstStartedSeq: tool.startedSeq,
        },
      });
    }
    return calls;
  });

  const resumeInterruptedToolCalls = Effect.fnUntraced(function* (
    calls: Effect.Success<ReturnType<typeof plannedReinvocations>>,
  ) {
    yield* annotateEdaSpan({ "eda.recovery.reinvoked_tool_calls": calls.length });
    if (calls.length === 0) return;
    const created = yield* store.loadCommittedEventsBySeq(calls.map((call) => call.seq));
    yield* turnRunner
      .resumeToolCalls({
        calls: calls.flatMap((call) => {
          const event = created.find((entry) => entry.position.seq === call.seq);
          return event === undefined ? [] : [{ created: event, resume: call.resume }];
        }),
        eventSink: sessionApi,
      })
      .pipe(Effect.catchTag("ToolExecutionEventNotCreated", (error) => Effect.die(error)));
  });

  const recoverSession = Effect.fnUntraced(function* (
    reduced: ReducedState,
    reason: string,
    input: SessionRunInput,
  ) {
    const initialPlan = planSessionRecovery(reduced, undefined, recoveryPolicyOptions);
    const candidate = initialPlan.continuation?.run ?? initialPlan.exhaustion?.run;
    const plan =
      candidate === undefined
        ? initialPlan
        : planSessionRecovery(
            reduced,
            yield* store.eventsAfter(SequenceNumber.make(candidate.startedSeq - 1)).pipe(
              Stream.runFold(
                (): RunLastTurn | undefined => undefined,
                (last, entry) => stepRunLastTurn(candidate.runId, last, entry.event),
              ),
            ),
            recoveryPolicyOptions,
          );
    input = {
      ...input,
      modelSelection: normalizeModelSelection(
        plan.continuation?.run.modelSelection ?? input.modelSelection,
      ),
    };
    yield* annotateEdaSpan({
      "eda.recovery.reason": reason,
      "eda.recovery.open_tool_calls": plan.openToolCalls.length,
      "eda.recovery.active_inferences": plan.activeInferences.length,
      "eda.recovery.active_turns": plan.activeTurns.length,
      "eda.recovery.active_runs": plan.activeRuns.length,
      "eda.recovery.active_commands": plan.activeCommands.length,
      "eda.recovery.pending_stop_requests": plan.pendingStopRequests.length,
      "eda.recovery.open_compactions": plan.openCompactions.length,
      "eda.recovery.messages_to_pause": plan.messageIdsToPause.length,
      "eda.recovery.messages_to_resume": plan.messageIdsToResume.length,
      "eda.recovery.completed_answered_run": plan.completion !== undefined,
      "eda.recovery.exhausted": plan.exhaustion !== undefined,
    });
    const recoveryEvents: Array<DurableEventEnvelope> = [];

    for (const tool of plan.openToolCalls) {
      const error = toolCancelledFailureFromRecord(tool, reason);
      recoveryEvents.push(
        yield* events.toolCallFailed({
          toolCallId: tool.toolCallId,
          error,
          promptPart: toolCancelledPromptPartFromRecord(tool, error),
        }),
      );
    }
    for (const inference of plan.activeInferences) {
      recoveryEvents.push(
        yield* events.inferenceFailed({
          runId: inference.runId,
          turnId: inference.turnId,
          inferenceId: inference.inferenceId,
          error: FailurePayload.make({
            message: `inference interrupted: ${reason}`,
            code: "inference.interrupted",
            details: { reason },
          }),
        }),
      );
    }
    const stoppedRunIds = new Set(
      plan.pendingStopRequests.flatMap((request) =>
        request.requestedRunId === undefined ? [] : [request.requestedRunId],
      ),
    );
    const exhaustedRunId = plan.exhaustion?.run.runId;
    for (const turn of plan.activeTurns) {
      recoveryEvents.push(
        yield* events.turnFailed({
          runId: turn.runId,
          turnId: turn.turnId,
          error: interruptionFailure(
            "turn",
            reason,
            { runId: turn.runId, turnId: turn.turnId },
            !stoppedRunIds.has(turn.runId) && turn.runId !== exhaustedRunId,
          ),
        }),
      );
    }
    for (const run of plan.activeRuns) {
      recoveryEvents.push(
        yield* events.runFailed({
          runId: run.runId,
          error:
            plan.exhaustion !== undefined && run.runId === exhaustedRunId
              ? FailurePayload.make({
                  message: `run recovery exhausted after ${plan.exhaustion.consecutiveRecoveries} consecutive restarts: ${reason}`,
                  code: recoveryExhaustedCode,
                  details: {
                    runId: run.runId,
                    reason,
                    recoverable: false,
                    consecutiveRecoveries: plan.exhaustion.consecutiveRecoveries,
                  },
                })
              : interruptionFailure(
                  "run",
                  reason,
                  { runId: run.runId },
                  !stoppedRunIds.has(run.runId),
                ),
        }),
      );
    }

    const completedStopCommandIds = new Set<CommandId>();
    for (const request of plan.pendingStopRequests) {
      if (request.requestedRunId === undefined || request.requestedTurnId === undefined) {
        continue;
      }
      completedStopCommandIds.add(request.commandId);
    }

    for (const command of plan.activeCommands) {
      if (completedStopCommandIds.has(command.commandId)) {
        continue;
      }
      if (command.commandId === plan.continuation?.command.commandId) {
        continue;
      }
      if (
        plan.exhaustion !== undefined &&
        command.commandId === plan.exhaustion.command.commandId
      ) {
        for (const messageId of plan.exhaustion.inputMessageIds) {
          const message = reduced.messages.get(messageId);
          if (message?._tag === "Steering") {
            recoveryEvents.push(
              yield* events.steeringMessageCancelled({
                messageId,
                runId: message.runId,
                reason: recoveryExhaustedCode,
              }),
            );
          } else if (message?._tag === "User") {
            recoveryEvents.push(
              yield* events.userMessageCancelled({
                messageId,
                commandId: command.commandId,
                reason: "user-cancel",
              }),
            );
          }
        }
        recoveryEvents.push(
          yield* events.commandFailed({
            commandId: command.commandId,
            error: FailurePayload.make({
              message: `command failed after ${plan.exhaustion.consecutiveRecoveries} consecutive startup recoveries: ${reason}`,
              code: recoveryExhaustedCode,
              details: {
                runId: plan.exhaustion.run.runId,
                reason,
                recoverable: false,
                consecutiveRecoveries: plan.exhaustion.consecutiveRecoveries,
              },
            }),
          }),
        );
        continue;
      }
      recoveryEvents.push(yield* events.commandCancelled({ commandId: command.commandId, reason }));
    }

    for (const request of plan.pendingStopRequests) {
      if (request.requestedRunId === undefined || request.requestedTurnId === undefined) {
        continue;
      }
      recoveryEvents.push(
        yield* events.stopTurnApplied({
          commandId: request.commandId,
          runId: request.requestedRunId,
          turnId: request.requestedTurnId,
        }),
      );
      recoveryEvents.push(yield* events.commandCompleted({ commandId: request.commandId }));
    }

    const applicableStop = plan.pendingStopRequests.find(
      (request) => request.requestedRunId !== undefined && request.requestedTurnId !== undefined,
    );
    if (applicableStop !== undefined && plan.messageIdsToPause.length > 0) {
      recoveryEvents.push(
        yield* events.pendingMessagesPaused({
          interruptionCommandId: applicableStop.commandId,
          runId: applicableStop.requestedRunId!,
          messageIds: plan.messageIdsToPause as [MessageId, ...MessageId[]],
          reason: "user-interrupted",
        }),
      );
    }

    for (const compaction of plan.openCompactions) {
      recoveryEvents.push(
        compaction.rebasedSeq === undefined
          ? yield* events.compactionFailed({
              compactionId: compaction.compactionId,
              error: FailurePayload.make({
                message: "runtime restarted before compaction completed",
              }),
            })
          : yield* events.compactionCompleted({ compactionId: compaction.compactionId }),
      );
    }

    if (plan.completion !== undefined) {
      const { command, run, openTurn } = plan.completion;
      if (openTurn !== undefined) {
        recoveryEvents.push(
          yield* events.turnCompleted({
            runId: run.runId,
            turnId: openTurn.turnId,
            ...(openTurn.usage === undefined ? {} : { usage: openTurn.usage }),
          }),
        );
      }
      recoveryEvents.push(yield* events.runCompleted({ runId: run.runId }));
      recoveryEvents.push(yield* events.commandCompleted({ commandId: command.commandId }));
    }

    if (plan.messageIdsToResume.length > 0) {
      recoveryEvents.push(
        yield* events.commandAdmitted({
          command: new ResumePendingMessagesCommand({
            commandId: yield* ids.makeCommandId(),
            messageIds: plan.messageIdsToResume as [MessageId, ...MessageId[]],
          }),
        }),
      );
    }

    let createdRecoveryAwaitingLease = false;
    if (plan.continuation !== undefined && leaseMiddleware !== undefined) {
      let effectiveSkippedDecision: Exclude<EDARunStartDecision, { _tag: "StartRun" }> | undefined;
      const owner = plan.continuation.command.commandId;
      const ownerCommand = plan.continuation.command.command;
      if (startHooks.length > 0 && ownerCommand !== undefined) {
        const preflightRunId = yield* ids.makeRunId();
        const modelSelection = normalizeModelSelection(
          plan.continuation.run.modelSelection ?? reduced.modelSelection ?? input.modelSelection,
        );
        const decision = runStartPolicy({
          commandId: owner,
          command: ownerCommand,
          runId: preflightRunId,
          modelSelection,
          inputMessageIds: plan.continuation.inputMessageIds,
        });
        if (decision._tag !== "StartRun") {
          effectiveSkippedDecision = decision;
        } else {
          const admitted = yield* admitPolicyEvents("wrapRunStart", decision.events);
          if (Result.isFailure(admitted)) {
            effectiveSkippedDecision = {
              _tag: "CancelCommand",
              reason: `Policy middleware rejected app event: ${admitted.failure}`,
            };
          }
        }
      }
      if (effectiveSkippedDecision !== undefined) {
        recoveryEvents.push(
          ...(yield* skippedRunEvents(
            effectiveSkippedDecision,
            owner,
            plan.continuation.inputMessageIds,
          )),
        );
      } else {
        const recoveryRequestId = yield* allocateLeaseRequestId(reduced);
        recoveryEvents.push(
          yield* events.runLeaseAwaited({
            commandId: owner,
            requestId: recoveryRequestId,
            work: {
              _tag: "Recovery",
              commandId: owner,
              interruptedRunId: plan.continuation.run.runId,
              inputMessageIds: plan.continuation.inputMessageIds,
            },
            reason: "recovery",
          }),
        );
        createdRecoveryAwaitingLease = true;
      }
    }

    const resolution =
      plan.continuation === undefined || leaseMiddleware !== undefined
        ? undefined
        : yield* runScheduler.resolve({
            sessionId: sessionContext.sessionId,
            commandId: plan.continuation.command.commandId,
          });
    if (plan.continuation !== undefined && resolution?._tag === "Deferred") {
      recoveryEvents.push(
        yield* prepareRunSchedulingRequest({
          _tag: "Recovery",
          commandId: plan.continuation.command.commandId,
          interruptedRunId: plan.continuation.run.runId,
          inputMessageIds: plan.continuation.inputMessageIds,
        }),
      );
    }
    let continuationRunId =
      plan.continuation === undefined ||
      resolution?._tag === "Deferred" ||
      leaseMiddleware !== undefined
        ? undefined
        : yield* ids.makeRunId();
    if (plan.continuation && continuationRunId !== undefined) {
      const owner = plan.continuation.command.commandId;
      const ownerCommand = plan.continuation.command.command;
      if (ownerCommand !== undefined) {
        const decision = runStartPolicy({
          commandId: owner,
          command: ownerCommand,
          runId: continuationRunId,
          modelSelection: input.modelSelection,
          inputMessageIds: plan.continuation.inputMessageIds,
        });
        if (decision._tag === "StartRun") {
          const admitted = yield* admitPolicyEvents("wrapRunStart", decision.events);
          if (Result.isSuccess(admitted)) {
            recoveryEvents.push(...admitted.success);
          } else {
            recoveryEvents.push(
              ...(yield* skippedRunEvents(
                {
                  _tag: "CancelCommand",
                  reason: `Policy middleware rejected app event: ${admitted.failure}`,
                },
                owner,
                plan.continuation.inputMessageIds,
              )),
            );
            continuationRunId = undefined;
          }
        } else {
          recoveryEvents.push(
            ...(yield* skippedRunEvents(decision, owner, plan.continuation.inputMessageIds)),
          );
          continuationRunId = undefined;
        }
      }
    }
    const continuationRunTrace =
      plan.continuation === undefined || continuationRunId === undefined
        ? undefined
        : yield* startRunTrace({
            admissionTrace: plan.continuation.command.admissionTrace,
            commandId: plan.continuation.command.commandId,
            modelSelection: input.modelSelection,
            runId: continuationRunId,
          });
    const completeRecovery = Effect.gen(function* () {
      if (
        plan.continuation !== undefined &&
        continuationRunId !== undefined &&
        continuationRunTrace !== undefined
      ) {
        recoveryEvents.push(
          yield* events.runStarted({
            runId: continuationRunId,
            commandIds: plan.continuation.run.commandIds,
            modelSelection: input.modelSelection,
            trace: continuationRunTrace.runTrace,
          }),
        );
      }

      if (recoveryEvents.length > 0) {
        recoveryEvents.push(
          yield* events.recoveryCompleted({
            trigger: "runtime-restart",
            ...(plan.continuation === undefined || continuationRunId === undefined
              ? {}
              : {
                  continuation: {
                    commandId: plan.continuation.command.commandId,
                    interruptedRunId: plan.continuation.run.runId,
                    replacementRunId: continuationRunId,
                  },
                }),
          }),
        );
      }

      const committed =
        recoveryEvents.length === 0 ? [] : yield* appendDurableBatch(recoveryEvents);
      if (leaseMiddleware !== undefined) {
        const runsToRelease = [
          ...plan.activeRuns,
          ...(plan.completion === undefined ? [] : [plan.completion.run]),
        ];
        for (const run of runsToRelease) {
          if (run.leaseToken !== undefined) {
            yield* releaseRunLeaseIfHeld(run.leaseToken, run.runId, "startup-recovery");
          }
        }
      }
      if (resolution?._tag === "Deferred") yield* forkSchedulingDelivery();
      const nextPlan = planSessionRecovery(
        yield* currentReduced(),
        undefined,
        plan.continuation !== undefined && continuationRunId !== undefined
          ? {
              maxConsecutiveRecoveries: (plan.continuation.command.consecutiveRecoveries ?? 0) + 2,
            }
          : recoveryPolicyOptions,
      );
      const reachedFixedPoint =
        plan.continuation === undefined || continuationRunId === undefined
          ? isSessionRecoveryPlanEmpty(nextPlan)
          : nextPlan.activeCommands.length === 1 &&
            nextPlan.activeCommands[0]?.commandId === plan.continuation.command.commandId &&
            nextPlan.activeRuns.length === 1 &&
            nextPlan.activeRuns[0]?.runId === continuationRunId &&
            nextPlan.activeTurns.length === 0 &&
            nextPlan.activeInferences.length === 0 &&
            nextPlan.openToolCalls.length === 0 &&
            nextPlan.pendingStopRequests.length === 0 &&
            nextPlan.openCompactions.length === 0 &&
            nextPlan.messageIdsToPause.length === 0 &&
            nextPlan.messageIdsToResume.length === 0 &&
            nextPlan.continuation?.inputMessageIds.length ===
              plan.continuation.inputMessageIds.length &&
            nextPlan.continuation.inputMessageIds.every((messageId) =>
              plan.continuation?.inputMessageIds.includes(messageId),
            );
      if (!reachedFixedPoint) {
        return yield* Effect.die(
          new Error("Startup recovery did not reach a fixed point before live execution"),
        );
      }
      return {
        committed,
        createdRecoveryAwaitingLease,
        continuation:
          plan.continuation === undefined ||
          continuationRunId === undefined ||
          continuationRunTrace === undefined
            ? undefined
            : {
                command: plan.continuation.command,
                runId: continuationRunId,
                modelSelection: input.modelSelection,
                inputMessageIds: plan.continuation.inputMessageIds,
                runScope: continuationRunTrace.runScope,
                runSpan: continuationRunTrace.runSpan,
              },
      } as const;
    });
    return continuationRunTrace === undefined
      ? yield* completeRecovery
      : yield* closeRunTraceOnFailure(continuationRunTrace, completeRecovery);
  });

  /** Launch the turn for a replacement run already scheduled atomically by startup recovery. */
  const resumeRecoveredCommand = Effect.fnUntraced(function* (
    continuation: {
      readonly command: CommandRecord;
      readonly modelSelection: ModelSelectionPayload;
      readonly runId: RunId;
      readonly inputMessageIds: ReadonlyArray<MessageId>;
      readonly runScope: Scope.Closeable;
      readonly runSpan: Tracer.Span;
    },
    input: SessionRunInput,
  ) {
    const [commandStarted] = yield* store.loadCommittedEventsBySeq([
      continuation.command.startedSeq!,
    ]);
    if (commandStarted?.event.type !== "CommandStarted") {
      return yield* Effect.die(
        new Error(
          `Recovered command ${continuation.command.commandId} is missing its CommandStarted event`,
        ),
      );
    }
    const promptState = yield* currentData();
    const pendingInputs = continuation.inputMessageIds.flatMap((messageId) => {
      const message = promptState.reduced.messages.get(messageId);
      return (message?._tag === "User" || message?._tag === "Steering") &&
        message.consumedSeq === undefined &&
        message.cancelledSeq === undefined
        ? [message]
        : [];
    });
    yield* startTurn({
      commandId: continuation.command.commandId,
      commandStarted,
      inputMessageIds: pendingInputs.map((message) => message.messageId),
      runId: continuation.runId,
      modelSelection: continuation.modelSelection,
      ...(input.maxToolCallsPerRun === undefined
        ? {}
        : { maxToolCallsPerRun: input.maxToolCallsPerRun }),
      runScope: continuation.runScope,
      runSpan: continuation.runSpan,
    });
  });

  const dieLiveInvariantViolation = (reduced: ReducedState, active: DispatchActiveCommand) =>
    Effect.gen(function* () {
      const recoverable = classifyRecoverableWork(reduced);
      const message =
        "SessionState live invariant violated: durable replay has active work but no in-memory execution owner.";
      yield* Effect.logFatal(message, {
        "eda.command.id": active.commandId,
        "eda.recovery.active_inferences": recoverable.activeInferences.length,
        "eda.recovery.active_runs": recoverable.activeRuns.length,
        "eda.recovery.active_turns": recoverable.activeTurns.length,
        "eda.recovery.open_tool_calls": recoverable.openToolCalls.length,
        "eda.recovery.pending_stop_requests": recoverable.pendingStopRequests.length,
        ...(active.runId === undefined ? {} : { "eda.run.id": active.runId }),
      });
      yield* Ref.set(fatalInvariantViolation, message);
      return yield* Effect.die(message);
    });

  const steerActiveCommand = Effect.fn(function* (command: DispatchCommandCandidate, runId: RunId) {
    yield* annotateEdaSpan({ "eda.command.id": command.commandId, "eda.run.id": runId });
    if (command.command._tag !== "SubmitMessage") {
      return yield* Effect.die(new Error("DispatchSteerCommand must contain SubmitMessage"));
    }

    const commandId = command.commandId;
    const guarded = yield* startedBoundaryGuard({
      start: events.commandStarted({ commandId }),
      body: (started) =>
        Effect.gen(function* () {
          const completed = yield* events.commandCompleted({ commandId });
          const committed = yield* appendDurableBatch([completed]);
          return {
            started,
            outcome: SessionCommandCompleted.make({ committed: committed.at(-1)! }),
          } satisfies Pick<SessionCommandResult, "started" | "outcome">;
        }),
      onFailure: (error) => events.commandFailed({ commandId, error }),
      onInterrupt: events.commandCancelled({ commandId, reason: "interrupted" }),
    });
    return guarded.value;
  });

  const failControlCommand = (commandId: CommandId, code: string, message: string) =>
    Effect.gen(function* () {
      const failed = yield* events.commandFailed({
        commandId,
        error: FailurePayload.make({ code, message }),
      });
      const committed = yield* appendDurable(failed);
      return SessionCommandFailed.make({ committed });
    });

  const cancelPendingMessage = Effect.fn(function* (command: DispatchCommandCandidate) {
    if (command.command._tag !== "CancelPendingMessage") {
      return yield* Effect.die(
        new Error("CancelPendingMessage dispatch requires matching command"),
      );
    }
    const cancel = command.command;
    const controlCommandId = command.commandId;
    const guarded = yield* startedBoundaryGuard({
      start: events.commandStarted({ commandId: controlCommandId }),
      body: (started) =>
        Effect.gen(function* () {
          const current = yield* currentReduced();
          const target = current.messages.get(cancel.messageId);
          if (
            (target?._tag !== "User" && target?._tag !== "Steering") ||
            (target._tag === "User" && target.disposition === undefined) ||
            target.consumedSeq !== undefined ||
            target.cancelledSeq !== undefined
          ) {
            return {
              started,
              outcome: yield* failControlCommand(
                controlCommandId,
                "message_not_pending",
                "Message is no longer pending",
              ),
            } satisfies SessionCommandResult;
          }
          const cancelled = yield* events.userMessageCancelled({
            commandId: controlCommandId,
            messageId: target.messageId,
            reason: cancel.reason,
          });
          const origin = current.commands.get(target.commandId);
          const originCancelled =
            origin !== undefined && origin.terminal === undefined && origin.startedSeq === undefined
              ? [
                  yield* events.commandCancelled({
                    commandId: target.commandId,
                    reason: "pending message cancelled",
                  }),
                ]
              : [];
          const schedulingPlan = planRunSchedulingCancellation(current, target.messageId);
          const schedulingEvents: Array<DurableEventEnvelope> = [];
          if (schedulingPlan !== undefined) {
            schedulingEvents.push(
              yield* events.runSchedulingInvalidated({
                requestId: schedulingPlan.requestId,
                reason: "message-cancelled",
              }),
            );
            if (schedulingPlan.cancelCommandId !== undefined) {
              schedulingEvents.push(
                yield* events.commandCancelled({
                  commandId: schedulingPlan.cancelCommandId,
                  reason: "pending recovery inputs cancelled",
                }),
              );
            }
            if (schedulingPlan.replacementWork !== undefined) {
              schedulingEvents.push(
                yield* prepareRunSchedulingRequest(schedulingPlan.replacementWork),
              );
            }
          }
          const currentAcquiring = yield* Ref.get(acquiringLease);
          if (
            currentAcquiring !== undefined &&
            (currentAcquiring.commandId === target.commandId ||
              currentAcquiring.inputMessageIds.includes(target.messageId))
          ) {
            yield* Ref.set(acquiringLease, undefined);
          }
          const awaiting = current.awaitingLease;
          const awaitingInputs =
            awaiting === undefined ? [] : runSchedulingInputMessageIds(current, awaiting.work);
          const awaitingOwnsTarget =
            awaiting !== undefined &&
            (awaiting.commandId === target.commandId || awaitingInputs.includes(target.messageId));
          const leaseEvents: Array<DurableEventEnvelope> = [];
          let replacementRecoveryLease = false;
          if (awaitingOwnsTarget && awaiting !== undefined) {
            leaseEvents.push(
              yield* events.runLeaseCancelled({
                commandId: awaiting.commandId,
                requestId: awaiting.requestId,
                reason: "message-cancelled",
              }),
            );
            if (awaiting.work._tag === "Recovery") {
              const remainingInputs = awaitingInputs.filter((id) => id !== target.messageId);
              if (remainingInputs.length > 0) {
                const nextRequestId = yield* allocateLeaseRequestId(current);
                leaseEvents.push(
                  yield* events.runLeaseAwaited({
                    commandId: awaiting.commandId,
                    requestId: nextRequestId,
                    work: { ...awaiting.work, inputMessageIds: remainingInputs },
                    reason: "recovery",
                  }),
                );
                replacementRecoveryLease = true;
              } else {
                const awaitingOwner = current.commands.get(awaiting.commandId);
                if (awaitingOwner !== undefined && awaitingOwner.terminal === undefined) {
                  leaseEvents.push(
                    yield* events.commandCancelled({
                      commandId: awaiting.commandId,
                      reason: "pending recovery inputs cancelled",
                    }),
                  );
                }
              }
            } else {
              const awaitingOwner = current.commands.get(awaiting.commandId);
              if (
                awaiting.commandId !== target.commandId &&
                awaitingOwner !== undefined &&
                awaitingOwner.terminal === undefined
              ) {
                leaseEvents.push(
                  yield* events.commandCancelled({
                    commandId: awaiting.commandId,
                    reason: "pending message cancelled",
                  }),
                );
              }
            }
          }
          const completed = yield* events.commandCompleted({ commandId: controlCommandId });
          const committed = yield* appendDurableBatch([
            cancelled,
            ...originCancelled,
            ...schedulingEvents,
            ...leaseEvents,
            completed,
          ]);
          if (schedulingEvents.length > 0) {
            yield* reconcileSchedulingWakeup();
            yield* forkSchedulingDelivery();
          }
          if (awaitingOwnsTarget && awaiting !== undefined) {
            const hadRetryWakeup = yield* Ref.getAndSet(leaseRetryWakeupPending, false);
            if (hadRetryWakeup) yield* reconcileSchedulingWakeup();
            yield* cancelWaiterBestEffort({
              sessionId: sessionContext.sessionId,
              requestId: awaiting.requestId,
              commandId: awaiting.commandId,
            }).pipe(Effect.forkIn(runtimeScope));
            if (replacementRecoveryLease) {
              const latest = yield* currentReduced();
              const fallbackSelection = latest.modelSelection ??
                lastStartInput?.modelSelection ?? { provider: "unknown", modelId: "unknown" };
              yield* reconcileAwaitingLeaseWithinControl({
                ...(lastStartInput === undefined ? {} : lastStartInput),
                modelSelection: normalizeModelSelection(fallbackSelection),
              });
            }
          }
          return {
            started,
            outcome: SessionCommandCompleted.make({ committed: committed.at(-1)! }),
          } satisfies SessionCommandResult;
        }),
      onFailure: (error) => events.commandFailed({ commandId: controlCommandId, error }),
      onInterrupt: events.commandCancelled({
        commandId: controlCommandId,
        reason: "interrupted",
      }),
    });
    return guarded.value;
  });

  const promotePendingMessage = Effect.fn(function* (command: DispatchCommandCandidate) {
    if (command.command._tag !== "PromotePendingMessage") {
      return yield* Effect.die(
        new Error("PromotePendingMessage dispatch requires matching command"),
      );
    }
    const promotion = command.command;
    const controlCommandId = command.commandId;
    const guarded = yield* startedBoundaryGuard({
      start: events.commandStarted({ commandId: controlCommandId }),
      body: (started) =>
        Effect.gen(function* () {
          const current = yield* currentReduced();
          const target = current.messages.get(promotion.messageId);
          if (
            (target?._tag !== "User" && target?._tag !== "Steering") ||
            (target._tag === "User"
              ? target.disposition !== "queue"
              : target.pausedByCommandId === undefined) ||
            target.consumedSeq !== undefined ||
            target.cancelledSeq !== undefined
          ) {
            return {
              started,
              outcome: yield* failControlCommand(
                controlCommandId,
                "message_not_queue",
                "Message is no longer a pending queue message",
              ),
            } satisfies SessionCommandResult;
          }
          const promoted = yield* events.userMessagePromoted({
            commandId: controlCommandId,
            messageId: target.messageId,
            from: "queue",
            to: "steer",
          });
          const resumed = promotionNeedsResumeCommand(current, target.messageId)
            ? [
                yield* events.commandAdmitted({
                  command: new ResumePendingMessagesCommand({
                    commandId: yield* ids.makeCommandId(),
                    messageIds: [target.messageId],
                  }),
                }),
              ]
            : [];
          const completed = yield* events.commandCompleted({ commandId: controlCommandId });
          const committed = yield* appendDurableBatch([promoted, ...resumed, completed]);
          return {
            started,
            outcome: SessionCommandCompleted.make({ committed: committed.at(-1)! }),
          } satisfies SessionCommandResult;
        }),
      onFailure: (error) => events.commandFailed({ commandId: controlCommandId, error }),
      onInterrupt: events.commandCancelled({
        commandId: controlCommandId,
        reason: "interrupted",
      }),
    });
    return guarded.value;
  });

  const stopActiveCommand = Effect.fn(function* (
    command: DispatchCommandCandidate,
    active: RunningExecution,
  ) {
    const stopCommandId = command.commandId;
    yield* annotateEdaSpan({
      "eda.command.id": active.commandId,
      "eda.control_command.id": stopCommandId,
      "eda.run.id": active.runId,
      "eda.turn.id": active.turnId,
    });
    const guarded = yield* startedBoundaryGuard({
      start: events.commandStarted({ commandId: stopCommandId }),
      body: (started) =>
        Effect.uninterruptible(
          Effect.gen(function* () {
            const beforeStop = yield* currentReduced();
            const requested = activeTurnIdentityForCommand(beforeStop, active.commandId);
            const requestedEvent = yield* events.stopTurnRequested({
              commandId: stopCommandId,
              ...(requested === undefined
                ? {}
                : { runId: requested.runId, turnId: requested.turnId }),
            });
            yield* appendDurable(requestedEvent);

            yield* Scope.close(active.turnScope, Exit.interrupt());
            yield* Ref.set(executionState, { _tag: "Idle" });
            yield* appendUserInterruption(active, stopCommandId, "interrupted");
            yield* Scope.close(active.runScope, Exit.interrupt());

            const afterStop = yield* currentReduced();
            const applied = activeTurnIdentityForCommand(afterStop, active.commandId);
            const appliedEvent = yield* events.stopTurnApplied({
              commandId: stopCommandId,
              runId: active.runId,
              turnId: active.turnId,
              ...(applied?.turnId === active.turnId && applied.inferenceId !== undefined
                ? { inferenceId: applied.inferenceId }
                : {}),
            });
            const completedEvent = yield* events.commandCompleted({ commandId: stopCommandId });
            const committed = yield* appendDurableBatch([appliedEvent, completedEvent]);
            return {
              started,
              outcome: SessionCommandCompleted.make({ committed: committed.at(-1)! }),
            } satisfies Pick<SessionCommandResult, "started" | "outcome">;
          }),
        ),
      onFailure: (error) => events.commandFailed({ commandId: stopCommandId, error }),
      onInterrupt: events.commandCancelled({ commandId: stopCommandId, reason: "interrupted" }),
    });
    return guarded.value;
  });

  const stopCompletedCommand = Effect.fn(function* (
    command: DispatchCommandCandidate,
    active: CompletedExecution,
  ) {
    const stopCommandId = command.commandId;
    yield* annotateEdaSpan({
      "eda.command.id": active.commandId,
      "eda.control_command.id": stopCommandId,
      "eda.run.id": active.runId,
      "eda.turn.id": active.turnId,
    });
    const guarded = yield* startedBoundaryGuard({
      start: events.commandStarted({ commandId: stopCommandId }),
      body: (started) =>
        Effect.uninterruptible(
          Effect.gen(function* () {
            const requestedEvent = yield* events.stopTurnRequested({
              commandId: stopCommandId,
              runId: active.runId,
              turnId: active.turnId,
            });
            yield* appendDurable(requestedEvent);
            yield* Ref.set(executionState, { _tag: "Idle" });
            yield* appendUserInterruption(active, stopCommandId, "interrupted");
            yield* Scope.close(active.runScope, Exit.interrupt());
            const appliedEvent = yield* events.stopTurnApplied({
              commandId: stopCommandId,
              runId: active.runId,
              turnId: active.turnId,
            });
            const completedEvent = yield* events.commandCompleted({ commandId: stopCommandId });
            const committed = yield* appendDurableBatch([appliedEvent, completedEvent]);
            return {
              started,
              outcome: SessionCommandCompleted.make({ committed: committed.at(-1)! }),
            } satisfies Pick<SessionCommandResult, "started" | "outcome">;
          }),
        ),
      onFailure: (error) => events.commandFailed({ commandId: stopCommandId, error }),
      onInterrupt: events.commandCancelled({ commandId: stopCommandId, reason: "interrupted" }),
    });
    return guarded.value;
  });

  const continueOrFinishRunAfterTurn = Effect.fnUntraced(function* (
    active: CompletedExecution,
    turn: TurnRunResult,
  ) {
    switch (turn.outcome._tag) {
      case "TurnRunFailed": {
        const outcome = yield* failRunAndCommand(active.commandId, active.runId, turn);
        yield* Ref.set(executionState, { _tag: "Idle" });
        yield* maybeCompactAtBoundary();
        yield* Scope.close(active.runScope, Exit.fail(new Error("agent turn failed")));
        return { started: active.commandStarted, outcome } satisfies SessionCommandResult;
      }
      case "TurnRunCompleted": {
        const current = yield* currentReduced();
        const ctx = {
          ...policyContext(),
          commandId: active.commandId,
          runId: active.runId,
          turnId: active.turnId,
        };
        const continuation: EDATurnContinuation = decorate(
          continuationHooks,
          ctx,
          (): EDATurnContinuation => {
            const budget = registry.get(sessionAtoms.runBudgets).get(active.runId);
            return decideRunContinuation({
              runId: active.runId,
              turnId: active.turnId,
              state: current,
              maxToolRejectionCorrections,
              maxTotalToolRejectionCorrections,
              rejectedTurnCount: budget?.rejectionOnlyTurnIds.size ?? 0,
              consecutiveRejectedTurnCount: budget?.consecutiveRejectionOnlyTurns ?? 0,
            });
          },
        );
        const admitted = yield* admitPolicyEvents("wrapTurnContinuation", continuation.events);
        if (Result.isFailure(admitted)) {
          const failureError = FailurePayload.make({
            code: "policy.invalid_event",
            message: `Policy middleware rejected app event: ${admitted.failure}`,
          });
          const outcome = yield* failRunAndCommandWithError(
            active.commandId,
            active.runId,
            failureError,
          );
          yield* Ref.set(executionState, { _tag: "Idle" });
          yield* maybeCompactAtBoundary();
          yield* Scope.close(active.runScope, Exit.fail(new Error(failureError.message)));
          return { started: active.commandStarted, outcome } satisfies SessionCommandResult;
        }
        const extraEvents = admitted.success;
        switch (continuation._tag) {
          case "ContinueWithSteering":
            return yield* startTurn({
              extraEvents,
              commandId: active.commandId,
              commandStarted: active.commandStarted,
              inputMessageIds: continuation.steerings.map((steering) => steering.messageId),
              runId: active.runId,
              modelSelection: active.modelSelection,
              ...(active.maxToolCallsPerRun === undefined
                ? {}
                : { maxToolCallsPerRun: active.maxToolCallsPerRun }),
              runScope: active.runScope,
              runSpan: active.runSpan,
            });
          case "ContinueWithToolFeedback":
            return yield* startTurn({
              extraEvents,
              commandId: active.commandId,
              commandStarted: active.commandStarted,
              inputMessageIds: [],
              runId: active.runId,
              modelSelection: active.modelSelection,
              ...(active.maxToolCallsPerRun === undefined
                ? {}
                : { maxToolCallsPerRun: active.maxToolCallsPerRun }),
              runScope: active.runScope,
              runSpan: active.runSpan,
            });
          case "FailRun": {
            const outcome = yield* failRunAndCommandWithError(
              active.commandId,
              active.runId,
              continuation.error,
              extraEvents,
            );
            yield* Ref.set(executionState, { _tag: "Idle" });
            yield* maybeCompactAtBoundary();
            yield* Scope.close(active.runScope, Exit.fail(new Error(continuation.error.message)));
            return { started: active.commandStarted, outcome } satisfies SessionCommandResult;
          }
          case "CompleteRun":
            break;
          default:
            return yield* Effect.die(assertNeverError(continuation, "run continuation decision"));
        }
        yield* maybeCompactAtBoundary();
        const outcome = yield* completeRunAndCommand(active.commandId, active.runId, extraEvents);
        yield* Ref.set(executionState, { _tag: "Idle" });
        yield* Scope.close(active.runScope, Exit.void);
        return { started: active.commandStarted, outcome } satisfies SessionCommandResult;
      }
      default:
        return yield* Effect.die(assertNeverError(turn.outcome, "turn outcome"));
    }
  });

  const interruptWaitingRun = Effect.fnUntraced(function* (
    control: DispatchCommandCandidate,
    reason: "stopped" | "interrupted",
  ) {
    const plan = planWaitingRunInterruption(yield* currentReduced(), control.commandId);
    if (plan === undefined)
      return yield* Effect.die(new Error("Waiting interruption requires a current reservation"));
    const isStop = control.command._tag === "StopTurn";
    const batch: Array<DurableEventEnvelope> = [];
    if (isStop) batch.push(yield* events.commandStarted({ commandId: control.commandId }));
    batch.push(yield* events.runSchedulingInvalidated({ requestId: plan.requestId, reason }));
    const [firstMessageId, ...restMessageIds] = plan.messageIds;
    if (firstMessageId !== undefined) {
      batch.push(
        yield* events.pendingMessagesPaused({
          interruptionCommandId: control.commandId,
          runRequestId: plan.requestId,
          messageIds: [firstMessageId, ...restMessageIds],
          reason: "user-interrupted",
        }),
      );
    }
    if (plan.cancelCommandId !== undefined) {
      batch.push(yield* events.commandCancelled({ commandId: plan.cancelCommandId, reason }));
    }
    if (isStop) batch.push(yield* events.commandCompleted({ commandId: control.commandId }));
    const committed = yield* appendDurableBatch(batch);
    yield* reconcileSchedulingWakeup();
    return committed;
  });

  const cancelDispatch = Effect.fnUntraced(function* (
    commandId: CommandId,
    reason: string,
    extraEvents?: ReadonlyArray<DurableEventEnvelope>,
  ) {
    const state = yield* currentReduced();
    const candidate = state.commandQueues.pendingCommands.find(
      (command) => command.commandId === commandId,
    );
    if (!candidate) return SessionNoRunnableCommand.make({ reason: "no-pending-command" });
    const messages = [
      ...state.commandQueues.pendingQueue,
      ...state.commandQueues.pendingSteers,
      ...state.commandQueues.pausedQueue,
    ].filter((m) => m.commandId === commandId);
    const retired = yield* skippedRunEvents(
      {
        _tag: "CancelCommand",
        reason,
        ...(extraEvents === undefined ? {} : { events: extraEvents }),
      },
      commandId,
      messages.map((m) => m.messageId),
    );
    const committed = yield* appendDurableBatch([
      yield* events.commandStarted({ commandId }),
      ...retired,
    ]);
    return {
      started: committed[0]!,
      outcome: SessionCommandCancelled.make({ committed: committed.at(-1)! }),
    };
  });
  const drainOneReadyCommand = Effect.fnUntraced(function* (input: SessionRunInput) {
    const execution = yield* inspectExecutionState();
    // A reservation no grant can satisfy would hold the next-run slot from every later message.
    yield* retireIneligibleRequest();
    const current = yield* currentReduced();
    input = {
      ...input,
      modelSelection: normalizeModelSelection(current.modelSelection ?? input.modelSelection),
    };

    if (execution?._tag === "FailedTurn") {
      return execution.result;
    }

    if (execution === undefined) {
      const currentAcquiring = yield* Ref.get(acquiringLease);
      const currentAwaiting = current.awaitingLease;
      if (currentAcquiring !== undefined || currentAwaiting !== undefined) {
        const control = waitingLeaseControl(current, currentAcquiring?.commandId);
        if (control === undefined) {
          return SessionNoRunnableCommand.make({
            reason: currentAcquiring !== undefined ? "acquiring-lease" : "awaiting-lease",
          });
        }
        const target =
          currentAwaiting !== undefined
            ? {
                kind: "awaiting" as const,
                awaiting: currentAwaiting,
                ...(currentAcquiring === undefined ? {} : { acquiring: currentAcquiring }),
              }
            : { kind: "acquiring" as const, state: currentAcquiring! };
        switch (control.command._tag) {
          case "CancelPendingMessage":
            return yield* cancelPendingMessage(control);
          case "PromotePendingMessage":
            return yield* promotePendingMessage(control);
          case "StopTurn": {
            const committed = yield* interruptLeaseCommand(control, target, "stopped");
            const started = committed[0];
            const completed = committed.at(-1);
            if (started === undefined || completed === undefined) {
              return yield* Effect.die(
                new Error("Stopping a waiting lease must commit its control lifecycle"),
              );
            }
            return {
              started,
              outcome: SessionCommandCompleted.make({ committed: completed }),
            } satisfies SessionCommandResult;
          }
          case "SubmitMessage":
            yield* interruptLeaseCommand(control, target, "interrupted");
            return yield* startSubmitCommand(control, input);
          default:
            return SessionNoRunnableCommand.make({
              reason: currentAcquiring !== undefined ? "acquiring-lease" : "awaiting-lease",
            });
        }
      }
    }

    if (execution === undefined && current.runSchedulingRequest !== undefined) {
      const control = waitingRunControl(current);
      if (control === undefined)
        return SessionNoRunnableCommand.make({ reason: "awaiting-run-authorization" });
      switch (control.command._tag) {
        case "CancelPendingMessage":
          return yield* cancelPendingMessage(control);
        case "PromotePendingMessage":
          return yield* promotePendingMessage(control);
        case "StopTurn": {
          const committed = yield* interruptWaitingRun(control, "stopped");
          const started = committed[0];
          const completed = committed.at(-1);
          if (started === undefined || completed === undefined)
            return yield* Effect.die(
              new Error("Stopping a waiting request must commit its control lifecycle"),
            );
          return {
            started,
            outcome: SessionCommandCompleted.make({ committed: completed }),
          } satisfies SessionCommandResult;
        }
        case "SubmitMessage":
          yield* interruptWaitingRun(control, "interrupted");
          return yield* startSubmitCommand(control, input);
        default:
          return SessionNoRunnableCommand.make({ reason: "awaiting-run-authorization" });
      }
    }

    const decision =
      dispatchHooks.length === 0
        ? decideDispatch(current)
        : decorate(dispatchHooks, policyContext(), () => decideDispatch(current));
    dispatchDeferred =
      decision._tag === "DeferDispatch" ||
      (decision._tag === "DispatchNoPendingCommand" &&
        current.commandQueues.pendingCommands.length > 0);
    if (execution?._tag === "CompletedTurn") {
      if (
        decision._tag === "CancelDispatch" &&
        current.commandQueues.pendingCommands.some((c) => c.commandId === decision.commandId)
      ) {
        return yield* cancelDispatch(decision.commandId, decision.reason, decision.events);
      }
      switch (decision._tag) {
        case "DispatchCancelPendingMessage":
          return yield* cancelPendingMessage(decision.command);
        case "DispatchPromotePendingMessage":
          return yield* promotePendingMessage(decision.command);
        case "DispatchStopCommand": {
          const result = yield* stopCompletedCommand(decision.command, execution.active);
          yield* maybeCompactAtBoundary();
          return result;
        }
        case "DispatchSteerCommand": {
          const result = yield* steerActiveCommand(decision.command, decision.active.runId);
          yield* maybeCompactAtBoundary();
          return result;
        }
        case "DispatchInterruptCommand": {
          yield* appendUserInterruption(
            execution.active,
            decision.command.commandId,
            "interrupted",
          );
          yield* Scope.close(execution.active.runScope, Exit.interrupt());
          yield* Ref.set(executionState, { _tag: "Idle" });
          yield* maybeCompactAtBoundary();
          return yield* startSubmitCommand(decision.command, input);
        }
        default:
          return yield* continueOrFinishRunAfterTurn(execution.active, execution.turn);
      }
    }
    if (decision._tag === "CancelDispatch")
      return yield* cancelDispatch(decision.commandId, decision.reason, decision.events);

    if (execution?._tag === "RunningTurn") {
      switch (decision._tag) {
        case "DispatchCancelPendingMessage":
          return yield* cancelPendingMessage(decision.command);
        case "DispatchPromotePendingMessage":
          return yield* promotePendingMessage(decision.command);
        case "DispatchStopCommand": {
          const result = yield* stopActiveCommand(decision.command, execution.active);
          yield* maybeCompactAtBoundary();
          return result;
        }
        case "DispatchSteerCommand":
          return yield* steerActiveCommand(decision.command, decision.active.runId);
        case "DispatchInterruptCommand": {
          yield* Scope.close(execution.active.turnScope, Exit.interrupt());
          yield* Ref.set(executionState, { _tag: "Idle" });
          yield* appendUserInterruption(
            execution.active,
            decision.command.commandId,
            "interrupted",
          );
          yield* Scope.close(execution.active.runScope, Exit.interrupt());
          yield* maybeCompactAtBoundary();
          return yield* startSubmitCommand(decision.command, input);
        }
        default:
          return SessionNoRunnableCommand.make({
            reason: "active-command",
            active: DispatchActiveCommand.make({
              commandId: execution.active.commandId,
              runId: execution.active.runId,
            }),
          });
      }
    }

    if (decision._tag === "DeferDispatch")
      return SessionNoRunnableCommand.make({ reason: "no-pending-command" });

    switch (decision._tag) {
      case "DispatchBlockedByActiveCommand":
      case "DispatchStopCommand":
      case "DispatchSteerCommand":
      case "DispatchInterruptCommand":
        return yield* dieLiveInvariantViolation(current, decision.active);
      case "DispatchCancelPendingMessage":
        return yield* cancelPendingMessage(decision.command);
      case "DispatchPromotePendingMessage":
        return yield* promotePendingMessage(decision.command);
      case "DispatchNoPendingCommand":
        return SessionNoRunnableCommand.make({ reason: "no-pending-command" });
      case "DispatchInvariantViolation":
        return yield* Effect.die(
          new Error(
            `SessionState live invariant violated: pending messages have no execution owner (${decision.messageIds.join(", ")})`,
          ),
        );
      case "DispatchStartCommand":
        switch (decision.command.command._tag) {
          case "StopTurn":
            return yield* processInactiveStopCommand(decision.command);
          case "ResumePendingMessages":
            return yield* startResumePendingMessages(decision.command, input);
          case "SubmitMessage":
            return yield* startSubmitCommand(decision.command, input);
          case "CancelPendingMessage":
            return yield* cancelPendingMessage(decision.command);
          case "PromotePendingMessage":
            return yield* promotePendingMessage(decision.command);
          default:
            return yield* Effect.die(
              assertNeverError(decision.command.command, "start dispatch command"),
            );
        }
      default:
        return yield* Effect.die(assertNeverError(decision, "dispatch decision"));
    }
  });

  const drainReadyWorkPostRecovery = Effect.fnUntraced(function* (input: SessionRunInput) {
    yield* annotateEdaSpan({
      "eda.model.provider": input.modelSelection.provider,
      "eda.model.id": input.modelSelection.modelId,
    });
    yield* failIfFatal;
    const processed: Array<SessionDrainProcessed> = [];
    while (true) {
      const result = yield* controlGate.withPermits(1)(
        withFatalRecording(drainOneReadyCommand(input)),
      );
      if (isSessionNoRunnableCommand(result)) {
        yield* annotateEdaSpan({
          "eda.command.processed_count": processed.length,
          "eda.dispatch.stop_reason": result.reason,
        });
        return { _tag: "SessionDrainResult", processed, stop: result } as const;
      }
      processed.push(result);
    }
  });

  const runStartupRecoveryPass = Effect.fnUntraced(function* (input: SessionRunInput) {
    yield* annotateEdaSpan({
      "eda.recovery.reason": startupRecoveryReason,
      "eda.model.provider": input.modelSelection.provider,
      "eda.model.id": input.modelSelection.modelId,
    });
    yield* failIfFatal;
    const { initial, recovery } = yield* admissionGate.withPermits(1)(
      Effect.gen(function* () {
        const initial = yield* currentReduced();
        const recovery = yield* withFatalRecording(
          recoverSession(initial, startupRecoveryReason, {
            ...input,
            modelSelection: normalizeModelSelection(initial.modelSelection ?? input.modelSelection),
          }),
        );
        return { initial, recovery };
      }),
    );
    input = {
      ...input,
      modelSelection: normalizeModelSelection(initial.modelSelection ?? input.modelSelection),
    };
    yield* requestStartupRecoveryCheckpointIfNeeded();
    if (recovery.continuation !== undefined) {
      yield* closeRunTraceOnFailure(
        recovery.continuation,
        withFatalRecording(resumeRecoveredCommand(recovery.continuation, input)),
      );
    }
    return recovery.createdRecoveryAwaitingLease;
  });

  const drainReadyWork = (input: SessionRunInput) => drainReadyWorkPostRecovery(input);

  const drainAndLog = (input: SessionRunInput) =>
    keepAlive.withActiveWork(
      "session-control",
      drainReadyWorkPostRecovery(input).pipe(
        Effect.asVoid,
        Effect.catchCause((cause) =>
          Effect.gen(function* () {
            yield* markFatalIfDurable(cause);
            yield* Effect.logError("session control drain pass failed", {
              cause: Cause.pretty(cause),
            });
            return yield* Effect.failCause(cause);
          }),
        ),
      ),
    );

  const waitForIngressSignal = () =>
    Stream.fromQueue(ingressSignals).pipe(Stream.take(1), Stream.runDrain);

  const waitForNextSignal = () =>
    Effect.gen(function* () {
      const current = yield* Ref.get(executionState);
      if (current._tag === "Running") {
        yield* Effect.raceFirst(
          waitForIngressSignal(),
          Fiber.await(current.fiber).pipe(Effect.asVoid),
        );
        return;
      }
      if (current._tag === "Completed" && !dispatchDeferred) {
        return;
      }
      yield* waitForIngressSignal();
    });

  const annotateRunInput = (input: SessionRunInput) =>
    annotateEdaSpan({
      "eda.model.provider": input.modelSelection.provider,
      "eda.model.id": input.modelSelection.modelId,
    });

  const runStartupRecovery = Effect.fnUntraced(function* (input: SessionRunInput) {
    yield* annotateRunInput(input);
    yield* initialize(input);
    return yield* keepAlive.withActiveWork("session-recovery", runStartupRecoveryPass(input));
  });

  /** Runs after the first drain: waits for ingress, then drains ready work to its next wait. */
  const runLiveControlLoop = Effect.fn(function* (input: SessionRunInput) {
    yield* annotateRunInput(input);
    while (true) {
      yield* waitForNextSignal();
      yield* drainAndLog(input);
    }
  });

  const start = Effect.fn(function* (input: SessionRunInput) {
    lastStartInput = input;
    const reinvocations = yield* plannedReinvocations(yield* currentReduced());
    if (reinvocations.length === 0) {
      const createdRecoveryAwaitingLease = yield* runStartupRecovery(input);
      if (
        leaseMiddleware !== undefined &&
        (createdRecoveryAwaitingLease || !deferStartupLeaseReconcile) &&
        (yield* currentReduced()).awaitingLease !== undefined
      ) {
        yield* reconcileAwaitingLease(input);
      }
      if (
        leaseMiddleware === undefined ||
        (yield* currentReduced()).runSchedulingRequest !== undefined
      ) {
        yield* forkSchedulingDelivery();
      }
      // The first drain settles before start returns. A host deciding whether a cold-started
      // session is idle (a Durable Object alarm) must see that drain's keep-alive lease released;
      // a lease taken after the decision re-arms the heartbeat, and the object wakes forever.
      // Work the drain starts, such as a turn, holds its own lease. Like recovery, a failed first
      // drain fails the build, so the host retries it and pending work keeps its wakeup. A model
      // or tool error is a startup defect here, as in background recovery.
      yield* drainAndLog(input).pipe(
        Effect.catch((error) =>
          error._tag === "EDASessionStoreError" ? Effect.fail(error) : Effect.die(error),
        ),
      );
      yield* runLiveControlLoop(input).pipe(Effect.forkIn(runtimeScope));
      return;
    }
    // Re-invoked tools may run for minutes, so recovery finishes in the background while the
    // runtime already serves reads and accepts input. Holding the control permit (taken here,
    // before anything can interleave) keeps drains, grants and scheduling delivery waiting
    // until the interrupted run has been recovered.
    yield* controlGate.take(1);
    yield* Ref.set(recoveringInBackground, true);
    let createdRecoveryAwaitingLease = false;
    yield* Effect.gen(function* () {
      yield* annotateRunInput(input);
      yield* initialize(input);
      yield* keepAlive.withActiveWork(
        "session-recovery",
        Effect.gen(function* () {
          yield* withFatalRecording(resumeInterruptedToolCalls(reinvocations));
          createdRecoveryAwaitingLease = yield* runStartupRecoveryPass(input);
        }),
      );
    }).pipe(
      Effect.ensuring(
        Ref.set(recoveringInBackground, false).pipe(Effect.andThen(controlGate.release(1))),
      ),
      Effect.andThen(
        Effect.gen(function* () {
          if (
            leaseMiddleware !== undefined &&
            (createdRecoveryAwaitingLease || !deferStartupLeaseReconcile) &&
            (yield* currentReduced()).awaitingLease !== undefined
          ) {
            yield* reconcileAwaitingLease(input);
          }
          if (
            leaseMiddleware === undefined ||
            (yield* currentReduced()).runSchedulingRequest !== undefined
          ) {
            yield* forkSchedulingDelivery();
          }
        }),
      ),
      Effect.andThen(drainAndLog(input)),
      Effect.andThen(runLiveControlLoop(input)),
      // Startup failing synchronously fails the runtime build; failing here must be as loud, or
      // the session would accept input that nothing processes. Later work fails until the
      // object restarts and recovery runs again.
      Effect.catchCause((cause) =>
        Effect.gen(function* () {
          const message = `EDA background startup recovery failed: ${Cause.pretty(cause)}`;
          yield* markFatalIfDurable(cause);
          yield* Ref.update(fatalInvariantViolation, (current) => current ?? message);
          yield* Effect.logError(message);
        }),
      ),
      Effect.withSpan("agent.session.recover.tools"),
      Effect.forkIn(runtimeScope),
    );
  });

  yield* sinkRegistry.startSinkRunners({
    appendWithCheckpoint: (events, checkpoint) =>
      withAppendGate(
        commitDurableEntriesWithinGate(
          events.map((event) => ({ event })),
          checkpoint,
        ),
      ),
    appendDurableBatch,
    initialProjection: yield* Ref.get(state),
    publishEphemeral: publishEphemeralCore,
    scope: runtimeScope,
  });

  return sessionApi;
});

const isEDACommand = (input: EDASubmittable): input is EDACommand => "_tag" in input;

/** Decider items are commands (tagged classes) or untagged event drafts. */
const isDecidedCommand = (item: EDACommand | object): item is EDACommand => "_tag" in item;

const commandWithId = (command: EDACommand, commandId: CommandId): EDACommand => {
  switch (command._tag) {
    case "SubmitMessage":
      return new SubmitMessageCommand({
        commandId,
        ...(command.idempotencyKey === undefined ? {} : { idempotencyKey: command.idempotencyKey }),
        disposition: command.disposition,
        content: command.content,
        ...(command.expectedPausedMessageIdsToCancel === undefined
          ? {}
          : { expectedPausedMessageIdsToCancel: command.expectedPausedMessageIdsToCancel }),
      });
    case "StopTurn":
      return new StopTurnCommand({
        commandId,
        ...(command.idempotencyKey === undefined ? {} : { idempotencyKey: command.idempotencyKey }),
      });
    case "CancelPendingMessage":
      return new CancelPendingMessageCommand({
        commandId,
        ...(command.idempotencyKey === undefined ? {} : { idempotencyKey: command.idempotencyKey }),
        messageId: command.messageId,
        reason: command.reason,
      });
    case "PromotePendingMessage":
      return new PromotePendingMessageCommand({
        commandId,
        ...(command.idempotencyKey === undefined ? {} : { idempotencyKey: command.idempotencyKey }),
        messageId: command.messageId,
      });
    case "ResumePendingMessages":
      return new ResumePendingMessagesCommand({
        commandId,
        ...(command.idempotencyKey === undefined ? {} : { idempotencyKey: command.idempotencyKey }),
        messageIds: command.messageIds,
      });
    default:
      throw assertNeverError(command, "EDA command");
  }
};

const rememberPreparedCommand = (
  event: DurableEventEnvelope,
  preparedByIdempotencyKey: Map<string, DurableEventEnvelope>,
  preparedByCommandId: Map<string, DurableEventEnvelope>,
): void => {
  if (!Schema.is(CommandAdmittedEvent)(event)) {
    return;
  }
  const command = event.payload.command;
  if (command?.idempotencyKey !== undefined) {
    preparedByIdempotencyKey.set(command.idempotencyKey, event);
  }
  if (command?.commandId !== undefined) {
    preparedByCommandId.set(command.commandId, event);
  }
};

const sameMessageIdSet = (
  left: ReadonlyArray<MessageId>,
  right: ReadonlyArray<MessageId>,
): boolean => {
  if (left.length !== right.length) {
    return false;
  }
  const rightIds = new Set(right);
  return left.every((messageId) => rightIds.has(messageId));
};

type CommittedTurnFailed = CommittedDurableEvent & { readonly event: TurnFailedEvent };

const requireTurnFailed = (committed: CommittedDurableEvent) =>
  isTurnFailed(committed)
    ? Effect.succeed(committed)
    : Effect.die(new Error("TurnRunFailed did not include TurnFailed"));

const isTurnFailed = (committed: CommittedDurableEvent): committed is CommittedTurnFailed =>
  committed.event.type === turnFailedEventType;

const isSessionNoRunnableCommand = (
  result: SessionDrainProcessed | SessionNoRunnableCommand,
): result is SessionNoRunnableCommand =>
  "_tag" in result && result._tag === "SessionNoRunnableCommand";
