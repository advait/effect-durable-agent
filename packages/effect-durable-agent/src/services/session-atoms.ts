import { Atom, AtomRegistry } from "effect/reactivity";
import { initialReducedState, type ReducedState } from "../domain/reduced-state";
import { deriveCommandQueues, type CommandQueueSource } from "../domain/command-queues";
import {
  SequenceNumber,
  type CommandId,
  type RunId,
  type ToolCallId,
  type TurnId,
} from "../types/core";
import { effectDurableAgentNamespace, interpretLegacyAttemptForReduction } from "../types/events";
import type { CommittedDurableEvent } from "./session-store";
import {
  getEDAReducerState,
  type EDAReducer,
  type EDAReducerStateSnapshot,
} from "./reducer-registry";

export interface RunBudget {
  readonly createdToolCallIds: ReadonlySet<ToolCallId>;
  readonly toolCalls: number;
  readonly rejectedTurnIds: ReadonlySet<TurnId>;
  readonly createdToolTurnIds: ReadonlySet<TurnId>;
  readonly rejectionOnlyTurnIds: ReadonlySet<TurnId>;
  readonly consecutiveRejectionOnlyTurns: number;
}
export type RunBudgets = ReadonlyMap<RunId, RunBudget>;
/** @internal */
export const emptyRunBudgets: RunBudgets = new Map();
const emptyCreatedToolCalls: ReadonlySet<ToolCallId> = new Set();
const emptyRejectedTurns: ReadonlySet<TurnId> = new Set();

const emptyRunBudget = (): RunBudget => ({
  createdToolCallIds: emptyCreatedToolCalls,
  toolCalls: 0,
  rejectedTurnIds: emptyRejectedTurns,
  createdToolTurnIds: emptyRejectedTurns,
  rejectionOnlyTurnIds: emptyRejectedTurns,
  consecutiveRejectionOnlyTurns: 0,
});

/**
 * Fold per-run tool-call and rejection-correction budgets.
 *
 * Immune to `ContextRebased` so mid-run compaction never refunds tool calls or rejection
 * corrections. Deduplicates created tool calls by `toolCallId`, tracks both consecutive and
 * run-wide rejection-only turns (resetting consecutive count when a turn executes valid tool calls
 * or completes without rejection-only tool calls), and clears entries only when a run terminates
 * (`RunCompleted`, `RunFailed`, `RunInterrupted`).
 *
 * @internal
 */
export const foldRunBudgets = (
  initial: RunBudgets,
  entries: ReadonlyArray<CommittedDurableEvent>,
  activeRunIds?: ReadonlySet<RunId>,
): RunBudgets => {
  let next: Map<RunId, RunBudget> | undefined;
  for (const entry of entries) {
    if (entry.event.namespace !== effectDurableAgentNamespace) continue;
    switch (entry.event.type) {
      case "ToolCallCreated": {
        const event = interpretLegacyAttemptForReduction(entry.event);
        if (event.type !== "ToolCallCreated") break;
        const { runId, turnId, toolCallId, promptPart } = event.payload;
        if (promptPart.providerExecuted) break;
        if (activeRunIds !== undefined && !activeRunIds.has(runId)) break;
        const budget = (next ?? initial).get(runId) ?? emptyRunBudget();
        const needsCall = !budget.createdToolCallIds.has(toolCallId);
        const needsTurn = !budget.createdToolTurnIds.has(turnId);
        const hadRejectionOnly = budget.rejectionOnlyTurnIds.has(turnId);
        const needsResetConsecutive = budget.consecutiveRejectionOnlyTurns !== 0;
        if (needsCall || needsTurn || hadRejectionOnly || needsResetConsecutive) {
          const createdToolCallIds = needsCall
            ? new Set(budget.createdToolCallIds).add(toolCallId)
            : budget.createdToolCallIds;
          const createdToolTurnIds = needsTurn
            ? new Set(budget.createdToolTurnIds).add(turnId)
            : budget.createdToolTurnIds;
          const rejectionOnlyTurnIds = hadRejectionOnly
            ? new Set([...budget.rejectionOnlyTurnIds].filter((id) => id !== turnId))
            : budget.rejectionOnlyTurnIds;
          (next ??= new Map(initial)).set(runId, {
            ...budget,
            createdToolCallIds,
            toolCalls: createdToolCallIds.size,
            createdToolTurnIds,
            rejectionOnlyTurnIds,
            consecutiveRejectionOnlyTurns: 0,
          });
        }
        break;
      }
      case "ToolCallRejected": {
        const { runId, turnId } = entry.event.payload;
        if (activeRunIds !== undefined && !activeRunIds.has(runId)) break;
        const budget = (next ?? initial).get(runId) ?? emptyRunBudget();
        const needsRejected = !budget.rejectedTurnIds.has(turnId);
        const isRejectionOnly =
          !budget.createdToolTurnIds.has(turnId) && !budget.rejectionOnlyTurnIds.has(turnId);
        if (needsRejected || isRejectionOnly) {
          (next ??= new Map(initial)).set(runId, {
            ...budget,
            rejectedTurnIds: needsRejected
              ? new Set(budget.rejectedTurnIds).add(turnId)
              : budget.rejectedTurnIds,
            rejectionOnlyTurnIds: isRejectionOnly
              ? new Set(budget.rejectionOnlyTurnIds).add(turnId)
              : budget.rejectionOnlyTurnIds,
            consecutiveRejectionOnlyTurns: isRejectionOnly
              ? budget.consecutiveRejectionOnlyTurns + 1
              : budget.consecutiveRejectionOnlyTurns,
          });
        }
        break;
      }
      case "TurnCompleted": {
        const { runId, turnId } = entry.event.payload;
        if (activeRunIds !== undefined && !activeRunIds.has(runId)) break;
        const budget = (next ?? initial).get(runId);
        if (
          budget !== undefined &&
          budget.consecutiveRejectionOnlyTurns > 0 &&
          !budget.rejectionOnlyTurnIds.has(turnId)
        ) {
          (next ??= new Map(initial)).set(runId, {
            ...budget,
            consecutiveRejectionOnlyTurns: 0,
          });
        }
        break;
      }
      case "RunCompleted":
      case "RunFailed":
      case "RunInterrupted":
        if ((next ?? initial).has(entry.event.payload.runId)) {
          (next ??= new Map(initial)).delete(entry.event.payload.runId);
        }
        break;
    }
  }
  return next ?? initial;
};

/**
 * Earliest sequence strictly before any open run started in `state`, or `undefined` if no run is
 * open. Used to reconstruct `RunBudgets` from legacy v8 checkpoints over the bounded range of
 * open runs rather than guessing from `currentSummaryId`.
 *
 * @internal
 */
export const oldestOpenRunReplayAfterSeq = (
  state: Pick<ReducedState, "runs">,
): { readonly afterSeq: SequenceNumber; readonly openRunIds: ReadonlySet<RunId> } | undefined => {
  let minStartedSeq = Number.POSITIVE_INFINITY;
  const openRunIds = new Set<RunId>();
  for (const run of state.runs.values()) {
    if (run.terminal === undefined) {
      openRunIds.add(run.runId);
      if (run.startedSeq < minStartedSeq) minStartedSeq = run.startedSeq;
    }
  }
  if (openRunIds.size === 0 || !Number.isFinite(minStartedSeq)) return undefined;
  return {
    afterSeq: SequenceNumber.make(Math.max(0, minStartedSeq - 1)),
    openRunIds,
  };
};

const modelSlice = ({
  messages,
  context,
  compactions,
  toolCalls,
  inferences,
  turns,
}: ReducedState) => ({ messages, context, compactions, toolCalls, inferences, turns });

const lifecycleSlice = ({
  commands,
  runs,
  recoveryContinuations,
  stopRequests,
  runSchedulingRequest,
  awaitingLease,
  lastLeaseRequestId,
  modelSelection,
  lastSeq,
}: ReducedState) => ({
  commands,
  runs,
  recoveryContinuations,
  stopRequests,
  lastSeq,
  ...(runSchedulingRequest === undefined ? {} : { runSchedulingRequest }),
  ...(awaitingLease === undefined ? {} : { awaitingLease }),
  ...(lastLeaseRequestId === undefined ? {} : { lastLeaseRequestId }),
  ...(modelSelection === undefined ? {} : { modelSelection }),
});

export type ModelContextSlice = ReturnType<typeof modelSlice>;
export type ActiveLifecycleSlice = ReturnType<typeof lifecycleSlice>;

// Internal writable source atoms kept private; public handles wrap them via Atom.readable so
// callers cannot cast and mutate framework state outside SessionState's append gate.
const modelSource = Atom.make<ModelContextSlice>(modelSlice(initialReducedState)).pipe(
  Atom.keepAlive,
);
const lifecycleSource = Atom.make<ActiveLifecycleSlice>(lifecycleSlice(initialReducedState)).pipe(
  Atom.keepAlive,
);
const budgetsSource = Atom.make<RunBudgets>(emptyRunBudgets).pipe(Atom.keepAlive);
const tokensSource = Atom.make<ReducedState["tokenConsumption"]>(
  initialReducedState.tokenConsumption,
).pipe(Atom.keepAlive);
const reducersSource = Atom.make<EDAReducerStateSnapshot>(new Map()).pipe(Atom.keepAlive);
const queueSource = Atom.make<CommandQueueSource>(initialReducedState).pipe(Atom.keepAlive);
const queues = Atom.make((get) => deriveCommandQueues(get(queueSource))).pipe(Atom.keepAlive);

const modelContextRead = Atom.readable((get) => get(modelSource)).pipe(Atom.keepAlive);
const activeLifecycleRead = Atom.readable((get) => get(lifecycleSource)).pipe(Atom.keepAlive);
const runBudgetsRead = Atom.readable((get) => get(budgetsSource)).pipe(Atom.keepAlive);
const tokenConsumptionRead = Atom.readable((get) => get(tokensSource)).pipe(Atom.keepAlive);
const reducerStatesRead = Atom.readable((get) => get(reducersSource)).pipe(Atom.keepAlive);
const pendingSteersRead = Atom.make((get) => get(queues).pendingSteers).pipe(Atom.keepAlive);
const reducedStateRead = Atom.make((get): ReducedState => ({
  ...get(lifecycleSource),
  ...get(modelSource),
  tokenConsumption: get(tokensSource),
  commandQueues: get(queues),
})).pipe(Atom.keepAlive);

const slice = Atom.family(<A>(reducer: EDAReducer<A>) =>
  Atom.make((get) => getEDAReducerState(get(reducerStatesRead), reducer)).pipe(Atom.setIdleTTL(0)),
);
const commandFamily = Atom.family((id: CommandId) =>
  Atom.make((get) => get(activeLifecycleRead).commands.get(id)).pipe(Atom.setIdleTTL(0)),
);

/** Read-only `effect/reactivity` atom handles shared across sessions; values live per-registry. */
export const sessionAtoms = {
  slice,
  commandFamily,
  modelContext: modelContextRead,
  activeLifecycle: activeLifecycleRead,
  runBudgets: runBudgetsRead,
  tokenConsumption: tokenConsumptionRead,
  reducerStates: reducerStatesRead,
  commandQueues: queues,
  pendingSteers: pendingSteersRead,
  reducedState: reducedStateRead,
} as const;
export type EDASessionAtoms = typeof sessionAtoms;
export type EDASessionRegistry = Pick<AtomRegistry.AtomRegistry, "get" | "mount" | "subscribe">;

/** @internal Publish committed slices synchronously inside SessionState's append gate. */
export const publishSessionAtoms = (
  registry: AtomRegistry.AtomRegistry,
  next: ReducedState,
  queuesDirty: boolean,
  runBudgets: RunBudgets,
  reducerStates: EDAReducerStateSnapshot,
  forceAll = false,
): ReducedState => {
  const prevModel = registry.get(modelSource);
  const prevLifecycle = registry.get(lifecycleSource);
  const prevTokens = registry.get(tokensSource);
  const prevBudgets = registry.get(budgetsSource);
  const prevReducers = registry.get(reducersSource);
  Atom.batch(() => {
    if (
      forceAll ||
      prevModel.messages !== next.messages ||
      prevModel.context !== next.context ||
      prevModel.toolCalls !== next.toolCalls ||
      prevModel.inferences !== next.inferences ||
      prevModel.turns !== next.turns ||
      prevModel.compactions !== next.compactions
    ) {
      registry.set(modelSource, modelSlice(next));
    }
    if (
      forceAll ||
      prevLifecycle.lastSeq !== next.lastSeq ||
      prevLifecycle.commands !== next.commands ||
      prevLifecycle.runs !== next.runs ||
      prevLifecycle.recoveryContinuations !== next.recoveryContinuations ||
      prevLifecycle.stopRequests !== next.stopRequests ||
      prevLifecycle.runSchedulingRequest !== next.runSchedulingRequest ||
      prevLifecycle.awaitingLease !== next.awaitingLease ||
      prevLifecycle.lastLeaseRequestId !== next.lastLeaseRequestId ||
      prevLifecycle.modelSelection !== next.modelSelection
    ) {
      registry.set(lifecycleSource, lifecycleSlice(next));
    }
    if (forceAll || queuesDirty) {
      registry.set(queueSource, {
        commands: next.commands,
        runs: next.runs,
        messages: next.messages,
        ...(next.awaitingLease === undefined ? {} : { awaitingLease: next.awaitingLease }),
      });
    }
    if (forceAll || prevTokens !== next.tokenConsumption) {
      registry.set(tokensSource, next.tokenConsumption);
    }
    if (forceAll || prevBudgets !== runBudgets) {
      registry.set(budgetsSource, runBudgets);
    }
    if (forceAll || prevReducers !== reducerStates) {
      registry.set(reducersSource, reducerStates);
    }
  });
  return registry.get(sessionAtoms.reducedState);
};
