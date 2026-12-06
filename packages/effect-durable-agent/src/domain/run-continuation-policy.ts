import type { PendingSteeringMessage, PendingUserMessage } from "./command-queues";
import type { ReducedState, ToolCallRecord } from "./reduced-state";
import type { RunId, TurnId } from "../types/core";
import { FailurePayload } from "../types/events";

/** Decision for a completed turn before `SessionState` terminalizes its run. */
export type RunContinuationDecision =
  | {
      /** Continue the same run with all steering messages eligible at this boundary. */
      readonly _tag: "ContinueWithSteering";
      readonly steerings: ReadonlyArray<PendingUserMessage | PendingSteeringMessage>;
    }
  | {
      /** Continue the same run because the latest turn produced durable tool feedback. */
      readonly _tag: "ContinueWithToolFeedback";
    }
  | {
      /** Fail the run from a continuation policy terminal condition. */
      readonly _tag: "FailRun";
      readonly error: FailurePayload;
    }
  | {
      /** No steering is pending for the run, so it may be completed. */
      readonly _tag: "CompleteRun";
    };

/** Default maximum consecutive rejection-only turns allowed before failing a run. */
export const defaultMaxConsecutiveToolRejectionCorrections = 2;

/** Default run-wide cap on rejection-only turns before failing a run. */
export const defaultMaxTotalToolRejectionCorrections = 5;

/**
 * Decide whether a completed turn should continue its run before run terminalization.
 *
 * All eligible steering messages are selected together at the boundary.
 */
export const decideRunContinuation = (input: {
  readonly runId: RunId;
  readonly turnId: TurnId;
  readonly state: ReducedState;
  /** Maximum consecutive rejection-only turns allowed per run. Defaults to `2`. */
  readonly maxToolRejectionCorrections?: number;
  /** Maximum total rejection-only turns allowed across the run. Defaults to `5`. */
  readonly maxTotalToolRejectionCorrections?: number;
  /** Total rejection-only turns recorded across the run (survives compaction). */
  readonly rejectedTurnCount?: number;
  /** Consecutive rejection-only turns ending at `turnId` (survives compaction). */
  readonly consecutiveRejectedTurnCount?: number;
}): RunContinuationDecision => {
  const currentTurnTools = toolCallsForTurn(input.state, input.runId, input.turnId);
  const created = currentTurnTools.filter((tool) => tool.decision?._tag === "Created");
  const rejected = currentTurnTools.filter((tool) => tool.decision?._tag === "Rejected");
  const providerExecuted = created.find(
    (tool) => tool.decision?._tag === "Created" && tool.decision.providerExecuted,
  );
  if (providerExecuted !== undefined) {
    return {
      _tag: "FailRun",
      error: FailurePayload.make({
        message: `Provider-executed tool calls are unsupported: ${providerExecuted.decision?.toolName}`,
        code: "tool.unsupported_provider_executed",
        details: { toolCallId: providerExecuted.toolCallId },
      }),
    };
  }

  if (rejected.length > 0 && created.length === 0) {
    const consecutiveLimit =
      input.maxToolRejectionCorrections ?? defaultMaxConsecutiveToolRejectionCorrections;
    const totalLimit =
      input.maxTotalToolRejectionCorrections ?? defaultMaxTotalToolRejectionCorrections;
    const counts =
      input.rejectedTurnCount === undefined || input.consecutiveRejectedTurnCount === undefined
        ? countRejectionOnlyTurns(input.state, input.runId)
        : undefined;
    const totalRejectedTurns = input.rejectedTurnCount ?? counts?.total ?? 0;
    const consecutiveRejectedTurns =
      input.consecutiveRejectedTurnCount ??
      (input.rejectedTurnCount !== undefined
        ? input.rejectedTurnCount
        : (counts?.consecutive ?? 0));
    if (consecutiveRejectedTurns > consecutiveLimit || totalRejectedTurns > totalLimit) {
      return {
        _tag: "FailRun",
        error: FailurePayload.make({
          message: "tool rejection correction exhausted",
          code: "tool.rejection_correction_exhausted",
          details: {
            limit: consecutiveRejectedTurns > consecutiveLimit ? consecutiveLimit : totalLimit,
            consecutiveLimit,
            totalLimit,
            consecutiveRejectedTurns,
            totalRejectedTurns,
            rejectedToolCallIds: rejected.map((tool) => tool.toolCallId),
          },
        }),
      };
    }
  }

  const toolFeedbackReady =
    rejected.length > 0 ||
    created.some((tool) => tool.decision?._tag === "Created" && tool.terminal !== undefined);
  if (toolFeedbackReady) {
    const steerings = pendingSteerings(input.state, input.runId);
    return steerings.length === 0
      ? { _tag: "ContinueWithToolFeedback" }
      : { _tag: "ContinueWithSteering", steerings };
  }

  const steerings = pendingSteerings(input.state, input.runId);
  return steerings.length === 0
    ? { _tag: "CompleteRun" }
    : { _tag: "ContinueWithSteering", steerings };
};

/** Steering messages pending for a run, in effective order. */
export const pendingSteerings = (
  state: ReducedState,
  runId: RunId,
): ReadonlyArray<PendingUserMessage | PendingSteeringMessage> => {
  const current = state.commandQueues.pendingSteers.filter(
    (message) => message.targetRunId === undefined || message.targetRunId === runId,
  );
  const currentIds = new Set(current.map((message) => message.messageId));
  const legacy = (state.commandQueues.steeringByRun.get(runId) ?? []).filter(
    (message) => !currentIds.has(message.messageId),
  );
  return [...current, ...legacy].sort(
    (left, right) =>
      ("effectiveSeq" in left ? left.effectiveSeq : left.queuedSeq) -
      ("effectiveSeq" in right ? right.effectiveSeq : right.queuedSeq),
  );
};

const toolCallsForTurn = (
  state: ReducedState,
  runId: RunId,
  turnId: TurnId,
): ReadonlyArray<ToolCallRecord> =>
  Array.from(state.toolCalls.values()).filter(
    (tool) => tool.decision?.runId === runId && tool.decision.turnId === turnId,
  );

const countRejectionOnlyTurns = (
  state: ReducedState,
  runId: RunId,
): { readonly total: number; readonly consecutive: number } => {
  const turnStats = new Map<
    TurnId,
    { orderSeq: number; hasCreated: boolean; hasRejected: boolean }
  >();
  for (const turn of state.turns.values()) {
    if (turn.runId !== runId) continue;
    turnStats.set(turn.turnId, {
      orderSeq: turn.startedSeq,
      hasCreated: false,
      hasRejected: false,
    });
  }
  for (const tool of state.toolCalls.values()) {
    const decision = tool.decision;
    if (decision === undefined || decision.runId !== runId) continue;
    const current = turnStats.get(decision.turnId) ?? {
      orderSeq: decision.seq,
      hasCreated: false,
      hasRejected: false,
    };
    if (decision._tag === "Created" && !decision.providerExecuted) {
      current.hasCreated = true;
    } else if (decision._tag === "Rejected") {
      current.hasRejected = true;
    }
    turnStats.set(decision.turnId, current);
  }
  const ordered = Array.from(turnStats.values()).sort((a, b) => a.orderSeq - b.orderSeq);
  let total = 0;
  let consecutive = 0;
  for (const stat of ordered) {
    if (stat.hasRejected && !stat.hasCreated) {
      total += 1;
      consecutive += 1;
    } else {
      consecutive = 0;
    }
  }
  return { total, consecutive };
};
