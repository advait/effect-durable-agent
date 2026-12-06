import { ReducedStateSchema } from "./reduced-state-schema";
import {
  AwaitingLeaseRecord,
  RunSchedulingRequest,
  RunSchedulingRequestRecord,
} from "./run-scheduling";
import { interpretLegacyAttemptForReduction } from "../types/events/durable";
import * as Schema from "effect/Schema";
import type * as Prompt from "effect/ai/Prompt";
import { addModelUsage, TokenConsumptionState } from "./model-usage";
export { type TokenUsageTotals, TokenConsumptionState } from "./model-usage";

import { assertNever } from "./assert-never";
import { deriveCommandQueues, emptyCommandQueues } from "./command-queues";
import {
  InferenceId,
  LeaseRequestId,
  LeaseToken,
  CommandId,
  CompactionId,
  ContextVersion,
  MessageId,
  RunId,
  SequenceNumber,
  SummaryId,
  ToolCallId,
  TurnId,
} from "../types/core";
import {
  assistantMessageCommittedEventType,
  assistantMessageImportedEventType,
  assistantPartialCommittedEventType,
  baseStateCreatedEventType,
  baseStateFailedEventType,
  baseStateRequestedEventType,
  commandAdmittedEventType,
  commandCancelledEventType,
  commandCompletedEventType,
  commandFailedEventType,
  commandStartedEventType,
  compactionCompletedEventType,
  compactionFailedEventType,
  compactionRequestedEventType,
  compactionStartedEventType,
  contextProjectedEventType,
  effectDurableAgentNamespace,
  contextRebasedEventType,
  inferenceCompletedEventType,
  inferenceFailedEventType,
  inferenceStartedEventType,
  runCompletedEventType,
  runFailedEventType,
  runInterruptedEventType,
  runStartedEventType,
  runSchedulingRequestedEventType,
  runSchedulingDeliveredEventType,
  runSchedulingInvalidatedEventType,
  runSchedulingGrantedEventType,
  runLeaseAwaitedEventType,
  runLeaseCancelledEventType,
  sessionConfiguredEventType,
  deciderAcceptedEventType,
  stopTurnAppliedEventType,
  stopTurnRequestedEventType,
  steeringMessageCancelledEventType,
  steeringMessageQueuedEventType,
  userMessageSubmittedEventType,
  userMessagePromotedEventType,
  userMessageCancelledEventType,
  messageQueuePausedEventType,
  pendingMessagesPausedEventType,
  recoveryCompletedEventType,
  summaryCreatedEventType,
  systemMessageCommittedEventType,
  toolCallCompletedEventType,
  toolCallCreatedEventType,
  toolCallFailedEventType,
  toolCallRejectedEventType,
  toolCallStartedEventType,
  turnCompletedEventType,
  turnFailedEventType,
  turnStartedEventType,
  turnStoppedEventType,
  userMessageCommittedEventType,
} from "../types/events";
import { type EDACommand as EDACommandValue, type UserMessageContent } from "../types/commands";
import type {
  AssistantMessageContent,
  EDAEventTrace,
  EDARunTrace,
  FailurePayload,
  ProviderPartId,
  RecoveryContinuation,
  SystemPromptText,
  ToolName,
  UsagePayload,
  ModelSelectionPayload,
} from "../types/events";
import type { CommittedDurableEvent } from "../services/session-store";

/** Failure payload paired with the durable sequence that recorded it. */
export type LifecycleFailure = {
  readonly seq: SequenceNumber;
  readonly error: FailurePayload;
};

/** Terminal command state folded from command lifecycle events. */
export type CommandTerminal =
  | { readonly _tag: "Completed"; readonly seq: SequenceNumber }
  | { readonly _tag: "Failed"; readonly seq: SequenceNumber; readonly error: FailurePayload }
  | { readonly _tag: "Cancelled"; readonly seq: SequenceNumber; readonly reason: string };

/** Durable command lifecycle projection used for scheduling and recovery. */
export interface CommandRecord {
  readonly commandId: CommandId;
  readonly command?: EDACommandValue;
  readonly admittedSeq?: SequenceNumber;
  readonly admissionTrace?: EDAEventTrace;
  readonly startedSeq?: SequenceNumber;
  readonly terminal?: CommandTerminal;
  /** Consecutive startup recoveries for this command without forward progress (`TurnCompleted` or `ToolCallCompleted`). */
  readonly consecutiveRecoveries?: number;
}

/** Terminal run state folded from run lifecycle events. */
export type RunTerminal =
  | { readonly _tag: "Completed"; readonly seq: SequenceNumber }
  | { readonly _tag: "Failed"; readonly seq: SequenceNumber; readonly error: FailurePayload }
  | { readonly _tag: "Interrupted"; readonly seq: SequenceNumber; readonly reason: string };

/** Common wall-clock lifecycle timing folded from durable event envelopes. */
export interface LifecycleTiming {
  readonly startedAtMs?: number;
  readonly terminalAtMs?: number;
  readonly durationMs?: number;
}

/** Durable run lifecycle projection tying one run to its owning command ids. */
export interface RunRecord extends LifecycleTiming {
  readonly modelSelection?: ModelSelectionPayload;
  readonly runId: RunId;
  readonly commandIds: ReadonlyArray<CommandId>;
  readonly startedSeq: SequenceNumber;
  readonly trace: EDARunTrace;
  readonly terminal?: RunTerminal;
  readonly leaseToken?: LeaseToken;
  readonly leaseRequestId?: LeaseRequestId;
}

/** Terminal turn state folded from turn lifecycle events. */
export type TurnTerminal =
  | { readonly _tag: "Completed"; readonly seq: SequenceNumber; readonly usage?: UsagePayload }
  | { readonly _tag: "Failed"; readonly seq: SequenceNumber; readonly error: FailurePayload }
  | { readonly _tag: "Stopped"; readonly seq: SequenceNumber; readonly reason: string };

/** Durable turn lifecycle projection nested under a run. */
export interface TurnRecord extends LifecycleTiming {
  readonly runId: RunId;
  readonly turnId: TurnId;
  readonly startedSeq: SequenceNumber;
  readonly terminal?: TurnTerminal;
}

/** Terminal inference state folded from inference lifecycle events. */
export type InferenceTerminal =
  | { readonly _tag: "Completed"; readonly seq: SequenceNumber; readonly usage?: UsagePayload }
  | { readonly _tag: "Failed"; readonly seq: SequenceNumber; readonly error: FailurePayload };

/** Durable model-inference lifecycle projection nested under a turn. */
export interface InferenceRecord extends LifecycleTiming {
  readonly runId: RunId;
  readonly turnId: TurnId;
  readonly inferenceId: InferenceId;
  readonly startedSeq: SequenceNumber;
  readonly terminal?: InferenceTerminal;
}

/** Durable decision produced after a model inference seals final tool calls. */
export type ToolDecision =
  | {
      readonly _tag: "Created";
      readonly seq: SequenceNumber;
      readonly runId: RunId;
      readonly turnId: TurnId;
      readonly inferenceId: InferenceId;
      readonly providerPartId: ProviderPartId;
      readonly toolName: ToolName;
      readonly params: unknown;
      readonly providerExecuted: boolean;
      readonly promptPart?: Prompt.ToolCallPart;
    }
  | {
      readonly _tag: "Rejected";
      readonly seq: SequenceNumber;
      readonly runId: RunId;
      readonly turnId: TurnId;
      readonly inferenceId: InferenceId;
      readonly providerPartId: ProviderPartId;
      readonly toolName: ToolName;
      readonly reason: "unknown-tool" | "invalid-params";
      readonly modelFeedback: string;
      readonly promptPart?: Prompt.ToolResultPart;
    };

/** Terminal framework-owned tool-call execution state. */
export type ToolTerminal =
  | {
      readonly _tag: "Completed";
      readonly seq: SequenceNumber;
      readonly result: unknown;
      readonly promptPart?: Prompt.ToolResultPart;
    }
  | {
      readonly _tag: "Failed";
      readonly seq: SequenceNumber;
      readonly error: FailurePayload;
      readonly promptPart?: Prompt.ToolResultPart;
    };

/** Durable tool-call projection from decision through execution terminal. */
export interface ToolCallRecord extends LifecycleTiming {
  readonly toolCallId: ToolCallId;
  readonly decision?: ToolDecision;
  /** First start; `startedAtMs` is its time. Later attempts keep both. */
  readonly startedSeq?: SequenceNumber;
  /** Latest execution attempt (1 when only the first start is recorded). */
  readonly attempt?: number;
  readonly terminal?: ToolTerminal;
}

/** Durable message-like facts folded from the event log. */
export type MessageRecord =
  | {
      readonly _tag: "System";
      readonly messageId: MessageId;
      readonly content: SystemPromptText;
      readonly createdAtMs?: number;
      readonly seq: SequenceNumber;
    }
  | {
      readonly _tag: "User";
      readonly messageId: MessageId;
      readonly commandId: CommandId;
      readonly content: UserMessageContent;
      readonly createdAtMs?: number;
      readonly seq: SequenceNumber;
      /** Present for admission-time message entities; absent on legacy committed users. */
      readonly requestedDisposition?: "queue" | "steer";
      readonly disposition?: "queue" | "steer";
      readonly promotedSeq?: SequenceNumber;
      readonly pausedSeq?: SequenceNumber;
      readonly pausedByCommandId?: CommandId;
      readonly consumedSeq?: SequenceNumber;
      readonly consumedTurnId?: TurnId;
      readonly cancelledSeq?: SequenceNumber;
      readonly cancelledByCommandId?: CommandId;
      readonly cancellationReason?: string;
    }
  | {
      readonly _tag: "Steering";
      readonly messageId: MessageId;
      readonly commandId: CommandId;
      readonly runId: RunId;
      readonly content: UserMessageContent;
      readonly createdAtMs?: number;
      readonly seq: SequenceNumber;
      readonly promotedSeq?: SequenceNumber;
      readonly consumedSeq?: SequenceNumber;
      readonly consumedTurnId?: TurnId;
      readonly cancelledSeq?: SequenceNumber;
      readonly cancelledByCommandId?: CommandId;
      readonly cancellationReason?: string;
      readonly pausedSeq?: SequenceNumber;
      readonly pausedByCommandId?: CommandId;
    }
  | {
      readonly _tag: "Assistant";
      readonly messageId: MessageId;
      readonly runId: RunId;
      readonly turnId: TurnId;
      readonly inferenceId: InferenceId;
      /** True when the assistant message originated outside this EDA session. */
      readonly imported?: true;
      readonly content: AssistantMessageContent;
      readonly createdAtMs?: number;
      readonly promptParts?: ReadonlyArray<Prompt.AssistantMessagePart>;
      readonly seq: SequenceNumber;
    }
  | {
      readonly _tag: "AssistantPartial";
      readonly messageId: MessageId;
      readonly runId: RunId;
      readonly turnId: TurnId;
      readonly inferenceId: InferenceId;
      readonly content: AssistantMessageContent;
      readonly createdAtMs?: number;
      readonly promptParts?: ReadonlyArray<Prompt.AssistantMessagePart>;
      readonly reason: string;
      readonly seq: SequenceNumber;
    };

/** Terminal compaction state folded from compaction lifecycle events. */
export type CompactionTerminal =
  | { readonly _tag: "Completed"; readonly seq: SequenceNumber }
  | { readonly _tag: "Failed"; readonly seq: SequenceNumber; readonly error: FailurePayload };

/** Durable compaction lifecycle projection and its produced summary cursor. */
export interface CompactionRecord {
  readonly compactionId: CompactionId;
  readonly requestedSeq?: SequenceNumber;
  readonly startedSeq?: SequenceNumber;
  readonly summaryCreatedSeq?: SequenceNumber;
  readonly summaryId?: SummaryId;
  readonly sourceFromSeq?: SequenceNumber;
  readonly sourceToSeq?: SequenceNumber;
  readonly rebasedSeq?: SequenceNumber;
  readonly contextVersion?: ContextVersion;
  readonly terminal?: CompactionTerminal;
}

/** Current model-context version and summary selected by compaction. */
export interface ContextRecord {
  readonly version: ContextVersion;
  readonly currentSummaryId?: SummaryId;
}

/** Durable StopTurn request and the lifecycle boundary it eventually applied to. */
export interface StopRequestRecord {
  readonly commandId: CommandId;
  readonly requestedSeq: SequenceNumber;
  readonly requestedRunId?: RunId;
  readonly requestedTurnId?: TurnId;
  readonly appliedSeq?: SequenceNumber;
  readonly appliedRunId?: RunId;
  readonly appliedTurnId?: TurnId;
  readonly appliedInferenceId?: InferenceId;
}

/** Admitted command that has not yet crossed the `CommandStarted` boundary. */
export interface PendingCommand {
  /** Lifecycle ID for the admitted command. */
  readonly commandId: CommandId;
  /** Typed command payload admitted durably. */
  readonly command: EDACommandValue;
  /** Admission sequence used for deterministic FIFO/control ordering. */
  readonly admittedSeq: SequenceNumber;
  /** Trace context captured at the durable command admission boundary. */
  readonly admissionTrace?: EDAEventTrace;
}

/** Started command without a terminal command boundary, optionally tied to an open run. */
export interface ActiveCommandEvidence {
  readonly commandId: CommandId;
  readonly runId?: RunId;
}

/** Active run/turn/inference identity derived from unfinished lifecycle records. */
export type ActiveTurnIdentity = {
  readonly runId: RunId;
  readonly turnId: TurnId;
  readonly inferenceId?: InferenceId;
};

/** Canonical durable replay product used by queries, recovery, and scheduling. */
export type ReducedState = typeof ReducedStateSchema.Type;

/** Durable recovery continuation plus the sequence of its completion barrier. */
export interface RecoveryContinuationRecord extends RecoveryContinuation {
  readonly seq: SequenceNumber;
}

/** Unfinished lifecycle records requiring deterministic startup recovery. */
export interface RecoverableWork {
  readonly activeCommands: ReadonlyArray<CommandRecord>;
  readonly activeRuns: ReadonlyArray<RunRecord>;
  readonly activeTurns: ReadonlyArray<TurnRecord>;
  readonly activeInferences: ReadonlyArray<InferenceRecord>;
  readonly openToolCalls: ReadonlyArray<ToolCallRecord>;
  readonly runningToolCalls: ReadonlyArray<ToolCallRecord>;
  readonly pendingStopRequests: ReadonlyArray<StopRequestRecord>;
  readonly openCompactions: ReadonlyArray<CompactionRecord>;
}

const emptyTokenConsumptionState: TokenConsumptionState = {
  byModel: [],
};

/** Empty durable replay state before any session event has committed. */
export const initialReducedState: ReducedState = {
  lastSeq: SequenceNumber.make(0),
  commands: new Map(),
  runs: new Map(),
  recoveryContinuations: new Map(),
  turns: new Map(),
  inferences: new Map(),
  toolCalls: new Map(),
  messages: new Map(),
  stopRequests: new Map(),
  compactions: new Map(),
  context: { version: ContextVersion.make(0) },
  tokenConsumption: emptyTokenConsumptionState,
  commandQueues: emptyCommandQueues,
};

/** Reserved reducer checkpoint name for the framework-owned `ReducedState`. */
export const frameworkReducedStateReducerName = "_eda.framework.reduced-state";

/** Schema version for the framework-owned `ReducedState` checkpoint payload. */
export const frameworkReducedStateReducerSchemaVersion = 10;

/** JSON payload stored for the framework-owned reduced-state reducer checkpoint. */
export type ReducedStateCheckpointCommandRecord = Omit<CommandRecord, "command">;

type SystemMessageRecord = Extract<MessageRecord, { readonly _tag: "System" }>;
type UserMessageRecord = Extract<MessageRecord, { readonly _tag: "User" }>;
type SteeringMessageRecord = Extract<MessageRecord, { readonly _tag: "Steering" }>;
type AssistantMessageRecord = Extract<MessageRecord, { readonly _tag: "Assistant" }>;
type AssistantPartialMessageRecord = Extract<MessageRecord, { readonly _tag: "AssistantPartial" }>;

export type ReducedStateCheckpointMessageRecord =
  | Omit<SystemMessageRecord, "content">
  | Omit<UserMessageRecord, "content">
  | Omit<SteeringMessageRecord, "content">
  | Omit<AssistantMessageRecord, "content" | "promptParts">
  | Omit<AssistantPartialMessageRecord, "content" | "promptParts">;

type CreatedToolDecision = Extract<ToolDecision, { readonly _tag: "Created" }>;
type RejectedToolDecision = Extract<ToolDecision, { readonly _tag: "Rejected" }>;
type CompletedToolTerminal = Extract<ToolTerminal, { readonly _tag: "Completed" }>;
type FailedToolTerminal = Extract<ToolTerminal, { readonly _tag: "Failed" }>;

export type ReducedStateCheckpointToolDecision =
  | Omit<CreatedToolDecision, "params" | "promptPart">
  | Omit<RejectedToolDecision, "promptPart">;

export type ReducedStateCheckpointToolTerminal =
  | Omit<CompletedToolTerminal, "result" | "promptPart">
  | Omit<FailedToolTerminal, "error" | "promptPart">;

export interface ReducedStateCheckpointToolCallRecord extends Omit<
  ToolCallRecord,
  "decision" | "terminal"
> {
  readonly decision?: ReducedStateCheckpointToolDecision;
  readonly terminal?: ReducedStateCheckpointToolTerminal;
}

export interface ReducedStateCheckpointPayload {
  readonly runSchedulingRequest?: RunSchedulingRequestRecord;
  readonly awaitingLease?: AwaitingLeaseRecord;
  readonly lastLeaseRequestId?: LeaseRequestId;
  readonly modelSelection?: ModelSelectionPayload;
  readonly lastSeq: SequenceNumber;
  readonly commands: ReadonlyArray<readonly [CommandId, ReducedStateCheckpointCommandRecord]>;
  readonly runs: ReadonlyArray<readonly [RunId, RunRecord]>;
  readonly recoveryContinuations?: ReadonlyArray<readonly [RunId, RecoveryContinuationRecord]>;
  readonly turns: ReadonlyArray<readonly [TurnId, TurnRecord]>;
  readonly inferences: ReadonlyArray<readonly [InferenceId, InferenceRecord]>;
  readonly toolCalls: ReadonlyArray<readonly [ToolCallId, ReducedStateCheckpointToolCallRecord]>;
  readonly messages: ReadonlyArray<readonly [MessageId, ReducedStateCheckpointMessageRecord]>;
  readonly stopRequests: ReadonlyArray<readonly [CommandId, StopRequestRecord]>;
  readonly compactions: ReadonlyArray<readonly [CompactionId, CompactionRecord]>;
  readonly context: ContextRecord;
  readonly tokenConsumption?: TokenConsumptionState;
}

/** Encode the framework reducer state into a pointer-based JSON-safe checkpoint payload. */
export const encodeReducedStateCheckpoint = (
  state: ReducedState,
): ReducedStateCheckpointPayload => ({
  lastSeq: state.lastSeq,
  ...(state.runSchedulingRequest === undefined
    ? {}
    : { runSchedulingRequest: state.runSchedulingRequest }),
  ...(state.awaitingLease === undefined ? {} : { awaitingLease: state.awaitingLease }),
  ...(state.lastLeaseRequestId === undefined
    ? {}
    : { lastLeaseRequestId: state.lastLeaseRequestId }),
  ...(state.modelSelection === undefined ? {} : { modelSelection: state.modelSelection }),
  commands: Array.from(state.commands.entries()).map(([commandId, record]) => [
    commandId,
    encodeCheckpointCommandRecord(record),
  ]),
  runs: Array.from(state.runs.entries()),
  recoveryContinuations: Array.from(state.recoveryContinuations.entries()),
  turns: Array.from(state.turns.entries()),
  inferences: Array.from(state.inferences.entries()),
  toolCalls: Array.from(state.toolCalls.entries()).map(([toolCallId, record]) => [
    toolCallId,
    encodeCheckpointToolCallRecord(record),
  ]),
  messages: Array.from(state.messages.entries()).map(([messageId, record]) => [
    messageId,
    encodeCheckpointMessageRecord(record),
  ]),
  stopRequests: Array.from(state.stopRequests.entries()),
  compactions: Array.from(state.compactions.entries()),
  context: state.context,
  tokenConsumption: state.tokenConsumption,
});

/** Event-log positions required to hydrate a pointer-based framework checkpoint. */
export const reducedStateCheckpointEventSeqs = (
  payload: unknown,
): ReadonlyArray<SequenceNumber> => {
  const checkpoint = payload as ReducedStateCheckpointPayload;
  const seqs: Array<SequenceNumber> = [];
  for (const [, record] of checkpoint.commands ?? []) {
    if (record.admittedSeq !== undefined) {
      seqs.push(record.admittedSeq);
    }
  }
  for (const [, record] of checkpoint.messages ?? []) {
    seqs.push(record.seq);
  }
  for (const [, record] of checkpoint.toolCalls ?? []) {
    if (record.decision !== undefined) {
      seqs.push(record.decision.seq);
    }
    if (
      record.terminal !== undefined &&
      (record.terminal._tag === "Completed" || record.terminal._tag === "Failed")
    ) {
      seqs.push(record.terminal.seq);
    }
  }
  return uniqueSequenceNumbers(seqs);
};

/** Decode the framework reducer checkpoint and rebuild derived scheduler queues. */
export const decodeReducedStateCheckpoint = (
  payload: unknown,
  referencedEvents: ReadonlyArray<CommittedDurableEvent>,
): ReducedState => {
  const checkpoint = payload as ReducedStateCheckpointPayload;
  const eventsBySeq = committedEventMapBySeq(referencedEvents);
  const commands = decodeCheckpointCommandRecords(checkpoint.commands ?? [], eventsBySeq);
  const runs = new Map(checkpoint.runs ?? []);
  const messages = decodeCheckpointMessageRecords(checkpoint.messages ?? [], eventsBySeq);
  const awaitingLease =
    checkpoint.awaitingLease === undefined
      ? undefined
      : Schema.decodeUnknownSync(AwaitingLeaseRecord)(checkpoint.awaitingLease);
  const lastLeaseRequestId =
    checkpoint.lastLeaseRequestId === undefined
      ? undefined
      : Schema.decodeUnknownSync(LeaseRequestId)(checkpoint.lastLeaseRequestId);
  return {
    lastSeq: SequenceNumber.make(Number(checkpoint.lastSeq ?? 0)),
    ...(checkpoint.runSchedulingRequest === undefined
      ? {}
      : {
          runSchedulingRequest: Schema.decodeUnknownSync(RunSchedulingRequestRecord)(
            checkpoint.runSchedulingRequest,
          ),
        }),
    ...(awaitingLease === undefined ? {} : { awaitingLease }),
    ...(lastLeaseRequestId === undefined ? {} : { lastLeaseRequestId }),
    ...(checkpoint.modelSelection === undefined
      ? {}
      : { modelSelection: checkpoint.modelSelection }),
    commands,
    runs,
    recoveryContinuations: new Map(checkpoint.recoveryContinuations ?? []),
    turns: new Map(checkpoint.turns ?? []),
    inferences: new Map(checkpoint.inferences ?? []),
    toolCalls: decodeCheckpointToolCallRecords(checkpoint.toolCalls ?? [], eventsBySeq),
    messages,
    stopRequests: new Map(checkpoint.stopRequests ?? []),
    compactions: new Map(checkpoint.compactions ?? []),
    context: checkpoint.context ?? { version: ContextVersion.make(0) },
    tokenConsumption: decodeTokenConsumptionState(checkpoint.tokenConsumption),
    commandQueues: deriveCommandQueues({
      commands,
      runs,
      messages,
      ...(awaitingLease === undefined ? {} : { awaitingLease }),
    }),
  };
};

const encodeCheckpointCommandRecord = (
  record: CommandRecord,
): ReducedStateCheckpointCommandRecord => {
  const { command: _command, ...checkpoint } = record;
  return checkpoint;
};

const encodeCheckpointMessageRecord = (
  record: MessageRecord,
): ReducedStateCheckpointMessageRecord => {
  switch (record._tag) {
    case "System": {
      const { content: _content, ...checkpoint } = record;
      return checkpoint;
    }
    case "User": {
      const { content: _content, ...checkpoint } = record;
      return checkpoint;
    }
    case "Steering": {
      const { content: _content, ...checkpoint } = record;
      return checkpoint;
    }
    case "Assistant": {
      const { content: _content, promptParts: _promptParts, ...checkpoint } = record;
      return checkpoint;
    }
    case "AssistantPartial": {
      const { content: _content, promptParts: _promptParts, ...checkpoint } = record;
      return checkpoint;
    }
    default:
      return assertNever(record, "checkpoint message record");
  }
};

const encodeCheckpointToolCallRecord = (
  record: ToolCallRecord,
): ReducedStateCheckpointToolCallRecord => ({
  toolCallId: record.toolCallId,
  ...(record.decision === undefined
    ? {}
    : { decision: encodeCheckpointToolDecision(record.decision) }),
  ...(record.durationMs === undefined ? {} : { durationMs: record.durationMs }),
  ...(record.startedAtMs === undefined ? {} : { startedAtMs: record.startedAtMs }),
  ...(record.startedSeq === undefined ? {} : { startedSeq: record.startedSeq }),
  ...(record.attempt === undefined ? {} : { attempt: record.attempt }),
  ...(record.terminalAtMs === undefined ? {} : { terminalAtMs: record.terminalAtMs }),
  ...(record.terminal === undefined
    ? {}
    : { terminal: encodeCheckpointToolTerminal(record.terminal) }),
});

const encodeCheckpointToolDecision = (
  decision: ToolDecision,
): ReducedStateCheckpointToolDecision => {
  switch (decision._tag) {
    case "Created": {
      const { params: _params, promptPart: _promptPart, ...checkpoint } = decision;
      return checkpoint;
    }
    case "Rejected": {
      const { promptPart: _promptPart, ...checkpoint } = decision;
      return checkpoint;
    }
    default:
      return assertNever(decision, "checkpoint tool decision");
  }
};

const encodeCheckpointToolTerminal = (
  terminal: ToolTerminal,
): ReducedStateCheckpointToolTerminal => {
  switch (terminal._tag) {
    case "Completed": {
      const { result: _result, promptPart: _promptPart, ...checkpoint } = terminal;
      return checkpoint;
    }
    case "Failed": {
      const { error: _error, promptPart: _promptPart, ...checkpoint } = terminal;
      return checkpoint;
    }
    default:
      return assertNever(terminal, "checkpoint tool terminal");
  }
};

const decodeCheckpointCommandRecords = (
  records: ReducedStateCheckpointPayload["commands"],
  eventsBySeq: ReadonlyMap<number, CommittedDurableEvent>,
): ReadonlyMap<CommandId, CommandRecord> =>
  new Map(
    records.map(([commandId, record]) => {
      if (record.admittedSeq === undefined) {
        return [commandId, record];
      }
      const admitted = reduceSingleCheckpointEvent(
        eventsBySeq,
        record.admittedSeq,
        commandAdmittedEventType,
      ).commands.get(commandId);
      if (admitted?.command === undefined) {
        throw new Error(`Checkpoint command ${commandId} missing admission payload`);
      }
      return [commandId, { ...record, command: admitted.command }];
    }),
  );

const decodeCheckpointMessageRecords = (
  records: ReducedStateCheckpointPayload["messages"],
  eventsBySeq: ReadonlyMap<number, CommittedDurableEvent>,
): ReadonlyMap<MessageId, MessageRecord> =>
  new Map(
    records.map(([messageId, record]) => {
      const message = reduceSingleCheckpointEvent(
        eventsBySeq,
        record.seq,
        checkpointMessageEventType(record),
      ).messages.get(messageId);
      if (message === undefined) {
        throw new Error(`Checkpoint message ${messageId} missing message payload`);
      }
      return [messageId, { ...message, ...record } as MessageRecord];
    }),
  );

const decodeCheckpointToolCallRecords = (
  records: ReducedStateCheckpointPayload["toolCalls"],
  eventsBySeq: ReadonlyMap<number, CommittedDurableEvent>,
): ReadonlyMap<ToolCallId, ToolCallRecord> =>
  new Map(
    records.map(([toolCallId, record]) => [
      toolCallId,
      {
        toolCallId,
        ...(record.decision === undefined
          ? {}
          : { decision: decodeCheckpointToolDecision(toolCallId, record.decision, eventsBySeq) }),
        ...(record.durationMs === undefined ? {} : { durationMs: record.durationMs }),
        ...(record.startedAtMs === undefined ? {} : { startedAtMs: record.startedAtMs }),
        ...(record.startedSeq === undefined ? {} : { startedSeq: record.startedSeq }),
        ...(record.attempt === undefined ? {} : { attempt: record.attempt }),
        ...(record.terminalAtMs === undefined ? {} : { terminalAtMs: record.terminalAtMs }),
        ...(record.terminal === undefined
          ? {}
          : { terminal: decodeCheckpointToolTerminal(toolCallId, record.terminal, eventsBySeq) }),
      },
    ]),
  );

const decodeCheckpointToolDecision = (
  toolCallId: ToolCallId,
  decision: ReducedStateCheckpointToolDecision,
  eventsBySeq: ReadonlyMap<number, CommittedDurableEvent>,
): ToolDecision => {
  const hydrated = reduceSingleCheckpointEvent(
    eventsBySeq,
    decision.seq,
    decision._tag === "Created" ? toolCallCreatedEventType : toolCallRejectedEventType,
  ).toolCalls.get(toolCallId)?.decision;
  if (hydrated === undefined || hydrated._tag !== decision._tag) {
    throw new Error(`Checkpoint tool decision ${toolCallId} missing ${decision._tag} payload`);
  }
  return hydrated;
};

const decodeCheckpointToolTerminal = (
  toolCallId: ToolCallId,
  terminal: ReducedStateCheckpointToolTerminal,
  eventsBySeq: ReadonlyMap<number, CommittedDurableEvent>,
): ToolTerminal => {
  const hydrated = reduceSingleCheckpointEvent(
    eventsBySeq,
    terminal.seq,
    terminal._tag === "Completed" ? toolCallCompletedEventType : toolCallFailedEventType,
  ).toolCalls.get(toolCallId)?.terminal;
  if (hydrated === undefined || hydrated._tag !== terminal._tag) {
    throw new Error(`Checkpoint tool terminal ${toolCallId} missing ${terminal._tag} payload`);
  }
  return hydrated;
};

const checkpointMessageEventType = (record: ReducedStateCheckpointMessageRecord) => {
  switch (record._tag) {
    case "System":
      return systemMessageCommittedEventType;
    case "User":
      return record.requestedDisposition === undefined
        ? userMessageCommittedEventType
        : userMessageSubmittedEventType;
    case "Steering":
      return steeringMessageQueuedEventType;
    case "Assistant":
      return record.imported === true
        ? assistantMessageImportedEventType
        : assistantMessageCommittedEventType;
    case "AssistantPartial":
      return assistantPartialCommittedEventType;
    default:
      return assertNever(record, "checkpoint message type");
  }
};

const reduceSingleCheckpointEvent = (
  eventsBySeq: ReadonlyMap<number, CommittedDurableEvent>,
  seq: SequenceNumber,
  expectedType: string,
): ReducedState => {
  const event = eventsBySeq.get(Number(seq));
  if (event === undefined) {
    throw new Error(`Checkpoint reference seq ${seq} is missing`);
  }
  if (event.event.type !== expectedType) {
    throw new Error(
      `Checkpoint reference seq ${seq} expected ${expectedType}; got ${event.event.type}`,
    );
  }
  return foldReducedState(initialReducedState, [event]);
};

const committedEventMapBySeq = (
  events: ReadonlyArray<CommittedDurableEvent>,
): ReadonlyMap<number, CommittedDurableEvent> =>
  new Map(events.map((event) => [Number(event.position.seq), event]));

const uniqueSequenceNumbers = (
  seqs: ReadonlyArray<SequenceNumber>,
): ReadonlyArray<SequenceNumber> =>
  Array.from(new Set(seqs.map((seq) => Number(seq))))
    .sort((left, right) => left - right)
    .map((seq) => SequenceNumber.make(seq));

const decodeTokenConsumptionState = (
  value: TokenConsumptionState | undefined,
): TokenConsumptionState => value ?? emptyTokenConsumptionState;

/** Fold newly committed durable events into the v8-compatible replay state. */
export const foldReducedState = (
  state: ReducedState,
  committed: ReadonlyArray<CommittedDurableEvent>,
): ReducedState => foldFrameworkBatch(state, committed).state;

/** @internal Fold one batch with copy-on-write maps and selective queue-dirty tracking. */
export const foldFrameworkBatch = (
  state: ReducedState,
  committed: ReadonlyArray<CommittedDurableEvent>,
  options?: {
    readonly skipCommandQueues?: boolean;
    readonly onPrunedCommand?: (record: CommandRecord) => void;
  },
): { readonly state: ReducedState; readonly queuesDirty: boolean } => {
  if (committed.length === 0) {
    return { state, queuesDirty: false };
  }
  let lastSeq = state.lastSeq;
  let runSchedulingRequest = state.runSchedulingRequest;
  let awaitingLease = state.awaitingLease;
  let lastLeaseRequestId = state.lastLeaseRequestId;
  let modelSelection = state.modelSelection;
  const commands = new BatchMap(state.commands);
  const runs = new BatchMap(state.runs);
  const recoveryContinuations = new BatchMap(state.recoveryContinuations);
  const turns = new BatchMap(state.turns);
  const inferences = new BatchMap(state.inferences);
  const toolCalls = new BatchMap(state.toolCalls);
  const messages = new BatchMap(state.messages);
  const stopRequests = new BatchMap(state.stopRequests);
  const compactions = new BatchMap(state.compactions);
  let context = state.context;
  let tokenConsumption = state.tokenConsumption;
  let queueMessagesDirty = false;
  const setNonQueueMessage = (messageId: MessageId, record: MessageRecord) => {
    const existing = messages.get(messageId);
    if (existing?._tag === "User" || existing?._tag === "Steering") {
      queueMessagesDirty = true;
    }
    messages.set(messageId, record);
  };

  for (const entry of committed) {
    lastSeq = entry.position.seq;
    if (entry.event.namespace !== effectDurableAgentNamespace) {
      continue;
    }

    const event = interpretLegacyAttemptForReduction(entry.event);
    const seq = entry.position.seq;
    const eventCreatedAtMs = Number(event.createdAtMs);

    switch (event.type) {
      case runSchedulingRequestedEventType:
        runSchedulingRequest = Schema.decodeUnknownSync(RunSchedulingRequestRecord)({
          ...Schema.decodeUnknownSync(RunSchedulingRequest)(event.payload),
          requestedSeq: seq,
        });
        break;
      case runSchedulingDeliveredEventType:
        if (
          runSchedulingRequest !== undefined &&
          runSchedulingRequest.requestId === event.payload.requestId
        ) {
          runSchedulingRequest = { ...runSchedulingRequest, deliveredSeq: seq };
        }
        break;
      case runSchedulingInvalidatedEventType:
      case runSchedulingGrantedEventType:
        if (runSchedulingRequest?.requestId === event.payload.requestId)
          runSchedulingRequest = undefined;
        break;
      case runLeaseAwaitedEventType: {
        const { commandId, requestId, work, reason, details } = event.payload;
        awaitingLease = Schema.decodeUnknownSync(AwaitingLeaseRecord)({
          commandId,
          requestId,
          work,
          awaitedSeq: seq,
          awaitedAtMs: Number.isFinite(eventCreatedAtMs) ? eventCreatedAtMs : 0,
          ...(reason === undefined ? {} : { reason }),
          ...(details === undefined ? {} : { details }),
        });
        lastLeaseRequestId =
          lastLeaseRequestId === undefined
            ? requestId
            : LeaseRequestId.make(Math.max(lastLeaseRequestId, requestId));
        queueMessagesDirty = true;
        break;
      }
      case runLeaseCancelledEventType: {
        const { commandId, requestId } = event.payload;
        lastLeaseRequestId =
          lastLeaseRequestId === undefined
            ? requestId
            : LeaseRequestId.make(Math.max(lastLeaseRequestId, requestId));
        if (
          awaitingLease !== undefined &&
          (awaitingLease.requestId === requestId || awaitingLease.commandId === commandId)
        ) {
          awaitingLease = undefined;
          queueMessagesDirty = true;
        }
        break;
      }
      case commandAdmittedEventType: {
        const { command } = event.payload;
        const commandId = requireAdmittedCommandId(command);
        upsert(commands, commandId, { commandId }, (record) => ({
          ...record,
          admittedSeq: seq,
          admissionTrace: event.trace,
          command,
        }));
        break;
      }
      case commandStartedEventType: {
        const { commandId } = event.payload;
        upsert(commands, commandId, { commandId }, (record) => ({ ...record, startedSeq: seq }));
        break;
      }
      case commandCompletedEventType: {
        const { commandId } = event.payload;
        upsert(commands, commandId, { commandId }, (record) => ({
          ...record,
          terminal: { _tag: "Completed", seq } as CommandTerminal,
        }));
        pruneSupersededRecoveryAttempts(
          { runs, recoveryContinuations, turns, inferences, toolCalls, messages },
          commandId,
          seq,
          undefined,
          undefined,
          runSchedulingRequest?.work._tag === "Recovery"
            ? runSchedulingRequest.work.interruptedRunId
            : awaitingLease?.work._tag === "Recovery"
              ? awaitingLease.work.interruptedRunId
              : undefined,
        );
        break;
      }
      case commandFailedEventType: {
        const { commandId, error } = event.payload;
        upsert(commands, commandId, { commandId }, (record) => ({
          ...record,
          terminal: { _tag: "Failed", seq, error } as CommandTerminal,
        }));
        pruneSupersededRecoveryAttempts(
          { runs, recoveryContinuations, turns, inferences, toolCalls, messages },
          commandId,
          seq,
          undefined,
          undefined,
          runSchedulingRequest?.work._tag === "Recovery"
            ? runSchedulingRequest.work.interruptedRunId
            : awaitingLease?.work._tag === "Recovery"
              ? awaitingLease.work.interruptedRunId
              : undefined,
        );
        break;
      }
      case commandCancelledEventType: {
        const { commandId, reason } = event.payload;
        upsert(commands, commandId, { commandId }, (record) => ({
          ...record,
          terminal: { _tag: "Cancelled", seq, reason } as CommandTerminal,
        }));
        break;
      }
      case runStartedEventType: {
        const { runId, commandIds, trace, leaseToken, leaseRequestId } = event.payload;
        modelSelection ??= event.payload.modelSelection;
        if (leaseRequestId !== undefined) {
          lastLeaseRequestId =
            lastLeaseRequestId === undefined
              ? leaseRequestId
              : LeaseRequestId.make(Math.max(lastLeaseRequestId, leaseRequestId));
        }
        if (
          awaitingLease !== undefined &&
          (awaitingLease.requestId === leaseRequestId ||
            commandIds.includes(awaitingLease.commandId))
        ) {
          awaitingLease = undefined;
          queueMessagesDirty = true;
        }
        const terminal = runs.get(runId)?.terminal;
        runs.set(runId, {
          runId,
          commandIds,
          startedAtMs: eventCreatedAtMs,
          startedSeq: seq,
          trace,
          modelSelection: event.payload.modelSelection,
          ...(terminal === undefined ? {} : { terminal }),
          ...(leaseToken === undefined ? {} : { leaseToken }),
          ...(leaseRequestId === undefined ? {} : { leaseRequestId }),
        });
        break;
      }
      case runCompletedEventType: {
        const { runId } = event.payload;
        updateExisting(runs, runId, (record) => ({
          ...record,
          ...terminalTiming(record, eventCreatedAtMs),
          terminal: { _tag: "Completed", seq } as RunTerminal,
        }));
        break;
      }
      case runFailedEventType: {
        const { runId, error } = event.payload;
        updateExisting(runs, runId, (record) => ({
          ...record,
          ...terminalTiming(record, eventCreatedAtMs),
          terminal: { _tag: "Failed", seq, error } as RunTerminal,
        }));
        break;
      }
      case runInterruptedEventType: {
        const { runId, reason } = event.payload;
        updateExisting(runs, runId, (record) => ({
          ...record,
          ...terminalTiming(record, eventCreatedAtMs),
          terminal: { _tag: "Interrupted", seq, reason } as RunTerminal,
        }));
        break;
      }
      case turnStartedEventType: {
        const { runId, turnId, inputMessageIds } = event.payload;
        const terminal = turns.get(turnId)?.terminal;
        turns.set(turnId, {
          runId,
          turnId,
          startedAtMs: eventCreatedAtMs,
          startedSeq: seq,
          ...(terminal === undefined ? {} : { terminal }),
        });
        for (const messageId of inputMessageIds ?? []) {
          const message = messages.get(messageId);
          if (message?._tag === "Steering" || message?._tag === "User") {
            messages.set(messageId, { ...message, consumedSeq: seq, consumedTurnId: turnId });
            queueMessagesDirty = true;
          }
        }
        break;
      }
      case turnCompletedEventType: {
        const { runId, turnId, usage } = event.payload;
        updateExisting(turns, turnId, (record) => ({
          ...record,
          ...terminalTiming(record, eventCreatedAtMs),
          terminal: {
            _tag: "Completed",
            seq,
            ...(usage === undefined ? {} : { usage }),
          } as TurnTerminal,
        }));
        resetCommandConsecutiveRecoveries(commands, runs, runId);
        break;
      }
      case turnFailedEventType: {
        const { turnId, error } = event.payload;
        updateExisting(turns, turnId, (record) => ({
          ...record,
          ...terminalTiming(record, eventCreatedAtMs),
          terminal: { _tag: "Failed", seq, error } as TurnTerminal,
        }));
        break;
      }
      case turnStoppedEventType: {
        const { turnId, reason } = event.payload;
        updateExisting(turns, turnId, (record) => ({
          ...record,
          ...terminalTiming(record, eventCreatedAtMs),
          terminal: { _tag: "Stopped", seq, reason } as TurnTerminal,
        }));
        break;
      }
      case inferenceStartedEventType: {
        const { runId, turnId, inferenceId } = event.payload;
        const terminal = inferences.get(inferenceId)?.terminal;
        inferences.set(inferenceId, {
          runId,
          turnId,
          inferenceId: inferenceId,
          startedAtMs: eventCreatedAtMs,
          startedSeq: seq,
          ...(terminal === undefined ? {} : { terminal }),
        });
        break;
      }
      case inferenceCompletedEventType: {
        const { inferenceId, usage } = event.payload;
        const previouslyCompleted = inferences.get(inferenceId)?.terminal?._tag === "Completed";
        updateExisting(inferences, inferenceId, (record) => ({
          ...record,
          ...terminalTiming(record, eventCreatedAtMs),
          terminal: {
            _tag: "Completed",
            seq,
            ...(usage === undefined ? {} : { usage }),
          } as InferenceTerminal,
        }));
        if (!previouslyCompleted && inferences.get(inferenceId)?.terminal?._tag === "Completed") {
          const model = runs.get(event.payload.runId)?.modelSelection;
          if (model !== undefined) tokenConsumption = addModelUsage(tokenConsumption, model, usage);
        }
        break;
      }
      case inferenceFailedEventType: {
        const { inferenceId, error } = event.payload;
        updateExisting(inferences, inferenceId, (record) => ({
          ...record,
          ...terminalTiming(record, eventCreatedAtMs),
          terminal: { _tag: "Failed", seq, error } as InferenceTerminal,
        }));
        break;
      }
      case toolCallCreatedEventType: {
        const { runId, turnId, inferenceId, toolCallId, promptPart } = event.payload;
        upsert(toolCalls, toolCallId, { toolCallId }, (record) => ({
          ...record,
          decision: {
            _tag: "Created",
            seq,
            runId,
            turnId,
            inferenceId: inferenceId,
            providerPartId: promptPart.id,
            toolName: promptPart.name,
            params: promptPart.params,
            providerExecuted: promptPart.providerExecuted,
            promptPart,
          } as ToolDecision,
        }));
        break;
      }
      case toolCallRejectedEventType: {
        const { runId, turnId, inferenceId, toolCallId, promptPart } = event.payload;
        upsert(toolCalls, toolCallId, { toolCallId }, (record) => ({
          ...record,
          decision: {
            _tag: "Rejected",
            seq,
            runId,
            turnId,
            inferenceId: inferenceId,
            providerPartId: promptPart.id,
            toolName: promptPart.name,
            reason: promptPart.result.reason,
            modelFeedback: promptPart.result.modelFeedback,
            promptPart,
          } as ToolDecision,
        }));
        break;
      }
      case toolCallStartedEventType: {
        const { toolCallId, attempt } = event.payload;
        upsert(toolCalls, toolCallId, { toolCallId }, (record) =>
          attempt === undefined
            ? { ...record, startedAtMs: eventCreatedAtMs, startedSeq: seq }
            : {
                ...record,
                ...(record.startedSeq === undefined
                  ? { startedAtMs: eventCreatedAtMs, startedSeq: seq }
                  : {}),
                attempt,
              },
        );
        break;
      }
      case toolCallCompletedEventType: {
        const { toolCallId, promptPart } = event.payload;
        upsert(toolCalls, toolCallId, { toolCallId }, (record) => ({
          ...record,
          ...terminalTiming(record, eventCreatedAtMs),
          terminal: {
            _tag: "Completed",
            seq,
            result: promptPart.result,
            promptPart,
          } as ToolTerminal,
        }));
        resetCommandConsecutiveRecoveries(
          commands,
          runs,
          toolCalls.get(toolCallId)?.decision?.runId,
        );
        break;
      }
      case toolCallFailedEventType: {
        const { toolCallId, promptPart, error } = event.payload;
        upsert(toolCalls, toolCallId, { toolCallId }, (record) => ({
          ...record,
          ...terminalTiming(record, eventCreatedAtMs),
          terminal: {
            _tag: "Failed",
            seq,
            error: error ?? promptPart.result,
            promptPart,
          } as ToolTerminal,
        }));
        break;
      }
      case systemMessageCommittedEventType: {
        const { messageId, content } = event.payload;
        setNonQueueMessage(messageId, {
          _tag: "System",
          messageId,
          content,
          ...(Number.isFinite(eventCreatedAtMs) ? { createdAtMs: eventCreatedAtMs } : {}),
          seq,
        });
        break;
      }
      case userMessageCommittedEventType: {
        const { commandId, messageId, content } = event.payload;
        // Up to 0.2.2 a rebase pruned a pending submission, and its command then committed the
        // same content under a new message id at run start. That commit replaces the submission,
        // which would otherwise stay pending forever. A current runtime commits a user message
        // only for a command with no submission, so this matches only those logs.
        for (const [submittedId, submitted] of messages.value) {
          if (
            submitted._tag === "User" &&
            submitted.commandId === commandId &&
            submittedId !== messageId &&
            submitted.requestedDisposition !== undefined &&
            submitted.consumedSeq === undefined
          ) {
            messages.delete(submittedId);
          }
        }
        messages.set(messageId, {
          _tag: "User",
          messageId,
          commandId,
          content,
          ...(Number.isFinite(eventCreatedAtMs) ? { createdAtMs: eventCreatedAtMs } : {}),
          seq,
        });
        queueMessagesDirty = true;
        break;
      }
      case userMessageSubmittedEventType: {
        const { commandId, messageId, disposition: requestedDisposition, content } = event.payload;
        messages.set(messageId, {
          _tag: "User",
          messageId,
          commandId,
          content,
          requestedDisposition,
          disposition: requestedDisposition,
          ...(Number.isFinite(eventCreatedAtMs) ? { createdAtMs: eventCreatedAtMs } : {}),
          seq,
        });
        queueMessagesDirty = true;
        break;
      }
      case userMessagePromotedEventType: {
        const { messageId } = event.payload;
        const message = messages.get(messageId);
        if (
          (message?._tag === "User" && message.disposition === "queue") ||
          (message?._tag === "Steering" && message.pausedByCommandId !== undefined)
        ) {
          const {
            pausedByCommandId: _pausedByCommandId,
            pausedSeq: _pausedSeq,
            ...unpausedMessage
          } = message;
          messages.set(messageId, {
            ...unpausedMessage,
            ...(message._tag === "User" ? { disposition: "steer" as const } : {}),
            promotedSeq: seq,
          });
          queueMessagesDirty = true;
        }
        break;
      }
      case userMessageCancelledEventType: {
        const { commandId, messageId, reason } = event.payload;
        const message = messages.get(messageId);
        if (message?._tag === "User" || message?._tag === "Steering") {
          messages.set(messageId, {
            ...message,
            cancelledSeq: seq,
            cancelledByCommandId: commandId,
            cancellationReason: reason,
          });
          queueMessagesDirty = true;
        }
        break;
      }
      case messageQueuePausedEventType:
      case pendingMessagesPausedEventType: {
        const messageIds = event.payload.messageIds;
        const interruptionCommandId =
          event.type === messageQueuePausedEventType
            ? event.payload.stopCommandId
            : event.payload.interruptionCommandId;
        for (const messageId of messageIds) {
          const message = messages.get(messageId);
          if (
            (message?._tag === "User" || message?._tag === "Steering") &&
            message.consumedSeq === undefined &&
            message.cancelledSeq === undefined
          ) {
            messages.set(messageId, {
              ...message,
              ...(message._tag === "User" ? { disposition: "queue" as const } : {}),
              pausedSeq: seq,
              pausedByCommandId: interruptionCommandId,
            });
            queueMessagesDirty = true;
          }
        }
        break;
      }
      case steeringMessageQueuedEventType: {
        const { commandId, messageId, runId, content } = event.payload;
        messages.set(messageId, {
          _tag: "Steering",
          messageId,
          commandId,
          runId,
          content,
          ...(Number.isFinite(eventCreatedAtMs) ? { createdAtMs: eventCreatedAtMs } : {}),
          seq,
        });
        queueMessagesDirty = true;
        break;
      }
      case steeringMessageCancelledEventType: {
        const { messageId, reason } = event.payload;
        const message = messages.get(messageId);
        if (message?._tag === "Steering") {
          messages.set(messageId, { ...message, cancelledSeq: seq, cancellationReason: reason });
          queueMessagesDirty = true;
        }
        break;
      }
      case assistantMessageCommittedEventType: {
        const { messageId, runId, turnId, inferenceId, promptParts } = event.payload;
        setNonQueueMessage(messageId, {
          _tag: "Assistant",
          messageId,
          runId,
          turnId,
          inferenceId: inferenceId,
          content: assistantContentFromPromptParts(promptParts),
          ...(Number.isFinite(eventCreatedAtMs) ? { createdAtMs: eventCreatedAtMs } : {}),
          promptParts,
          seq,
        });
        break;
      }
      case assistantMessageImportedEventType: {
        const { messageId, runId, turnId, inferenceId, promptParts } = event.payload;
        setNonQueueMessage(messageId, {
          _tag: "Assistant",
          messageId,
          runId,
          turnId,
          inferenceId,
          imported: true,
          content: assistantContentFromPromptParts(promptParts),
          ...(Number.isFinite(eventCreatedAtMs) ? { createdAtMs: eventCreatedAtMs } : {}),
          promptParts,
          seq,
        });
        break;
      }
      case assistantPartialCommittedEventType: {
        const { messageId, runId, turnId, inferenceId, promptParts, reason } = event.payload;
        setNonQueueMessage(messageId, {
          _tag: "AssistantPartial",
          messageId,
          runId,
          turnId,
          inferenceId: inferenceId,
          content: assistantContentFromPromptParts(promptParts),
          ...(Number.isFinite(eventCreatedAtMs) ? { createdAtMs: eventCreatedAtMs } : {}),
          promptParts,
          reason,
          seq,
        });
        break;
      }
      case stopTurnRequestedEventType: {
        const { commandId, runId, turnId } = event.payload;
        stopRequests.set(commandId, {
          commandId,
          requestedSeq: seq,
          ...(runId === undefined ? {} : { requestedRunId: runId }),
          ...(turnId === undefined ? {} : { requestedTurnId: turnId }),
          ...appliedFields(stopRequests.get(commandId)),
        });
        break;
      }
      case stopTurnAppliedEventType: {
        const { commandId, runId, turnId, inferenceId } = event.payload;
        const existing = stopRequests.get(commandId);
        stopRequests.set(commandId, {
          commandId,
          requestedSeq: existing?.requestedSeq ?? seq,
          ...(existing?.requestedRunId === undefined
            ? {}
            : { requestedRunId: existing.requestedRunId }),
          ...(existing?.requestedTurnId === undefined
            ? {}
            : { requestedTurnId: existing.requestedTurnId }),
          appliedSeq: seq,
          appliedRunId: runId,
          appliedTurnId: turnId,
          ...(inferenceId === undefined ? {} : { appliedInferenceId: inferenceId }),
        });
        break;
      }
      case contextProjectedEventType: {
        const { contextVersion } = event.payload;
        context = { ...context, version: contextVersion };
        break;
      }
      case compactionRequestedEventType: {
        const { compactionId, sourceFromSeq, sourceToSeq } = event.payload;
        upsert(compactions, compactionId, { compactionId }, (record) => ({
          ...record,
          requestedSeq: seq,
          sourceFromSeq,
          sourceToSeq,
        }));
        break;
      }
      case compactionStartedEventType: {
        const { compactionId } = event.payload;
        upsert(compactions, compactionId, { compactionId }, (record) => ({
          ...record,
          startedSeq: seq,
        }));
        break;
      }
      case summaryCreatedEventType: {
        const { compactionId, summaryId, sourceFromSeq, sourceToSeq } = event.payload;
        upsert(compactions, compactionId, { compactionId }, (record) => ({
          ...record,
          summaryCreatedSeq: seq,
          summaryId,
          sourceFromSeq,
          sourceToSeq,
        }));
        break;
      }
      case contextRebasedEventType: {
        const { compactionId, summaryId, contextVersion, retainedFromContextSeq } = event.payload;
        upsert(compactions, compactionId, { compactionId }, (record) => ({
          ...record,
          summaryId,
          rebasedSeq: seq,
          contextVersion,
        }));
        if (
          pruneForContextRebase(
            {
              commands,
              runs,
              recoveryContinuations,
              turns,
              inferences,
              toolCalls,
              messages,
              stopRequests,
              compactions,
            },
            retainedFromContextSeq,
            summaryId,
            options?.onPrunedCommand,
          )
        ) {
          queueMessagesDirty = true;
        }
        context = {
          version: contextVersion,
          currentSummaryId: summaryId,
        };
        break;
      }
      case compactionCompletedEventType: {
        const { compactionId } = event.payload;
        if (
          compactions.get(compactionId)?.terminal?._tag !== "Completed" &&
          event.payload.modelSelection !== undefined
        ) {
          tokenConsumption = addModelUsage(
            tokenConsumption,
            event.payload.modelSelection,
            event.payload.usage,
          );
        }
        upsert(compactions, compactionId, { compactionId }, (record) => ({
          ...record,
          terminal: { _tag: "Completed", seq } as CompactionTerminal,
        }));
        break;
      }
      case compactionFailedEventType: {
        const { compactionId, error } = event.payload;
        if (event.payload.modelSelection !== undefined) {
          tokenConsumption = addModelUsage(
            tokenConsumption,
            event.payload.modelSelection,
            event.payload.usage,
          );
        }
        upsert(compactions, compactionId, { compactionId }, (record) => ({
          ...record,
          terminal: { _tag: "Failed", seq, error } as CompactionTerminal,
        }));
        const failed = compactions.get(compactionId);
        if (failed?.summaryId === undefined || failed.summaryId !== context.currentSummaryId) {
          compactions.delete(compactionId);
        }
        break;
      }
      case recoveryCompletedEventType: {
        const { continuation } = event.payload;
        if (continuation !== undefined) {
          recoveryContinuations.set(continuation.replacementRunId, { ...continuation, seq });
          upsert(
            commands,
            continuation.commandId,
            { commandId: continuation.commandId },
            (record) => ({
              ...record,
              consecutiveRecoveries: (record.consecutiveRecoveries ?? 0) + 1,
            }),
          );
          pruneSupersededRecoveryAttempts(
            { runs, recoveryContinuations, turns, inferences, toolCalls, messages },
            continuation.commandId,
            seq,
            continuation.interruptedRunId,
            continuation.replacementRunId,
            runSchedulingRequest?.work._tag === "Recovery"
              ? runSchedulingRequest.work.interruptedRunId
              : awaitingLease?.work._tag === "Recovery"
                ? awaitingLease.work.interruptedRunId
                : undefined,
          );
        }
        break;
      }
      case sessionConfiguredEventType:
        modelSelection ??= event.payload.modelSelection;
        break;
      case deciderAcceptedEventType:
        // A decider's acceptance marker: its items carry the state change.
        break;
      case baseStateRequestedEventType:
      case baseStateCreatedEventType:
      case baseStateFailedEventType:
        break;
      default:
        assertNever(event, "reduced-state durable event");
    }
  }

  const queuesDirty =
    commands.value !== state.commands ||
    runs.value !== state.runs ||
    awaitingLease !== state.awaitingLease ||
    queueMessagesDirty;
  const commandQueues =
    options?.skipCommandQueues || !queuesDirty
      ? state.commandQueues
      : deriveCommandQueues({
          commands: commands.value,
          runs: runs.value,
          messages: messages.value,
          ...(awaitingLease === undefined ? {} : { awaitingLease }),
        });
  const next: ReducedState = {
    lastSeq,
    commands: commands.value,
    runs: runs.value,
    recoveryContinuations: recoveryContinuations.value,
    turns: turns.value,
    inferences: inferences.value,
    toolCalls: toolCalls.value,
    messages: messages.value,
    stopRequests: stopRequests.value,
    compactions: compactions.value,
    context,
    tokenConsumption,
    commandQueues,
    ...(runSchedulingRequest === undefined ? {} : { runSchedulingRequest }),
    ...(awaitingLease === undefined ? {} : { awaitingLease }),
    ...(lastLeaseRequestId === undefined ? {} : { lastLeaseRequestId }),
    ...(modelSelection === undefined ? {} : { modelSelection }),
  };
  return { state: next, queuesDirty };
};

/** Fold committed events from genesis into a fresh `ReducedState`. */
export const reduceCommittedEvents = (committed: ReadonlyArray<CommittedDurableEvent>) =>
  foldReducedState(initialReducedState, committed);

/** A fold owns its first write and shares every untouched input map. */
class BatchMap<K, V> {
  protected copy?: Map<K, V>;
  constructor(private readonly source: ReadonlyMap<K, V>) {}
  get value() {
    return this.copy ?? this.source;
  }
  get(key: K) {
    return this.value.get(key);
  }
  set(key: K, value: V) {
    (this.copy ??= new Map(this.source)).set(key, value);
  }
  delete(key: K) {
    (this.copy ??= new Map(this.source)).delete(key);
  }
}

interface MutableReplayMaps {
  readonly commands: BatchMap<CommandId, CommandRecord>;
  readonly runs: BatchMap<RunId, RunRecord>;
  readonly recoveryContinuations: BatchMap<RunId, RecoveryContinuationRecord>;
  readonly turns: BatchMap<TurnId, TurnRecord>;
  readonly inferences: BatchMap<InferenceId, InferenceRecord>;
  readonly toolCalls: BatchMap<ToolCallId, ToolCallRecord>;
  readonly messages: BatchMap<MessageId, MessageRecord>;
  readonly stopRequests: BatchMap<CommandId, StopRequestRecord>;
  readonly compactions: BatchMap<CompactionId, CompactionRecord>;
}

const maxRetainedInterruptedRunsPerCommand = 32;
const minRetainedInterruptedSeqWindow = 256;

/**
 * Drop superseded `run.interrupted` attempts for `commandId` outside both the recent count window
 * (`maxRetainedInterruptedRunsPerCommand = 32`) and the sequence retention window
 * (`minRetainedInterruptedSeqWindow = 256` from `currentSeq`), while keeping
 * `keepInterruptedRunId`, `keepReplacementRunId`, and any pending deferred-recovery predecessor
 * intact so lagging sink catch-up batches, diagnostics, and predecessor lookups remain accurate
 * while preserving pure reducer associativity. Never prunes runs that own non-failed turns,
 * non-failed inferences, tool calls, turns referenced by any message (`consumedTurnId` or
 * `turnId`), assistant or partial assistant messages, or any targeted legacy steer (`runId`).
 */
const pruneSupersededRecoveryAttempts = (
  maps: Pick<
    MutableReplayMaps,
    "runs" | "recoveryContinuations" | "turns" | "inferences" | "toolCalls" | "messages"
  >,
  commandId: CommandId,
  currentSeq: SequenceNumber,
  keepInterruptedRunId?: RunId,
  keepReplacementRunId?: RunId,
  pendingRecoveryInterruptedRunId?: RunId,
): void => {
  const interruptedRuns: Array<RunRecord> = [];
  for (const run of maps.runs.value.values()) {
    if (
      run.terminal?._tag === "Failed" &&
      run.terminal.error.code === "run.interrupted" &&
      run.commandIds.includes(commandId)
    ) {
      interruptedRuns.push(run);
    }
  }
  if (interruptedRuns.length <= maxRetainedInterruptedRunsPerCommand) return;

  interruptedRuns.sort(
    (left, right) =>
      Number(right.startedSeq) - Number(left.startedSeq) || right.runId.localeCompare(left.runId),
  );

  const protectedRunIds = new Set<RunId>();
  for (let index = 0; index < maxRetainedInterruptedRunsPerCommand; index += 1) {
    const run = interruptedRuns[index];
    if (run !== undefined) protectedRunIds.add(run.runId);
  }
  const currentSeqNumber = Number(currentSeq);
  for (const run of interruptedRuns) {
    if (
      run.terminal !== undefined &&
      currentSeqNumber - Number(run.terminal.seq) <= minRetainedInterruptedSeqWindow
    ) {
      protectedRunIds.add(run.runId);
    }
  }
  if (keepInterruptedRunId !== undefined) protectedRunIds.add(keepInterruptedRunId);
  if (keepReplacementRunId !== undefined) protectedRunIds.add(keepReplacementRunId);
  if (pendingRecoveryInterruptedRunId !== undefined) {
    protectedRunIds.add(pendingRecoveryInterruptedRunId);
  }

  const candidateIds = new Set<RunId>();
  for (const run of interruptedRuns) {
    if (!protectedRunIds.has(run.runId)) {
      candidateIds.add(run.runId);
    }
  }
  if (candidateIds.size === 0) return;

  for (const turn of maps.turns.value.values()) {
    if (candidateIds.has(turn.runId) && turn.terminal?._tag !== "Failed") {
      candidateIds.delete(turn.runId);
    }
  }
  if (candidateIds.size === 0) return;

  for (const inference of maps.inferences.value.values()) {
    if (inference.terminal?._tag === "Failed") continue;
    candidateIds.delete(inference.runId);
    const turnRunId = maps.turns.get(inference.turnId)?.runId;
    if (turnRunId !== undefined) candidateIds.delete(turnRunId);
  }
  if (candidateIds.size === 0) return;

  for (const toolCall of maps.toolCalls.value.values()) {
    const decision = toolCall.decision;
    if (decision === undefined) continue;
    candidateIds.delete(decision.runId);
    const turnRunId = maps.turns.get(decision.turnId)?.runId;
    if (turnRunId !== undefined) candidateIds.delete(turnRunId);
  }
  if (candidateIds.size === 0) return;

  for (const message of maps.messages.value.values()) {
    switch (message._tag) {
      case "Assistant":
      case "AssistantPartial": {
        candidateIds.delete(message.runId);
        const turnRunId = maps.turns.get(message.turnId)?.runId;
        if (turnRunId !== undefined) candidateIds.delete(turnRunId);
        const inferenceRunId = maps.inferences.get(message.inferenceId)?.runId;
        if (inferenceRunId !== undefined) candidateIds.delete(inferenceRunId);
        break;
      }
      case "User": {
        if (message.consumedTurnId !== undefined) {
          const turnRunId = maps.turns.get(message.consumedTurnId)?.runId;
          if (turnRunId !== undefined) candidateIds.delete(turnRunId);
        }
        break;
      }
      case "Steering": {
        candidateIds.delete(message.runId);
        if (message.consumedTurnId !== undefined) {
          const turnRunId = maps.turns.get(message.consumedTurnId)?.runId;
          if (turnRunId !== undefined) candidateIds.delete(turnRunId);
        }
        break;
      }
      case "System":
        break;
    }
  }
  if (candidateIds.size === 0) return;

  for (const runId of candidateIds) {
    maps.runs.delete(runId);
  }
  const deletedTurnIds = new Set<TurnId>();
  for (const [turnId, turn] of maps.turns.value) {
    if (candidateIds.has(turn.runId)) {
      maps.turns.delete(turnId);
      deletedTurnIds.add(turnId);
    }
  }
  for (const [inferenceId, inference] of maps.inferences.value) {
    if (candidateIds.has(inference.runId) || deletedTurnIds.has(inference.turnId)) {
      maps.inferences.delete(inferenceId);
    }
  }
  for (const [replacementRunId, continuation] of maps.recoveryContinuations.value) {
    if (candidateIds.has(replacementRunId) || candidateIds.has(continuation.interruptedRunId)) {
      maps.recoveryContinuations.delete(replacementRunId);
    }
  }
};

/** Drop runtime state made model-invisible by a context rebase; storage remains append-only. */
const pruneForContextRebase = (
  maps: MutableReplayMaps,
  retainedFromContextSeq: SequenceNumber,
  currentSummaryId: SummaryId,
  onPrunedCommand?: (record: CommandRecord) => void,
): boolean => {
  let prunedQueueMessage = false;
  for (const [messageId, message] of maps.messages.value) {
    if (message._tag !== "System" && messagePruneSeq(message) < retainedFromContextSeq) {
      if (message._tag === "User" || message._tag === "Steering") {
        prunedQueueMessage = true;
      }
      maps.messages.delete(messageId);
    }
  }

  for (const [toolCallId, tool] of maps.toolCalls.value) {
    const terminalSeq = tool.terminal?.seq;
    if (terminalSeq !== undefined && terminalSeq < retainedFromContextSeq) {
      maps.toolCalls.delete(toolCallId);
    }
  }

  for (const [inferenceId, inference] of maps.inferences.value) {
    if (inference.terminal !== undefined && inference.terminal.seq < retainedFromContextSeq) {
      maps.inferences.delete(inferenceId);
    }
  }

  for (const [turnId, turn] of maps.turns.value) {
    if (turn.terminal !== undefined && turn.terminal.seq < retainedFromContextSeq) {
      maps.turns.delete(turnId);
    }
  }

  for (const [runId, run] of maps.runs.value) {
    if (run.terminal !== undefined && run.terminal.seq < retainedFromContextSeq) {
      maps.runs.delete(runId);
    }
  }

  for (const replacementRunId of maps.recoveryContinuations.value.keys()) {
    if (!maps.runs.value.has(replacementRunId)) {
      maps.recoveryContinuations.delete(replacementRunId);
    }
  }

  for (const [commandId, command] of maps.commands.value) {
    if (command.terminal !== undefined && command.terminal.seq < retainedFromContextSeq) {
      onPrunedCommand?.(command);
      maps.commands.delete(commandId);
    }
  }

  for (const [commandId, request] of maps.stopRequests.value) {
    if (request.appliedSeq !== undefined && request.appliedSeq < retainedFromContextSeq) {
      maps.stopRequests.delete(commandId);
    }
  }

  for (const [compactionId, compaction] of maps.compactions.value) {
    if (compaction.terminal !== undefined && compaction.summaryId !== currentSummaryId) {
      maps.compactions.delete(compactionId);
    }
  }
  return prunedQueueMessage;
};

/**
 * Sequence at which a message entered the model's context, or `undefined` while it has not.
 *
 * An admitted message (one with a submission disposition) enters context when a turn consumes
 * it, not when it is submitted: it can wait queued, paused or steering past any number of
 * responses. A legacy committed user message entered at its own commit. Rebase pruning,
 * compaction planning and the prompt projection all read this one definition, so a message the
 * prompt has not shown the model is never summarised and never pruned.
 */
export const messageContextSeq = (
  message: Exclude<MessageRecord, { readonly _tag: "System" }>,
): SequenceNumber | undefined => {
  switch (message._tag) {
    case "Assistant":
    case "AssistantPartial":
      return message.seq;
    case "Steering":
      return message.consumedSeq;
    case "User":
      return (
        message.consumedSeq ??
        (message.requestedDisposition === undefined ? message.seq : undefined)
      );
  }
};

/** A message leaves reduced state once it has left context, or once it is cancelled unconsumed. */
const messagePruneSeq = (message: Exclude<MessageRecord, { readonly _tag: "System" }>): number =>
  messageContextSeq(message) ??
  (message._tag === "User" || message._tag === "Steering" ? message.cancelledSeq : undefined) ??
  Number.POSITIVE_INFINITY;

/** Pending admitted commands in deterministic scheduler order. */
export const pendingCommands = (state: ReducedState): ReadonlyArray<PendingCommand> =>
  state.commandQueues.pendingCommands;

/** First pending StopTurn control command, when one is waiting. */
export const pendingStopCommand = (state: ReducedState): PendingCommand | undefined =>
  state.commandQueues.activeControlCommands.find((command) => command.command._tag === "StopTurn");

/** Currently active command evidence, if any unfinished command is blocking FIFO work. */
export const activeCommand = (state: ReducedState): ActiveCommandEvidence | undefined =>
  state.commandQueues.active;

/** Active run/turn/inference identity owned by a specific active command. */
export const activeTurnIdentityForCommand = (
  state: ReducedState,
  commandId: CommandId,
): ActiveTurnIdentity | undefined => {
  const run = findLast(Array.from(state.runs.values()), (candidate): candidate is RunRecord =>
    candidate.commandIds.includes(commandId),
  );
  if (run === undefined) {
    return undefined;
  }

  const turn = findLast(
    Array.from(state.turns.values()),
    (candidate): candidate is TurnRecord => candidate.runId === run.runId,
  );
  if (turn === undefined) {
    return undefined;
  }

  const inference = findLast(
    Array.from(state.inferences.values()),
    (candidate): candidate is InferenceRecord =>
      candidate.runId === run.runId && candidate.turnId === turn.turnId,
  );

  return {
    runId: run.runId,
    turnId: turn.turnId,
    ...(inference === undefined ? {} : { inferenceId: inference.inferenceId }),
  };
};

/** Classify unfinished durable lifecycles that recovery may need to repair. */
export const classifyRecoverableWork = (state: ReducedState): RecoverableWork => {
  const activeCommands = Array.from(state.commands.values()).filter(
    (command) =>
      command.startedSeq !== undefined &&
      command.terminal === undefined &&
      command.commandId !== state.runSchedulingRequest?.work.commandId &&
      command.commandId !== state.awaitingLease?.work.commandId,
  );
  const activeRuns = Array.from(state.runs.values()).filter((run) => run.terminal === undefined);
  const activeTurns = Array.from(state.turns.values()).filter(
    (turn) => turn.terminal === undefined,
  );
  const activeInferences = Array.from(state.inferences.values()).filter(
    (inference) => inference.terminal === undefined,
  );
  const openToolCalls = Array.from(state.toolCalls.values()).filter(
    (tool) =>
      tool.decision?._tag === "Created" &&
      !tool.decision.providerExecuted &&
      tool.terminal === undefined,
  );
  const runningToolCalls = openToolCalls.filter((tool) => tool.startedSeq !== undefined);
  const pendingStopRequests = Array.from(state.stopRequests.values()).filter(
    (request) =>
      request.appliedSeq === undefined &&
      state.commands.get(request.commandId)?.terminal === undefined,
  );
  const openCompactions = Array.from(state.compactions.values()).filter(
    (compaction) => compaction.terminal === undefined,
  );

  return {
    activeCommands,
    activeRuns,
    activeTurns,
    activeInferences,
    openToolCalls,
    runningToolCalls,
    pendingStopRequests,
    openCompactions,
  };
};

const assistantContentFromPromptParts = (
  promptParts: ReadonlyArray<Prompt.AssistantMessagePart>,
): AssistantMessageContent => {
  const text = promptParts
    .filter((part): part is Prompt.TextPart => part.type === "text")
    .map((part) => part.text)
    .join("");
  const reasoning = promptParts
    .filter((part): part is Prompt.ReasoningPart => part.type === "reasoning")
    .map((part) => part.text)
    .join("");
  return {
    text,
    ...(reasoning.length === 0 ? {} : { reasoning }),
  };
};

const findLast = <A, B extends A>(
  items: ReadonlyArray<A>,
  predicate: (item: A) => item is B,
): B | undefined => {
  for (let index = items.length - 1; index >= 0; index -= 1) {
    const item = items[index] as A;
    if (predicate(item)) {
      return item;
    }
  }
  return undefined;
};

const requireAdmittedCommandId = (command: EDACommandValue): CommandId => {
  if (command.commandId !== undefined) {
    return command.commandId;
  }
  throw new Error("CommandAdmitted command is missing a framework commandId");
};

const terminalTiming = (
  record: Pick<LifecycleTiming, "startedAtMs">,
  terminalAtMs: number,
): LifecycleTiming => ({
  terminalAtMs,
  ...(record.startedAtMs === undefined
    ? {}
    : { durationMs: Math.max(0, terminalAtMs - record.startedAtMs) }),
});

const upsert = <K, V>(map: BatchMap<K, V>, key: K, fallback: V, update: (record: V) => V) => {
  map.set(key, update(map.get(key) ?? fallback));
};

const updateExisting = <K, V>(map: BatchMap<K, V>, key: K, update: (record: V) => V) => {
  const record = map.get(key);
  if (record !== undefined) {
    map.set(key, update(record));
  }
};

/** Clear consecutive startup-recovery counts for every command owning `runId` after real forward progress. */
const resetCommandConsecutiveRecoveries = (
  commands: BatchMap<CommandId, CommandRecord>,
  runs: BatchMap<RunId, RunRecord>,
  runId: RunId | undefined,
): void => {
  if (runId === undefined) return;
  const run = runs.get(runId);
  if (run === undefined) return;
  for (const commandId of run.commandIds) {
    const command = commands.get(commandId);
    if (command?.consecutiveRecoveries !== undefined) {
      const { consecutiveRecoveries: _cleared, ...rest } = command;
      commands.set(commandId, rest);
    }
  }
};

const appliedFields = (record: StopRequestRecord | undefined) =>
  record?.appliedSeq === undefined
    ? {}
    : {
        appliedSeq: record.appliedSeq,
        appliedRunId: record.appliedRunId,
        appliedTurnId: record.appliedTurnId,
        ...(record.appliedInferenceId === undefined
          ? {}
          : { appliedInferenceId: record.appliedInferenceId }),
      };
