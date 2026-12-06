import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as Prompt from "effect/ai/Prompt";

import { EDACommand, UserMessageContent } from "../commands";
import {
  BaseStateId,
  CommandId,
  CompactionId,
  ContextVersion,
  InferenceId,
  LeaseRequestId,
  LeaseToken,
  MessageId,
  RunId,
  RunRequestId,
  SequenceNumber,
  SummaryId,
  ToolCallId,
  TurnId,
} from "../core";
import {
  DurableEventEnvelope,
  ForeignDurableEvent,
  FailurePayload,
  ModelSelectionPayload,
  ProviderPartId,
  SystemPromptText,
  ToolName,
  UsagePayload,
  effectDurableAgentNamespace,
  makeEventType,
  schemaV1,
} from "./envelope";
import { RunSchedulingRequest, RunSchedulingWork } from "../../domain/run-scheduling";
import { decodeRetainingExcessPayload, durableEventSchema } from "./internal";
import { EDARunTrace, makeEDARunTrace } from "../tracing";

/** Establishes a session's execution policy before its first run; not a model-switch operation. */
export const sessionConfiguredEventType = makeEventType("SessionConfigured");
export const SessionConfiguredEvent = durableEventSchema(
  sessionConfiguredEventType,
  Schema.Struct({ modelSelection: ModelSelectionPayload }),
);
export type SessionConfiguredEvent = typeof SessionConfiguredEvent.Type;

/**
 * Records that a registered decider accepted one call. It commits first in the decision's batch,
 * with `dedupeKey` = decider name, a line feed, and the call's idempotency key, so a retry finds it
 * and returns the stored `result` instead of deciding again. Reducers and the transcript ignore it.
 */
export const deciderAcceptedEventType = makeEventType("DeciderAccepted");
export const DeciderAcceptedPayload = Schema.Struct({
  decider: Schema.NonEmptyString,
  idempotencyKey: Schema.NonEmptyString,
  /** The decider's `result`, encoded with its `result` schema. */
  result: Schema.Json,
});
export type DeciderAcceptedPayload = typeof DeciderAcceptedPayload.Type;
export const DeciderAcceptedEvent = durableEventSchema(
  deciderAcceptedEventType,
  DeciderAcceptedPayload,
);
export type DeciderAcceptedEvent = typeof DeciderAcceptedEvent.Type;

/** Event type values for durable command lifecycle events. */
export const commandAdmittedEventType = makeEventType("CommandAdmitted");
export const commandStartedEventType = makeEventType("CommandStarted");
export const commandCompletedEventType = makeEventType("CommandCompleted");
export const commandFailedEventType = makeEventType("CommandFailed");
export const commandCancelledEventType = makeEventType("CommandCancelled");

/** Payload recorded when a command enters the durable session log. */
export const CommandAdmittedPayload = Schema.Struct({ command: EDACommand });
export type CommandAdmittedPayload = typeof CommandAdmittedPayload.Type;
export const CommandAdmittedEvent = durableEventSchema(
  commandAdmittedEventType,
  CommandAdmittedPayload,
);
export type CommandAdmittedEvent = typeof CommandAdmittedEvent.Type;

/** Payload recorded when command execution starts. */
export const CommandStartedPayload = Schema.Struct({ commandId: CommandId });
export type CommandStartedPayload = typeof CommandStartedPayload.Type;
export const CommandStartedEvent = durableEventSchema(
  commandStartedEventType,
  CommandStartedPayload,
);
export type CommandStartedEvent = typeof CommandStartedEvent.Type;

/** Payload recorded when command execution completes normally. */
export const CommandCompletedPayload = Schema.Struct({ commandId: CommandId });
export type CommandCompletedPayload = typeof CommandCompletedPayload.Type;
export const CommandCompletedEvent = durableEventSchema(
  commandCompletedEventType,
  CommandCompletedPayload,
);
export type CommandCompletedEvent = typeof CommandCompletedEvent.Type;

/** Payload recorded when command execution fails. */
export const CommandFailedPayload = Schema.Struct({ commandId: CommandId, error: FailurePayload });
export type CommandFailedPayload = typeof CommandFailedPayload.Type;
export const CommandFailedEvent = durableEventSchema(commandFailedEventType, CommandFailedPayload);
export type CommandFailedEvent = typeof CommandFailedEvent.Type;

/** Payload recorded when a command is cancelled before completion. */
export const CommandCancelledPayload = Schema.Struct({
  commandId: CommandId,
  reason: Schema.String,
});
export type CommandCancelledPayload = typeof CommandCancelledPayload.Type;
export const CommandCancelledEvent = durableEventSchema(
  commandCancelledEventType,
  CommandCancelledPayload,
);
export type CommandCancelledEvent = typeof CommandCancelledEvent.Type;

/** Durable event union for the command lifecycle. */
export const CommandEvent = Schema.Union([
  CommandAdmittedEvent,
  CommandStartedEvent,
  CommandCompletedEvent,
  CommandFailedEvent,
  CommandCancelledEvent,
]);
export type CommandEvent = typeof CommandEvent.Type;

/** Durable reservation for the next run slot, committed before outbound delivery. */
export const runSchedulingRequestedEventType = makeEventType("RunSchedulingRequested");
export const RunSchedulingRequestedPayload = RunSchedulingRequest;
export type RunSchedulingRequestedPayload = typeof RunSchedulingRequestedPayload.Type;
export const RunSchedulingRequestedEvent = durableEventSchema(
  runSchedulingRequestedEventType,
  RunSchedulingRequestedPayload,
);
export type RunSchedulingRequestedEvent = typeof RunSchedulingRequestedEvent.Type;

/** Acknowledgment that the external authorizer durably accepted this request. */
export const runSchedulingDeliveredEventType = makeEventType("RunSchedulingDelivered");
export const RunSchedulingDeliveredPayload = Schema.Struct({ requestId: RunRequestId });
export type RunSchedulingDeliveredPayload = typeof RunSchedulingDeliveredPayload.Type;
export const RunSchedulingDeliveredEvent = durableEventSchema(
  runSchedulingDeliveredEventType,
  RunSchedulingDeliveredPayload,
);
export type RunSchedulingDeliveredEvent = typeof RunSchedulingDeliveredEvent.Type;

/** Revocation of a reservation whose work was cancelled, stopped, or superseded. */
export const runSchedulingInvalidatedEventType = makeEventType("RunSchedulingInvalidated");
export const RunSchedulingInvalidatedPayload = Schema.Struct({
  requestId: RunRequestId,
  reason: Schema.Literals(["stopped", "interrupted", "message-cancelled", "ineligible"]),
});
export type RunSchedulingInvalidatedPayload = typeof RunSchedulingInvalidatedPayload.Type;
export const RunSchedulingInvalidatedEvent = durableEventSchema(
  runSchedulingInvalidatedEventType,
  RunSchedulingInvalidatedPayload,
);
export type RunSchedulingInvalidatedEvent = typeof RunSchedulingInvalidatedEvent.Type;

/** Permission consumed atomically with RunStarted; never a standalone authorization. */
export const runSchedulingGrantedEventType = makeEventType("RunSchedulingGranted");
export const RunSchedulingGrantedPayload = Schema.Struct({ requestId: RunRequestId, runId: RunId });
export type RunSchedulingGrantedPayload = typeof RunSchedulingGrantedPayload.Type;
export const RunSchedulingGrantedEvent = durableEventSchema(
  runSchedulingGrantedEventType,
  RunSchedulingGrantedPayload,
);
export type RunSchedulingGrantedEvent = typeof RunSchedulingGrantedEvent.Type;

/** First-class durable lease wait recorded when async lease acquisition returns Wait. */
export const runLeaseAwaitedEventType = makeEventType("RunLeaseAwaited");
export const RunLeaseAwaitedPayload = Schema.Struct({
  commandId: CommandId,
  requestId: LeaseRequestId,
  work: RunSchedulingWork,
  reason: Schema.optionalKey(Schema.String),
  details: Schema.optionalKey(Schema.Unknown),
});
export type RunLeaseAwaitedPayload = typeof RunLeaseAwaitedPayload.Type;
export const RunLeaseAwaitedEvent = durableEventSchema(
  runLeaseAwaitedEventType,
  RunLeaseAwaitedPayload,
);
export type RunLeaseAwaitedEvent = typeof RunLeaseAwaitedEvent.Type;

/** Durable revocation of an awaited run capacity lease (stop, cancel, or startup recovery). */
export const runLeaseCancelledEventType = makeEventType("RunLeaseCancelled");
export const RunLeaseCancelledPayload = Schema.Struct({
  commandId: CommandId,
  requestId: LeaseRequestId,
  reason: Schema.String,
});
export type RunLeaseCancelledPayload = typeof RunLeaseCancelledPayload.Type;
export const RunLeaseCancelledEvent = durableEventSchema(
  runLeaseCancelledEventType,
  RunLeaseCancelledPayload,
);
export type RunLeaseCancelledEvent = typeof RunLeaseCancelledEvent.Type;

/** Framework facts for durable run authorization, lease waits, and delivery acknowledgment. */
export const RunSchedulingEvent = Schema.Union([
  RunSchedulingRequestedEvent,
  RunSchedulingDeliveredEvent,
  RunSchedulingInvalidatedEvent,
  RunSchedulingGrantedEvent,
  RunLeaseAwaitedEvent,
  RunLeaseCancelledEvent,
]);
export type RunSchedulingEvent = typeof RunSchedulingEvent.Type;

/** Event type values for durable message lifecycle events. */
export const systemMessageCommittedEventType = makeEventType("SystemMessageCommitted");
export const userMessageCommittedEventType = makeEventType("UserMessageCommitted");
export const steeringMessageQueuedEventType = makeEventType("SteeringMessageQueued");
export const steeringMessageCancelledEventType = makeEventType("SteeringMessageCancelled");
export const userMessageSubmittedEventType = makeEventType("UserMessageSubmitted");
export const userMessagePromotedEventType = makeEventType("UserMessagePromoted");
export const userMessageCancelledEventType = makeEventType("UserMessageCancelled");
export const messageQueuePausedEventType = makeEventType("MessageQueuePaused");
export const pendingMessagesPausedEventType = makeEventType("PendingMessagesPaused");
export const assistantMessageCommittedEventType = makeEventType("AssistantMessageCommitted");
export const assistantMessageImportedEventType = makeEventType("AssistantMessageImported");
export const assistantPartialCommittedEventType = makeEventType("AssistantPartialCommitted");

/** Semantic assistant content derived from canonical prompt parts for query convenience. */
export const AssistantMessageContent = Schema.Struct({
  text: Schema.String,
  reasoning: Schema.optionalKey(Schema.String),
});
export type AssistantMessageContent = typeof AssistantMessageContent.Type;

/** Exact assistant-role prompt parts sent to the model for cache-faithful replay. */
export const AssistantPromptPart = Schema.Union([
  Prompt.TextPart,
  Prompt.FilePart,
  Prompt.ReasoningPart,
  Prompt.ToolCallPart,
  Prompt.ToolResultPart,
  Prompt.ToolApprovalRequestPart,
]);
export type AssistantPromptPart = typeof AssistantPromptPart.Type;

/** Exact non-empty assistant-role prompt content sent to the model. */
export const AssistantPromptParts = Schema.NonEmptyArray(AssistantPromptPart);
export type AssistantPromptParts = typeof AssistantPromptParts.Type;

/** Exact assistant tool-call prompt part with EDA-branded provider identity. */
export const ToolCallPromptPart = Schema.Struct({
  ...Prompt.ToolCallPart.fields,
  id: ProviderPartId,
  name: ToolName,
});
export type ToolCallPromptPart = typeof ToolCallPromptPart.Type;

/** Exact tool-role prompt part sent to the model with EDA-branded provider identity. */
export const ToolPromptPart = Schema.Struct({
  ...Prompt.ToolResultPart.fields,
  id: ProviderPartId,
  name: ToolName,
});
export type ToolPromptPart = typeof ToolPromptPart.Type;

/** Payload recorded when app instructions become durable system-message context. */
export const SystemMessageCommittedPayload = Schema.Struct({
  messageId: MessageId,
  content: SystemPromptText,
});
export type SystemMessageCommittedPayload = typeof SystemMessageCommittedPayload.Type;
export const SystemMessageCommittedEvent = durableEventSchema(
  systemMessageCommittedEventType,
  SystemMessageCommittedPayload,
);
export type SystemMessageCommittedEvent = typeof SystemMessageCommittedEvent.Type;

/** Payload recorded when a user message becomes durable session context. */
export const UserMessageCommittedPayload = Schema.Struct({
  commandId: CommandId,
  messageId: MessageId,
  content: UserMessageContent,
});
export type UserMessageCommittedPayload = typeof UserMessageCommittedPayload.Type;
export const UserMessageCommittedEvent = durableEventSchema(
  userMessageCommittedEventType,
  UserMessageCommittedPayload,
);
export type UserMessageCommittedEvent = typeof UserMessageCommittedEvent.Type;

/** Payload recorded when steering context is queued for a future turn. */
export const SteeringMessageQueuedPayload = Schema.Struct({
  commandId: CommandId,
  messageId: MessageId,
  runId: RunId,
  content: UserMessageContent,
});
export type SteeringMessageQueuedPayload = typeof SteeringMessageQueuedPayload.Type;
export const SteeringMessageQueuedEvent = durableEventSchema(
  steeringMessageQueuedEventType,
  SteeringMessageQueuedPayload,
);
export type SteeringMessageQueuedEvent = typeof SteeringMessageQueuedEvent.Type;

/** Payload recorded when queued steering will never be consumed by its target run. */
export const SteeringMessageCancelledPayload = Schema.Struct({
  messageId: MessageId,
  runId: RunId,
  reason: Schema.String,
});
export type SteeringMessageCancelledPayload = typeof SteeringMessageCancelledPayload.Type;
export const SteeringMessageCancelledEvent = durableEventSchema(
  steeringMessageCancelledEventType,
  SteeringMessageCancelledPayload,
);
export type SteeringMessageCancelledEvent = typeof SteeringMessageCancelledEvent.Type;

export const UserMessageDisposition = Schema.Literals(["queue", "steer"]);
export type UserMessageDisposition = typeof UserMessageDisposition.Type;

export const UserMessageSubmittedPayload = Schema.Struct({
  commandId: CommandId,
  messageId: MessageId,
  disposition: UserMessageDisposition,
  content: UserMessageContent,
});
export type UserMessageSubmittedPayload = typeof UserMessageSubmittedPayload.Type;
export const UserMessageSubmittedEvent = durableEventSchema(
  userMessageSubmittedEventType,
  UserMessageSubmittedPayload,
);
export type UserMessageSubmittedEvent = typeof UserMessageSubmittedEvent.Type;

export const UserMessagePromotedPayload = Schema.Struct({
  commandId: CommandId,
  messageId: MessageId,
  from: Schema.Literal("queue"),
  to: Schema.Literal("steer"),
});
export type UserMessagePromotedPayload = typeof UserMessagePromotedPayload.Type;
export const UserMessagePromotedEvent = durableEventSchema(
  userMessagePromotedEventType,
  UserMessagePromotedPayload,
);
export type UserMessagePromotedEvent = typeof UserMessagePromotedEvent.Type;

export const UserMessageCancellationReason = Schema.Literals([
  "edit",
  "user-cancel",
  "clear-paused-queue",
]);
export type UserMessageCancellationReason = typeof UserMessageCancellationReason.Type;
export const UserMessageCancelledPayload = Schema.Struct({
  commandId: CommandId,
  messageId: MessageId,
  reason: UserMessageCancellationReason,
});
export type UserMessageCancelledPayload = typeof UserMessageCancelledPayload.Type;
export const UserMessageCancelledEvent = durableEventSchema(
  userMessageCancelledEventType,
  UserMessageCancelledPayload,
);
export type UserMessageCancelledEvent = typeof UserMessageCancelledEvent.Type;

/** Legacy V1 pause fact retained for replay compatibility. */
export const MessageQueuePausedPayload = Schema.Struct({
  stopCommandId: CommandId,
  runId: RunId,
  messageIds: Schema.Array(MessageId),
  reason: Schema.Literal("user-interrupted"),
});
export type MessageQueuePausedPayload = typeof MessageQueuePausedPayload.Type;
export const MessageQueuePausedEvent = durableEventSchema(
  messageQueuePausedEventType,
  MessageQueuePausedPayload,
);
export type MessageQueuePausedEvent = typeof MessageQueuePausedEvent.Type;

const PendingMessagesPausedFields = {
  interruptionCommandId: CommandId,
  messageIds: Schema.NonEmptyArray(MessageId),
  reason: Schema.Literal("user-interrupted"),
};
/** A pause refers to the running lifecycle, a pending scheduling request, or an awaiting lease. */
export const PendingMessagesPausedPayload = Schema.Union([
  Schema.Struct({ ...PendingMessagesPausedFields, runId: RunId }),
  Schema.Struct({ ...PendingMessagesPausedFields, runRequestId: RunRequestId }),
  Schema.Struct({ ...PendingMessagesPausedFields, leaseRequestId: LeaseRequestId }),
]);
export type PendingMessagesPausedPayload = typeof PendingMessagesPausedPayload.Type;
export const PendingMessagesPausedEvent = durableEventSchema(
  pendingMessagesPausedEventType,
  PendingMessagesPausedPayload,
);
export type PendingMessagesPausedEvent = typeof PendingMessagesPausedEvent.Type;

/** Payload recorded when an assistant message is durably finalized. */
export const AssistantMessageCommittedPayload = Schema.Struct({
  messageId: MessageId,
  runId: RunId,
  turnId: TurnId,
  inferenceId: InferenceId,
  promptParts: AssistantPromptParts,
});
export type AssistantMessageCommittedPayload = typeof AssistantMessageCommittedPayload.Type;
export const AssistantMessageCommittedEvent = durableEventSchema(
  assistantMessageCommittedEventType,
  AssistantMessageCommittedPayload,
);
export type AssistantMessageCommittedEvent = typeof AssistantMessageCommittedEvent.Type;

/** Payload recorded when pre-existing assistant context is imported from an external transport. */
export const AssistantMessageImportedPayload = Schema.Struct({
  messageId: MessageId,
  runId: RunId,
  turnId: TurnId,
  inferenceId: InferenceId,
  promptParts: AssistantPromptParts,
});
export type AssistantMessageImportedPayload = typeof AssistantMessageImportedPayload.Type;
export const AssistantMessageImportedEvent = durableEventSchema(
  assistantMessageImportedEventType,
  AssistantMessageImportedPayload,
);
export type AssistantMessageImportedEvent = typeof AssistantMessageImportedEvent.Type;

/** Payload recorded when a partial assistant message is preserved durably. */
export const AssistantPartialCommittedPayload = Schema.Struct({
  messageId: MessageId,
  runId: RunId,
  turnId: TurnId,
  inferenceId: InferenceId,
  promptParts: AssistantPromptParts,
  reason: Schema.String,
});
export type AssistantPartialCommittedPayload = typeof AssistantPartialCommittedPayload.Type;
export const AssistantPartialCommittedEvent = durableEventSchema(
  assistantPartialCommittedEventType,
  AssistantPartialCommittedPayload,
);
export type AssistantPartialCommittedEvent = typeof AssistantPartialCommittedEvent.Type;

/** Durable event union for message commit/queue boundaries. */
export const MessageEvent = Schema.Union([
  SystemMessageCommittedEvent,
  UserMessageCommittedEvent,
  SteeringMessageQueuedEvent,
  SteeringMessageCancelledEvent,
  UserMessageSubmittedEvent,
  UserMessagePromotedEvent,
  UserMessageCancelledEvent,
  MessageQueuePausedEvent,
  PendingMessagesPausedEvent,
  AssistantMessageCommittedEvent,
  AssistantMessageImportedEvent,
  AssistantPartialCommittedEvent,
]);
export type MessageEvent = typeof MessageEvent.Type;

/** Event type values for durable run lifecycle events. */
export const runStartedEventType = makeEventType("RunStarted");
export const runCompletedEventType = makeEventType("RunCompleted");
export const runFailedEventType = makeEventType("RunFailed");
/** @deprecated Legacy terminal retained for durable replay. Emit `RunFailed` with an interruption-coded `FailurePayload` instead. */
export const runInterruptedEventType = makeEventType("RunInterrupted");

/** Payload recorded when a run starts with its intended model selection. */
export const RunStartedPayload = Schema.Struct({
  runId: RunId,
  commandIds: Schema.Array(CommandId),
  modelSelection: ModelSelectionPayload,
  trace: EDARunTrace.pipe(Schema.withConstructorDefault(Effect.sync(() => makeEDARunTrace()))),
  leaseToken: Schema.optionalKey(LeaseToken),
  leaseRequestId: Schema.optionalKey(LeaseRequestId),
});
export type RunStartedPayload = typeof RunStartedPayload.Type;
export const RunStartedEvent = durableEventSchema(runStartedEventType, RunStartedPayload);
export type RunStartedEvent = typeof RunStartedEvent.Type;

/** Payload recorded when a run completes. */
export const RunCompletedPayload = Schema.Struct({ runId: RunId });
export type RunCompletedPayload = typeof RunCompletedPayload.Type;
export const RunCompletedEvent = durableEventSchema(runCompletedEventType, RunCompletedPayload);
export type RunCompletedEvent = typeof RunCompletedEvent.Type;

/** Payload recorded when a run fails. */
export const RunFailedPayload = Schema.Struct({ runId: RunId, error: FailurePayload });
export type RunFailedPayload = typeof RunFailedPayload.Type;
export const RunFailedEvent = durableEventSchema(runFailedEventType, RunFailedPayload);
export type RunFailedEvent = typeof RunFailedEvent.Type;

/** @deprecated Legacy payload retained for durable replay. New interruptions use `RunFailedPayload` with `error.code = "run.interrupted"`. */
export const RunInterruptedPayload = Schema.Struct({ runId: RunId, reason: Schema.String });
/** @deprecated Use `RunFailedPayload` with interruption metadata. */
export type RunInterruptedPayload = typeof RunInterruptedPayload.Type;
/** @deprecated Legacy event schema retained for durable replay; new producers emit `RunFailedEvent`. */
export const RunInterruptedEvent = durableEventSchema(
  runInterruptedEventType,
  RunInterruptedPayload,
);
/** @deprecated Use `RunFailedEvent` with interruption metadata. */
export type RunInterruptedEvent = typeof RunInterruptedEvent.Type;

/** Durable event union for run lifecycle boundaries. */
export const RunEvent = Schema.Union([
  RunStartedEvent,
  RunCompletedEvent,
  RunFailedEvent,
  RunInterruptedEvent,
]);
export type RunEvent = typeof RunEvent.Type;

/** Event type value for the durable barrier written after real startup recovery work. */
export const recoveryCompletedEventType = makeEventType("RecoveryCompleted");

/** Explicit relationship between an interrupted run and its startup-recovery replacement. */
export const RecoveryContinuation = Schema.Struct({
  commandId: CommandId,
  interruptedRunId: RunId,
  replacementRunId: RunId,
});
export type RecoveryContinuation = typeof RecoveryContinuation.Type;

/**
 * Durable completion barrier for a startup recovery transaction that repaired
 * unfinished state. Idle runtime construction does not emit this event.
 */
export const RecoveryCompletedPayload = Schema.Struct({
  trigger: Schema.Literal("runtime-restart"),
  continuation: Schema.optionalKey(RecoveryContinuation),
});
export type RecoveryCompletedPayload = typeof RecoveryCompletedPayload.Type;
export const RecoveryCompletedEvent = durableEventSchema(
  recoveryCompletedEventType,
  RecoveryCompletedPayload,
);
export type RecoveryCompletedEvent = typeof RecoveryCompletedEvent.Type;

/** Durable facts written only by the framework startup-recovery transaction. */
export const RecoveryEvent = RecoveryCompletedEvent;
export type RecoveryEvent = typeof RecoveryEvent.Type;

/** Event type values for durable turn lifecycle events. */
export const turnStartedEventType = makeEventType("TurnStarted");
export const turnCompletedEventType = makeEventType("TurnCompleted");
export const turnFailedEventType = makeEventType("TurnFailed");
/** @deprecated Legacy terminal retained for durable replay. Emit `TurnFailed` with an interruption-coded `FailurePayload` instead. */
export const turnStoppedEventType = makeEventType("TurnStopped");

/** Payload recorded when one turn starts inside a run. */
export const TurnStartedPayload = Schema.Struct({
  runId: RunId,
  turnId: TurnId,
  inputMessageIds: Schema.optionalKey(Schema.Array(MessageId)),
});
export type TurnStartedPayload = typeof TurnStartedPayload.Type;
export const TurnStartedEvent = durableEventSchema(turnStartedEventType, TurnStartedPayload);
export type TurnStartedEvent = typeof TurnStartedEvent.Type;

/** Payload recorded when one turn completes. */
export const TurnCompletedPayload = Schema.Struct({
  runId: RunId,
  turnId: TurnId,
  usage: Schema.optionalKey(UsagePayload),
});
export type TurnCompletedPayload = typeof TurnCompletedPayload.Type;
export const TurnCompletedEvent = durableEventSchema(turnCompletedEventType, TurnCompletedPayload);
export type TurnCompletedEvent = typeof TurnCompletedEvent.Type;

/** Payload recorded when one turn fails. */
export const TurnFailedPayload = Schema.Struct({
  runId: RunId,
  turnId: TurnId,
  error: FailurePayload,
});
export type TurnFailedPayload = typeof TurnFailedPayload.Type;
export const TurnFailedEvent = durableEventSchema(turnFailedEventType, TurnFailedPayload);
export type TurnFailedEvent = typeof TurnFailedEvent.Type;

/** @deprecated Legacy payload retained for durable replay. New stops use `TurnFailedPayload` with `error.code = "turn.interrupted"`. */
export const TurnStoppedPayload = Schema.Struct({
  runId: RunId,
  turnId: TurnId,
  reason: Schema.String,
});
/** @deprecated Use `TurnFailedPayload` with interruption metadata. */
export type TurnStoppedPayload = typeof TurnStoppedPayload.Type;
/** @deprecated Legacy event schema retained for durable replay; new producers emit `TurnFailedEvent`. */
export const TurnStoppedEvent = durableEventSchema(turnStoppedEventType, TurnStoppedPayload);
/** @deprecated Use `TurnFailedEvent` with interruption metadata. */
export type TurnStoppedEvent = typeof TurnStoppedEvent.Type;

/** Durable event union for turn lifecycle boundaries. */
export const TurnEvent = Schema.Union([
  TurnStartedEvent,
  TurnCompletedEvent,
  TurnFailedEvent,
  TurnStoppedEvent,
]);
export type TurnEvent = typeof TurnEvent.Type;

/** Event type values for durable model-inference lifecycle events. */
export const inferenceStartedEventType = makeEventType("InferenceStarted");
export const inferenceCompletedEventType = makeEventType("InferenceCompleted");
export const inferenceFailedEventType = makeEventType("InferenceFailed");

/** Payload recorded when one model inference starts for a turn. */
export const InferenceStartedPayload = Schema.Struct({
  runId: RunId,
  turnId: TurnId,
  inferenceId: InferenceId,
});
export type InferenceStartedPayload = typeof InferenceStartedPayload.Type;
export const InferenceStartedEvent = durableEventSchema(
  inferenceStartedEventType,
  InferenceStartedPayload,
);
export type InferenceStartedEvent = typeof InferenceStartedEvent.Type;

/** Payload recorded when one model inference completes. */
export const InferenceCompletedPayload = Schema.Struct({
  runId: RunId,
  turnId: TurnId,
  inferenceId: InferenceId,
  finishReason: Schema.optionalKey(Schema.String),
  usage: Schema.optionalKey(UsagePayload),
  responseMetadata: Schema.optionalKey(Schema.Unknown),
  finishMetadata: Schema.optionalKey(Schema.Unknown),
});
export type InferenceCompletedPayload = typeof InferenceCompletedPayload.Type;
export const InferenceCompletedEvent = durableEventSchema(
  inferenceCompletedEventType,
  InferenceCompletedPayload,
);
export type InferenceCompletedEvent = typeof InferenceCompletedEvent.Type;

/** Payload recorded when one model inference fails or is interrupted. */
export const InferenceFailedPayload = Schema.Struct({
  runId: RunId,
  turnId: TurnId,
  inferenceId: InferenceId,
  error: FailurePayload,
});
export type InferenceFailedPayload = typeof InferenceFailedPayload.Type;
export const InferenceFailedEvent = durableEventSchema(
  inferenceFailedEventType,
  InferenceFailedPayload,
);
export type InferenceFailedEvent = typeof InferenceFailedEvent.Type;

/** Durable event union for canonical model-inference lifecycle boundaries. */
export const InferenceEvent = Schema.Union([
  InferenceStartedEvent,
  InferenceCompletedEvent,
  InferenceFailedEvent,
]);
export type InferenceEvent = typeof InferenceEvent.Type;

/** Event type values for durable tool lifecycle events. */
export const toolCallCreatedEventType = makeEventType("ToolCallCreated");
export const toolCallRejectedEventType = makeEventType("ToolCallRejected");
export const toolCallStartedEventType = makeEventType("ToolCallStarted");
export const toolCallCompletedEventType = makeEventType("ToolCallCompleted");
export const toolCallFailedEventType = makeEventType("ToolCallFailed");

/** Reason a model-requested tool call was rejected before execution. */
export const ToolCallRejectionReason = Schema.Literals(["unknown-tool", "invalid-params"]);
export type ToolCallRejectionReason = typeof ToolCallRejectionReason.Type;

/** Exact synthetic tool-result feedback for a rejected model-requested tool call. */
export const ToolCallRejectionFeedback = Schema.Struct({
  message: Schema.String,
  reason: ToolCallRejectionReason,
  modelFeedback: Schema.NonEmptyString,
});
export type ToolCallRejectionFeedback = typeof ToolCallRejectionFeedback.Type;

/** Exact prompt part for a rejected model-requested tool call. */
export const ToolRejectionPromptPart = Schema.Struct({
  ...ToolPromptPart.fields,
  isFailure: Schema.Literal(true),
  result: ToolCallRejectionFeedback,
});
export type ToolRejectionPromptPart = typeof ToolRejectionPromptPart.Type;

/** Exact prompt part for a successful framework-owned tool result. */
export const ToolSuccessPromptPart = Schema.Struct({
  ...ToolPromptPart.fields,
  isFailure: Schema.Literal(false),
  result: Schema.Unknown,
});
export type ToolSuccessPromptPart = typeof ToolSuccessPromptPart.Type;

/** Exact prompt part for a failed framework-owned tool result. */
export const ToolFailurePromptPart = Schema.Struct({
  ...ToolPromptPart.fields,
  isFailure: Schema.Literal(true),
  result: FailurePayload,
});
export type ToolFailurePromptPart = typeof ToolFailurePromptPart.Type;

/** Payload recorded once streamed tool parameters validate and become executable. */
export const ToolCallCreatedPayload = Schema.Struct({
  runId: RunId,
  turnId: TurnId,
  inferenceId: InferenceId,
  toolCallId: ToolCallId,
  promptPart: ToolCallPromptPart,
});
export type ToolCallCreatedPayload = typeof ToolCallCreatedPayload.Type;
export const ToolCallCreatedEvent = durableEventSchema(
  toolCallCreatedEventType,
  ToolCallCreatedPayload,
);
export type ToolCallCreatedEvent = typeof ToolCallCreatedEvent.Type;

/** Payload recorded when a model-requested tool call is not executable. */
export const ToolCallRejectedPayload = Schema.Struct({
  runId: RunId,
  turnId: TurnId,
  inferenceId: InferenceId,
  toolCallId: ToolCallId,
  promptPart: ToolRejectionPromptPart,
});
export type ToolCallRejectedPayload = typeof ToolCallRejectedPayload.Type;
export const ToolCallRejectedEvent = durableEventSchema(
  toolCallRejectedEventType,
  ToolCallRejectedPayload,
);
export type ToolCallRejectedEvent = typeof ToolCallRejectedEvent.Type;

/**
 * One execution attempt of a framework-owned tool call. The first start carries no `attempt`
 * (attempt 1). Startup recovery re-invokes a started call whose tool declares
 * `ToolRecovery: "reinvoke"` by committing another start with the next `attempt` before
 * running it, so the attempt count survives a runtime that dies again mid-reinvocation.
 */
export const ToolCallStartedPayload = Schema.Struct({
  toolCallId: ToolCallId,
  attempt: Schema.optionalKey(Schema.Int.check(Schema.isGreaterThanOrEqualTo(2))),
});
export type ToolCallStartedPayload = typeof ToolCallStartedPayload.Type;
export const ToolCallStartedEvent = durableEventSchema(
  toolCallStartedEventType,
  ToolCallStartedPayload,
);
export type ToolCallStartedEvent = typeof ToolCallStartedEvent.Type;

/** Payload recorded when a tool call completes with a result. */
export const ToolCallCompletedPayload = Schema.Struct({
  toolCallId: ToolCallId,
  promptPart: ToolSuccessPromptPart,
});
export type ToolCallCompletedPayload = typeof ToolCallCompletedPayload.Type;
export const ToolCallCompletedEvent = durableEventSchema(
  toolCallCompletedEventType,
  ToolCallCompletedPayload,
);
export type ToolCallCompletedEvent = typeof ToolCallCompletedEvent.Type;

/** Payload recorded when a tool call fails. */
export const ToolCallFailedPayload = Schema.Struct({
  toolCallId: ToolCallId,
  error: Schema.optionalKey(FailurePayload),
  promptPart: ToolFailurePromptPart,
});
export type ToolCallFailedPayload = typeof ToolCallFailedPayload.Type;
export const ToolCallFailedEvent = durableEventSchema(
  toolCallFailedEventType,
  ToolCallFailedPayload,
);
export type ToolCallFailedEvent = typeof ToolCallFailedEvent.Type;

/** Durable event union for tool lifecycle boundaries. */
export const ToolCallEvent = Schema.Union([
  ToolCallCreatedEvent,
  ToolCallRejectedEvent,
  ToolCallStartedEvent,
  ToolCallCompletedEvent,
  ToolCallFailedEvent,
]);
export type ToolCallEvent = typeof ToolCallEvent.Type;

/** Event type values for durable stop-control events. */
export const stopTurnRequestedEventType = makeEventType("StopTurnRequested");
export const stopTurnAppliedEventType = makeEventType("StopTurnApplied");

/** Payload recorded when a stop command targets active or future turn work. */
export const StopTurnRequestedPayload = Schema.Struct({
  commandId: CommandId,
  runId: Schema.optionalKey(RunId),
  turnId: Schema.optionalKey(TurnId),
});
export type StopTurnRequestedPayload = typeof StopTurnRequestedPayload.Type;
export const StopTurnRequestedEvent = durableEventSchema(
  stopTurnRequestedEventType,
  StopTurnRequestedPayload,
);
export type StopTurnRequestedEvent = typeof StopTurnRequestedEvent.Type;

/** Payload recorded when a stop request has affected runtime work. */
export const StopTurnAppliedPayload = Schema.Struct({
  commandId: CommandId,
  runId: RunId,
  turnId: TurnId,
  inferenceId: Schema.optionalKey(InferenceId),
});
export type StopTurnAppliedPayload = typeof StopTurnAppliedPayload.Type;
export const StopTurnAppliedEvent = durableEventSchema(
  stopTurnAppliedEventType,
  StopTurnAppliedPayload,
);
export type StopTurnAppliedEvent = typeof StopTurnAppliedEvent.Type;

/** Durable event union for stop-request lifecycle boundaries. */
export const StopControlEvent = Schema.Union([StopTurnRequestedEvent, StopTurnAppliedEvent]);
export type StopControlEvent = typeof StopControlEvent.Type;

/** Event type values for durable context and compaction events. */
export const contextProjectedEventType = makeEventType("ContextProjected");
export const compactionRequestedEventType = makeEventType("CompactionRequested");
export const compactionStartedEventType = makeEventType("CompactionStarted");
export const summaryCreatedEventType = makeEventType("SummaryCreated");
export const compactionCompletedEventType = makeEventType("CompactionCompleted");
export const contextRebasedEventType = makeEventType("ContextRebased");
export const compactionFailedEventType = makeEventType("CompactionFailed");

/** Payload recorded when the prompt context projection advances. */
export const ContextProjectedPayload = Schema.Struct({
  contextVersion: ContextVersion,
  throughSeq: SequenceNumber,
});
export type ContextProjectedPayload = typeof ContextProjectedPayload.Type;
export const ContextProjectedEvent = durableEventSchema(
  contextProjectedEventType,
  ContextProjectedPayload,
);
export type ContextProjectedEvent = typeof ContextProjectedEvent.Type;

/** Payload recorded when compaction is requested for a durable range. */
export const CompactionRequestedPayload = Schema.Struct({
  compactionId: CompactionId,
  sourceFromSeq: SequenceNumber,
  sourceToSeq: SequenceNumber,
});
export type CompactionRequestedPayload = typeof CompactionRequestedPayload.Type;
export const CompactionRequestedEvent = durableEventSchema(
  compactionRequestedEventType,
  CompactionRequestedPayload,
);
export type CompactionRequestedEvent = typeof CompactionRequestedEvent.Type;

/** Payload recorded when compaction starts. */
export const CompactionStartedPayload = Schema.Struct({ compactionId: CompactionId });
export type CompactionStartedPayload = typeof CompactionStartedPayload.Type;
export const CompactionStartedEvent = durableEventSchema(
  compactionStartedEventType,
  CompactionStartedPayload,
);
export type CompactionStartedEvent = typeof CompactionStartedEvent.Type;

/** Payload recorded when a summary artifact is created. */
export const SummaryCreatedPayload = Schema.Struct({
  compactionId: CompactionId,
  summaryId: SummaryId,
  sourceFromSeq: SequenceNumber,
  sourceToSeq: SequenceNumber,
  summary: Schema.Unknown,
});
export type SummaryCreatedPayload = typeof SummaryCreatedPayload.Type;
export const SummaryCreatedEvent = durableEventSchema(
  summaryCreatedEventType,
  SummaryCreatedPayload,
);
export type SummaryCreatedEvent = typeof SummaryCreatedEvent.Type;

/** Payload recorded when compaction completes. */
export const CompactionCompletedPayload = Schema.Struct({
  compactionId: CompactionId,
  modelSelection: Schema.optionalKey(ModelSelectionPayload),
  usage: Schema.optionalKey(UsagePayload),
});
export type CompactionCompletedPayload = typeof CompactionCompletedPayload.Type;
export const CompactionCompletedEvent = durableEventSchema(
  compactionCompletedEventType,
  CompactionCompletedPayload,
);
export type CompactionCompletedEvent = typeof CompactionCompletedEvent.Type;

/** Payload recorded when durable context is rebased onto a summary. */
export const ContextRebasedPayload = Schema.Struct({
  compactionId: CompactionId,
  summaryId: SummaryId,
  contextVersion: ContextVersion,
  retainedFromContextSeq: SequenceNumber,
});
export type ContextRebasedPayload = typeof ContextRebasedPayload.Type;
export const ContextRebasedEvent = durableEventSchema(
  contextRebasedEventType,
  ContextRebasedPayload,
);
export type ContextRebasedEvent = typeof ContextRebasedEvent.Type;

/** Payload recorded when compaction fails. */
export const CompactionFailedPayload = Schema.Struct({
  compactionId: CompactionId,
  error: FailurePayload,
  modelSelection: Schema.optionalKey(ModelSelectionPayload),
  usage: Schema.optionalKey(UsagePayload),
});
export type CompactionFailedPayload = typeof CompactionFailedPayload.Type;
export const CompactionFailedEvent = durableEventSchema(
  compactionFailedEventType,
  CompactionFailedPayload,
);
export type CompactionFailedEvent = typeof CompactionFailedEvent.Type;

/** Durable event union for context projection and compaction boundaries. */
export const ContextAndCompactionEvent = Schema.Union([
  ContextProjectedEvent,
  CompactionRequestedEvent,
  CompactionStartedEvent,
  SummaryCreatedEvent,
  CompactionCompletedEvent,
  ContextRebasedEvent,
  CompactionFailedEvent,
]);
export type ContextAndCompactionEvent = typeof ContextAndCompactionEvent.Type;

/** Event type values for durable BaseState lifecycle events. */
export const baseStateRequestedEventType = makeEventType("BaseStateRequested");
export const baseStateCreatedEventType = makeEventType("BaseStateCreated");
export const baseStateFailedEventType = makeEventType("BaseStateFailed");

/** Payload recorded when durable BaseState generation is requested. */
export const BaseStateRequestedPayload = Schema.Struct({
  baseStateId: BaseStateId,
  requestedThroughSeq: SequenceNumber,
});
export type BaseStateRequestedPayload = typeof BaseStateRequestedPayload.Type;
export const BaseStateRequestedEvent = durableEventSchema(
  baseStateRequestedEventType,
  BaseStateRequestedPayload,
);
export type BaseStateRequestedEvent = typeof BaseStateRequestedEvent.Type;

/** Payload recorded when a BaseState snapshot is created. */
export const BaseStateCreatedPayload = Schema.Struct({
  baseStateId: BaseStateId,
  coversThroughSeq: SequenceNumber,
});
export type BaseStateCreatedPayload = typeof BaseStateCreatedPayload.Type;
export const BaseStateCreatedEvent = durableEventSchema(
  baseStateCreatedEventType,
  BaseStateCreatedPayload,
);
export type BaseStateCreatedEvent = typeof BaseStateCreatedEvent.Type;

/** Payload recorded when BaseState generation fails. */
export const BaseStateFailedPayload = Schema.Struct({
  baseStateId: BaseStateId,
  error: FailurePayload,
});
export type BaseStateFailedPayload = typeof BaseStateFailedPayload.Type;
export const BaseStateFailedEvent = durableEventSchema(
  baseStateFailedEventType,
  BaseStateFailedPayload,
);
export type BaseStateFailedEvent = typeof BaseStateFailedEvent.Type;

/** Durable event union for BaseState lifecycle boundaries. */
export const BaseStateEvent = Schema.Union([
  BaseStateRequestedEvent,
  BaseStateCreatedEvent,
  BaseStateFailedEvent,
]);
export type BaseStateEvent = typeof BaseStateEvent.Type;

/** Retained pre-inference lifecycle facts. Attempt identities remain unchanged in storage and on wire. */
export const LegacyTurnAttemptStartedEvent = durableEventSchema(
  makeEventType("TurnAttemptStarted"),
  Schema.Struct({ runId: RunId, turnId: TurnId, attemptId: InferenceId }),
);

/** A successful historical provider request; multiple attempts can belong to one historical turn. */
export const LegacyTurnAttemptCompletedEvent = durableEventSchema(
  makeEventType("TurnAttemptCompleted"),
  Schema.Struct({
    runId: RunId,
    turnId: TurnId,
    attemptId: InferenceId,
    finishReason: Schema.optionalKey(Schema.String),
    usage: Schema.optionalKey(UsagePayload),
    responseMetadata: Schema.optionalKey(Schema.Unknown),
    finishMetadata: Schema.optionalKey(Schema.Unknown),
  }),
);

/** Historical assistant content links to the original attempt rather than a renamed event. */
export const LegacyAssistantMessageCommittedEvent = durableEventSchema(
  assistantMessageCommittedEventType,
  Schema.Struct({
    messageId: MessageId,
    runId: RunId,
    turnId: TurnId,
    attemptId: InferenceId,
    promptParts: AssistantPromptParts,
  }),
);

/** Historical tool decisions retain their attempt and turn references during replay. */
export const LegacyToolCallCreatedEvent = durableEventSchema(
  toolCallCreatedEventType,
  Schema.Struct({
    runId: RunId,
    turnId: TurnId,
    attemptId: InferenceId,
    toolCallId: ToolCallId,
    promptPart: ToolCallPromptPart,
  }),
);

/** Explicitly supported historical shapes; unknown event types and versions remain errors. */
export const LegacyAttemptEvent = Schema.Union([
  LegacyTurnAttemptStartedEvent,
  LegacyTurnAttemptCompletedEvent,
  LegacyAssistantMessageCommittedEvent,
  LegacyToolCallCreatedEvent,
]);

/**
 * Interprets retained attempt references solely for domain folding. It never changes the stored
 * envelope, stream position, or wire event. Historical turns retain all of their attempts;
 * this deliberately does not split turns or manufacture lifecycle events.
 */
export const interpretLegacyAttemptForReduction = (
  event: EDADurableEvent,
): CurrentEDADurableEvent => {
  if (event.type === "TurnAttemptStarted") {
    return {
      ...event,
      type: inferenceStartedEventType,
      payload: { ...event.payload, inferenceId: event.payload.attemptId },
    };
  }
  if (event.type === "TurnAttemptCompleted") {
    return {
      ...event,
      type: inferenceCompletedEventType,
      payload: { ...event.payload, inferenceId: event.payload.attemptId },
    };
  }
  // Current events are already decoded at the store boundary. Only ambiguous legacy
  // payloads with both IDs need schema precedence; unrelated events need no decode.
  if (
    isLegacyAssistant(event) &&
    !("inferenceId" in event.payload && Schema.is(AssistantMessageCommittedEvent)(event))
  ) {
    return { ...event, payload: { ...event.payload, inferenceId: event.payload.attemptId } };
  }
  if (
    isLegacyToolCall(event) &&
    !("inferenceId" in event.payload && Schema.is(ToolCallCreatedEvent)(event))
  ) {
    return { ...event, payload: { ...event.payload, inferenceId: event.payload.attemptId } };
  }
  return event;
};

const isLegacyAssistant = (
  event: EDADurableEvent,
): event is typeof LegacyAssistantMessageCommittedEvent.Type =>
  event.type === assistantMessageCommittedEventType && "attemptId" in event.payload;
const isLegacyToolCall = (
  event: EDADurableEvent,
): event is typeof LegacyToolCallCreatedEvent.Type =>
  event.type === toolCallCreatedEventType && "attemptId" in event.payload;

/** Built-in durable event union for framework-owned session facts, including retained historical schemas. */
export const CurrentEDADurableEvent = Schema.Union([
  SessionConfiguredEvent,
  DeciderAcceptedEvent,
  RunSchedulingEvent,
  CommandEvent,
  MessageEvent,
  RunEvent,
  RecoveryEvent,
  TurnEvent,
  InferenceEvent,
  ToolCallEvent,
  StopControlEvent,
  ContextAndCompactionEvent,
  BaseStateEvent,
]);
export type CurrentEDADurableEvent = typeof CurrentEDADurableEvent.Type;
/** Retained historical facts remain readable without rewriting the event journal. */
export const EDADurableEvent = Schema.Union([LegacyAttemptEvent, CurrentEDADurableEvent]);
export type EDADurableEvent = typeof EDADurableEvent.Type;

/** Current V1 framework durable event schema. Future versions route beside this alias. */
export const EDADurableEventV1 = EDADurableEvent;
export type EDADurableEventV1 = typeof EDADurableEventV1.Type;

/** Framework facts from other EDA versions keep payload fields this version does not model. */
const decodeEDADurableEventV1 = decodeRetainingExcessPayload(EDADurableEventV1);
const decodeEnvelope = Schema.decodeUnknownSync(DurableEventEnvelope);

/** Decode one framework-owned durable event through the namespace/type/version router. */
export const decodeUnknownEDADurableEventSync = (input: unknown): EDADurableEvent => {
  return decodeFrameworkEnvelope(decodeEnvelope(input));
};

const decodeFrameworkEnvelope = (envelope: DurableEventEnvelope): EDADurableEvent => {
  if (envelope.namespace !== effectDurableAgentNamespace) {
    throw new Error(
      `EDADurableEvent decoder only accepts namespace ${effectDurableAgentNamespace}; received ${envelope.namespace}`,
    );
  }

  switch (envelope.schemaVersion) {
    case schemaV1:
      return decodeEDADurableEventV1(envelope);
    default:
      throw new Error(
        `Unsupported EDA durable event schemaVersion ${envelope.schemaVersion} for ${envelope.type}`,
      );
  }
};

/** Effectful V1+ router for untrusted framework-owned durable event boundaries. */
export const decodeUnknownEDADurableEvent = (
  input: unknown,
): Effect.Effect<EDADurableEvent, unknown> =>
  Effect.try({
    try: () => decodeUnknownEDADurableEventSync(input),
    catch: (error) => error,
  });

/** Decoded internal facts distinguish framework events from explicitly opaque foreign envelopes. */
export const DecodedDurableEvent = Schema.Union([EDADurableEvent, ForeignDurableEvent]);
export type DecodedDurableEvent = typeof DecodedDurableEvent.Type;

/** Restore the original envelope at persistence and protocol boundaries. */
export const durableEventEnvelope = (
  event: DecodedDurableEvent | DurableEventEnvelope,
): DurableEventEnvelope =>
  "envelope" in event && Schema.is(ForeignDurableEvent)(event) ? event.envelope : event;

/** Decode a durable envelope once at the store boundary, preserving foreign namespaces opaquely. */
export const decodeDurableEventSync = (input: unknown): DecodedDurableEvent => {
  // Each member of the v1 union validates the envelope and its payload together.
  // Select that decoder directly on replay so the trace and identifiers decode only once.
  if (
    typeof input === "object" &&
    input !== null &&
    "namespace" in input &&
    input.namespace === effectDurableAgentNamespace &&
    "schemaVersion" in input &&
    input.schemaVersion === schemaV1 &&
    "payload" in input
  ) {
    return decodeEDADurableEventV1(input);
  }
  const envelope = decodeEnvelope(input);
  if (envelope.namespace === effectDurableAgentNamespace) return decodeFrameworkEnvelope(envelope);
  return { ...envelope, namespace: "__foreign", type: "Foreign", _tag: "Foreign", envelope };
};
