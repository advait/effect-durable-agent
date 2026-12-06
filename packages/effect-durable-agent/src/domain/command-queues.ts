import type {
  ActiveCommandEvidence,
  CommandRecord,
  MessageRecord,
  PendingCommand,
  RunRecord,
} from "./reduced-state";
import type { AwaitingLeaseRecord } from "./run-scheduling";
import type { MessageId, RunId, SequenceNumber, TurnId } from "../types/core";
import type { UserMessageContent } from "../types/commands";

/**
 * A steering message admitted for an active run but not necessarily consumed
 * by a later turn yet.
 */
export interface PendingSteeringMessage {
  /** Durable message identity used by `TurnStarted.inputMessageIds` when consumed. */
  readonly messageId: MessageId;
  /** Command that admitted this steering message. */
  readonly commandId: PendingCommand["commandId"];
  /** Active run this steering message may continue. */
  readonly runId: RunId;
  /** User content to append to the next continuation prompt when selected. */
  readonly content: UserMessageContent;
  /** Sequence where `SteeringMessageQueued` committed; used for one-by-one ordering. */
  readonly queuedSeq: SequenceNumber;
  /** Sequence where a later `TurnStarted` consumed this steering message. */
  readonly consumedSeq?: SequenceNumber;
  /** Turn that consumed this steering message. */
  readonly consumedTurnId?: TurnId;
}

/**
 * Materialized command scheduler view derived from durable `ReducedState`.
 *
 * `pendingCommands` means admitted commands with no `CommandStarted` yet.
 * `queuedCommands` is the FIFO subset that should wait for idle session work
 * (`SubmitMessage{disposition:"queue"}`). `activeControlCommands` is the
 * subset that may affect an active run (`StopTurn`, `steer`, `interrupt`).
 * `steeringByRun` is not a command queue; it is queued steering content already
 * admitted/completed as commands but not yet consumed by a turn.
 */
export interface CommandQueues {
  /** Started command without terminal command evidence, plus active run when known. */
  readonly active?: ActiveCommandEvidence;
  /** Command currently waiting for a run capacity lease (strictly disjoint from queuedCommands and pendingQueue). */
  readonly awaitingLease?: CommandRecord;
  /** All admitted commands that have not yet crossed `CommandStarted`. */
  readonly pendingCommands: ReadonlyArray<PendingCommand>;
  /** FIFO user-message work that waits until no command/run is active. */
  readonly queuedCommands: ReadonlyArray<PendingCommand>;
  /** Stop/steer/interrupt work that can be interpreted while a run is active. */
  readonly activeControlCommands: ReadonlyArray<PendingCommand>;
  /** Unconsumed steering messages grouped by target run and sorted by queued seq. */
  readonly steeringByRun: ReadonlyMap<RunId, ReadonlyArray<PendingSteeringMessage>>;
  /** Admission-time queue messages eligible for separate work. */
  readonly pendingQueue: ReadonlyArray<PendingUserMessage>;
  /** Admission-time steer messages eligible at the next boundary. */
  readonly pendingSteers: ReadonlyArray<PendingUserMessage>;
  /** Queue messages held by an explicit interruption pause. */
  readonly pausedQueue: ReadonlyArray<PendingUserMessage>;
}

export interface PendingUserMessage {
  readonly messageId: MessageId;
  readonly commandId: PendingCommand["commandId"];
  readonly content: UserMessageContent;
  readonly submittedSeq: SequenceNumber;
  readonly effectiveSeq: SequenceNumber;
  readonly disposition: "queue" | "steer";
  readonly targetRunId?: RunId;
  readonly pausedByCommandId?: PendingCommand["commandId"];
}

/** Durable records needed to derive `CommandQueues` without services or refs. */
export interface CommandQueueSource {
  readonly commands: ReadonlyMap<PendingCommand["commandId"], CommandRecord>;
  readonly runs: ReadonlyMap<RunId, RunRecord>;
  readonly messages: ReadonlyMap<MessageId, MessageRecord>;
  readonly awaitingLease?: AwaitingLeaseRecord;
}

/** Empty queue view for `initialReducedState` before any durable events exist. */
export const emptyCommandQueues: CommandQueues = {
  pendingCommands: [],
  queuedCommands: [],
  activeControlCommands: [],
  steeringByRun: new Map(),
  pendingQueue: [],
  pendingSteers: [],
  pausedQueue: [],
};

/**
 * Derive scheduler queues from durable replay state.
 *
 * These queues are cached inside `ReducedState` for clarity and fast scheduler
 * reads, but durable command/message/run records remain the source of truth.
 * Never mutate a queue directly; fold durable events and derive again.
 */
export const deriveCommandQueues = (state: CommandQueueSource): CommandQueues => {
  const awaitingLeaseCommandId = state.awaitingLease?.commandId;
  const awaitingLeaseRecord =
    awaitingLeaseCommandId === undefined ? undefined : state.commands.get(awaitingLeaseCommandId);
  const awaitingLease =
    awaitingLeaseRecord !== undefined && awaitingLeaseRecord.terminal === undefined
      ? awaitingLeaseRecord
      : undefined;
  const awaitingLeaseMessageIds = new Set<MessageId>(
    awaitingLease === undefined
      ? []
      : state.awaitingLease?.work._tag === "Recovery"
        ? state.awaitingLease.work.inputMessageIds
        : awaitingLease.command?._tag === "ResumePendingMessages"
          ? awaitingLease.command.messageIds
          : [],
  );
  const pendingCommands: PendingCommand[] = [];
  let active: ActiveCommandEvidence | undefined;
  for (const record of state.commands.values()) {
    if (isPendingCommandRecord(record)) {
      pendingCommands.push({
        commandId: record.commandId,
        command: record.command,
        admittedSeq: record.admittedSeq,
        ...(record.admissionTrace === undefined ? {} : { admissionTrace: record.admissionTrace }),
      });
    } else if (
      !active &&
      record.startedSeq !== undefined &&
      record.terminal === undefined &&
      record.commandId !== awaitingLease?.commandId
    ) {
      active = { commandId: record.commandId };
      for (const run of state.runs.values()) {
        if (run.terminal === undefined && run.commandIds.includes(record.commandId)) {
          active = { ...active, runId: run.runId };
          break;
        }
      }
    }
  }
  pendingCommands.sort((a, b) => a.admittedSeq - b.admittedSeq);
  const pendingQueue: PendingUserMessage[] = [];
  const pausedQueue: PendingUserMessage[] = [];
  const pendingSteers: PendingUserMessage[] = [];
  const steeringByRun = new Map<RunId, PendingSteeringMessage[]>();
  const pendingMessageByCommandId = new Map<PendingCommand["commandId"], PendingUserMessage>();
  for (const message of state.messages.values()) {
    if (
      (message._tag !== "User" && message._tag !== "Steering") ||
      message.consumedSeq !== undefined ||
      message.cancelledSeq !== undefined
    )
      continue;
    const ownedByAwaitingLease =
      awaitingLease !== undefined &&
      (message.commandId === awaitingLease.commandId ||
        awaitingLeaseMessageIds.has(message.messageId));
    const pending: PendingUserMessage = {
      messageId: message.messageId,
      commandId: message.commandId,
      content: message.content,
      submittedSeq: message.seq,
      effectiveSeq: message.promotedSeq ?? message.seq,
      disposition:
        message.pausedByCommandId !== undefined
          ? "queue"
          : message._tag === "Steering"
            ? "steer"
            : (message.disposition ?? "queue"),
      ...(message._tag === "Steering" ? { targetRunId: message.runId } : {}),
      ...(message.pausedByCommandId === undefined
        ? {}
        : { pausedByCommandId: message.pausedByCommandId }),
    };
    const prior = pendingMessageByCommandId.get(pending.commandId);
    if (prior === undefined || pending.effectiveSeq >= prior.effectiveSeq)
      pendingMessageByCommandId.set(pending.commandId, pending);
    if (pending.disposition === "steer") pendingSteers.push(pending);
    else if (pending.pausedByCommandId !== undefined) pausedQueue.push(pending);
    else if (!ownedByAwaitingLease) pendingQueue.push(pending);
    if (message._tag === "Steering") {
      const item = {
        messageId: message.messageId,
        commandId: message.commandId,
        runId: message.runId,
        content: message.content,
        queuedSeq: message.seq,
        ...(message.consumedTurnId === undefined ? {} : { consumedTurnId: message.consumedTurnId }),
      };
      const group = steeringByRun.get(message.runId);
      if (group) group.push(item);
      else steeringByRun.set(message.runId, [item]);
    }
  }
  const byEffectiveSeq = (left: PendingUserMessage, right: PendingUserMessage) =>
    left.effectiveSeq - right.effectiveSeq;
  for (const group of steeringByRun.values()) group.sort((a, b) => a.queuedSeq - b.queuedSeq);
  return {
    active,
    ...(awaitingLease === undefined ? {} : { awaitingLease }),
    pendingCommands,
    queuedCommands: pendingCommands.filter(
      (command) =>
        command.commandId !== awaitingLease?.commandId &&
        command.command._tag === "SubmitMessage" &&
        (pendingMessageByCommandId.get(command.commandId)?.disposition ??
          command.command.disposition) === "queue",
    ),
    activeControlCommands: pendingCommands.filter(
      (command) =>
        command.commandId !== awaitingLease?.commandId &&
        isActiveControlCommand(command, pendingMessageByCommandId),
    ),
    steeringByRun,
    pendingQueue: pendingQueue.sort(byEffectiveSeq),
    pendingSteers: pendingSteers.sort(byEffectiveSeq),
    pausedQueue: pausedQueue.sort(byEffectiveSeq),
  };
};

const isPendingCommandRecord = (
  record: CommandRecord,
): record is CommandRecord & {
  readonly command: NonNullable<CommandRecord["command"]>;
  readonly admittedSeq: SequenceNumber;
} =>
  record.command !== undefined &&
  record.admittedSeq !== undefined &&
  record.startedSeq === undefined &&
  record.terminal === undefined;

const isActiveControlCommand = (
  command: PendingCommand,
  pendingMessageByCommandId: ReadonlyMap<PendingCommand["commandId"], PendingUserMessage>,
): boolean => {
  switch (command.command._tag) {
    case "StopTurn":
    case "CancelPendingMessage":
    case "PromotePendingMessage":
      return true;
    case "ResumePendingMessages":
      return false;
    case "SubmitMessage":
      return (
        command.command.disposition === "interrupt" ||
        pendingMessageByCommandId.get(command.commandId)?.disposition === "steer" ||
        (pendingMessageByCommandId.get(command.commandId) === undefined &&
          command.command.disposition === "steer")
      );
  }
};
