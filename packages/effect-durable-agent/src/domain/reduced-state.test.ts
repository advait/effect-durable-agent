import * as Effect from "effect/Effect";
import { Atom } from "effect/reactivity";
import { makeEdaTestLayer } from "../testkit/layers";
import { SessionState } from "../services/session-state";
import { sessionAtoms } from "../services/session-atoms";
import { decodeDurableEventSync } from "../types/events/durable";
import { makeRootEDAEventTrace } from "../types/tracing";
import { assert } from "@effect/vitest";
import * as Prompt from "effect/ai/Prompt";
import { describe, expect, it } from "vite-plus/test";

import {
  classifyRecoverableWork,
  decodeReducedStateCheckpoint,
  encodeReducedStateCheckpoint,
  foldReducedState,
  frameworkReducedStateReducerSchemaVersion,
  initialReducedState,
  reduceCommittedEvents,
  reducedStateCheckpointEventSeqs,
} from "./reduced-state";
import { contextProjectionPrompt } from "./message-transcript";
import { runGrantability } from "./run-scheduling";
import { StopTurnCommand, SubmitMessageCommand } from "../types/commands";
import {
  InferenceId,
  CommandId,
  CompactionId,
  ContextVersion,
  EventId,
  MessageId,
  RunId,
  SequenceNumber,
  SessionId,
  SummaryId,
  ToolCallId,
  TurnId,
  durablePosition,
} from "../types/core";
import type { EDADurableEvent } from "../types/events";
import {
  EventNamespace,
  EventType,
  ProviderPartId,
  ToolName,
  UnixEpochMillis,
  effectDurableAgentNamespace,
  schemaV1,
} from "../types/events";
import { makeEDARunTrace } from "../types/tracing";
import { CommittedDurableEvent } from "../services/session-store";

const SESSION_ID = SessionId.make("018f6bd5-2f2a-7b1e-8f1a-1f2e3d4c5b6a");
const COMMAND_ID = CommandId.make("018f6bd5-2f2a-7b1e-8f1b-1f2e3d4c5b6a");
const STOP_COMMAND_ID = CommandId.make("018f6bd5-2f2a-7b1e-8f1c-1f2e3d4c5b6a");
const STEER_COMMAND_ID = CommandId.make("018f6bd5-2f2a-7b1e-8f1f-1f2e3d4c5b6a");
const RUN_ID = "018f6bd5-2f2a-7b1e-9f1a-1f2e3d4c5b6a";
const TURN_ID = TurnId.make("018f6bd5-2f2a-7b1e-af1a-1f2e3d4c5b6a");
const INFERENCE_ID = InferenceId.make("018f6bd5-2f2a-7b1e-bf1a-1f2e3d4c5b6a");
const SECOND_INFERENCE_ID = InferenceId.make("018f6bd5-2f2a-7b1e-bf2a-1f2e3d4c5b6a");
const TOOL_CALL_ID = ToolCallId.make("018f6bd5-2f2a-7b1e-8f1d-1f2e3d4c5b6a");
const MESSAGE_ID = MessageId.make("018f6bd5-2f2a-7b1e-8f1e-1f2e3d4c5b6a");
const STEERING_MESSAGE_ID = MessageId.make("018f6bd5-2f2a-7b1e-8f2e-1f2e3d4c5b6a");

const command = new SubmitMessageCommand({
  commandId: COMMAND_ID,
  disposition: "queue",
  content: [Prompt.textPart({ text: "hello" })],
});

const steerCommand = new SubmitMessageCommand({
  commandId: STEER_COMMAND_ID,
  disposition: "steer",
  content: [Prompt.textPart({ text: "steer" })],
});

const uuid = (n: number): string => `018f6bd5-2f2a-7b1e-8f1a-${n.toString(16).padStart(12, "0")}`;

const committed = (seq: number, type: string, payload: unknown) => {
  const event: EDADurableEvent = {
    namespace: effectDurableAgentNamespace,
    type: EventType.make(type),
    schemaVersion: schemaV1,
    durability: "durable",
    eventId: EventId.make(`018f6bd5-2f2a-7b1e-${(0x9000 + seq).toString(16)}-1f2e3d4c5b6a`),
    sessionId: SESSION_ID,
    createdAtMs: UnixEpochMillis.make(1_715_000_000_000 + seq),
    payload:
      type === "RunStarted" && typeof payload === "object" && payload !== null
        ? { trace: makeEDARunTrace(), ...payload }
        : payload,
    trace: makeRootEDAEventTrace(),
  } as EDADurableEvent;

  return CommittedDurableEvent.make({
    position: durablePosition(SequenceNumber.make(seq)),
    event,
  });
};

const activeInferenceEvents = () => [
  committed(1, "CommandAdmitted", { command }),
  committed(2, "CommandStarted", { commandId: COMMAND_ID }),
  committed(3, "UserMessageCommitted", {
    commandId: COMMAND_ID,
    messageId: MESSAGE_ID,
    content: command.content,
  }),
  committed(4, "RunStarted", {
    runId: RUN_ID,
    commandIds: [COMMAND_ID],
    modelSelection: { provider: "test", modelId: "test-model" },
    trace: makeEDARunTrace(),
  }),
  committed(5, "TurnStarted", { runId: RUN_ID, turnId: TURN_ID }),
  committed(6, "InferenceStarted", { runId: RUN_ID, turnId: TURN_ID, inferenceId: INFERENCE_ID }),
  committed(7, "ToolCallCreated", {
    runId: RUN_ID,
    turnId: TURN_ID,
    inferenceId: INFERENCE_ID,
    toolCallId: TOOL_CALL_ID,
    promptPart: Prompt.toolCallPart({
      id: ProviderPartId.make("tool-1"),
      name: ToolName.make("noop"),
      params: {},
      providerExecuted: false,
    }),
  }),
  committed(8, "ToolCallStarted", { toolCallId: TOOL_CALL_ID }),
];

describe("reduced-state", () => {
  it("shares untouched maps and queue references across incremental folds", () => {
    const entries = activeInferenceEvents();
    const previous = reduceCommittedEvents(entries.slice(0, 6));
    const tool = foldReducedState(previous, entries.slice(6));
    expect(tool.toolCalls).not.toBe(previous.toolCalls);
    for (const key of [
      "commands",
      "messages",
      "runs",
      "turns",
      "inferences",
      "compactions",
      "stopRequests",
      "recoveryContinuations",
      "commandQueues",
    ] as const)
      expect(tool[key]).toBe(previous[key]);
    const app = foldReducedState(tool, [
      {
        position: durablePosition(SequenceNumber.make(9)),
        event: decodeDurableEventSync({
          ...committed(9, "CommandStarted", { commandId: COMMAND_ID }).event,
          namespace: "app",
          type: "Changed",
        }),
      },
    ]);
    expect(app.toolCalls).toBe(tool.toolCalls);
    expect(app.commandQueues).toBe(tool.commandQueues);
    expect(previous.toolCalls.size).toBe(0);
  });

  it.each([false, true])(
    "keeps active lifecycle records across context rebase while pruning completed history (v9 checkpoint %s)",
    async (checkpointed) => {
      const COMPLETED_COMMAND_ID = CommandId.make(uuid(0xa101));
      const COMPLETED_RUN_ID = RunId.make(uuid(0xa102));
      const completedCommand = new SubmitMessageCommand({
        commandId: COMPLETED_COMMAND_ID,
        disposition: "queue",
        content: [Prompt.textPart({ text: "finished" })],
      });
      const prefix = [
        committed(1, "CommandAdmitted", { command: completedCommand }),
        committed(2, "CommandStarted", { commandId: COMPLETED_COMMAND_ID }),
        committed(3, "RunStarted", {
          runId: COMPLETED_RUN_ID,
          commandIds: [COMPLETED_COMMAND_ID],
          modelSelection: { provider: "test", modelId: "test-model" },
        }),
        committed(4, "RunCompleted", { runId: COMPLETED_RUN_ID }),
        committed(5, "CommandCompleted", { commandId: COMPLETED_COMMAND_ID }),
        committed(6, "CommandAdmitted", { command }),
        committed(7, "CommandStarted", { commandId: COMMAND_ID }),
        committed(8, "RunStarted", {
          runId: RUN_ID,
          commandIds: [COMMAND_ID],
          modelSelection: { provider: "test", modelId: "test-model" },
        }),
        committed(9, "ContextRebased", {
          compactionId: CompactionId.make(uuid(1)),
          summaryId: SummaryId.make(uuid(2)),
          contextVersion: ContextVersion.make(1),
          retainedFromContextSeq: SequenceNumber.make(9),
        }),
      ];
      const layer = makeEdaTestLayer({
        sessionId: SESSION_ID,
        seedEvents: prefix.map((entry) => entry.event),
        wrapStore: (store) => ({
          ...store,
          loadReducerCheckpoint: (name) =>
            checkpointed
              ? Effect.succeed({
                  name,
                  schemaVersion: frameworkReducedStateReducerSchemaVersion,
                  throughSeq: SequenceNumber.make(9),
                  payload: encodeReducedStateCheckpoint(reduceCommittedEvents(prefix)),
                  updatedAtMs: 1,
                })
              : store.loadReducerCheckpoint(name),
        }),
      });
      await Effect.runPromise(
        Effect.gen(function* () {
          const session = yield* SessionState;
          const legacy = yield* session.snapshot();
          expect(legacy.commands.has(COMPLETED_COMMAND_ID)).toBe(false);
          expect(legacy.runs.has(COMPLETED_RUN_ID)).toBe(false);
          expect(legacy.commands.has(COMMAND_ID)).toBe(true);
          expect(legacy.runs.has(RUN_ID)).toBe(true);
          const lifecycle = session.registry.get(sessionAtoms.activeLifecycle);
          expect(lifecycle.commands.has(COMPLETED_COMMAND_ID)).toBe(false);
          expect(lifecycle.runs.has(COMPLETED_RUN_ID)).toBe(false);
          expect(lifecycle.commands.get(COMMAND_ID)?.terminal).toBeUndefined();
          expect(lifecycle.runs.get(RUN_ID)?.terminal).toBeUndefined();
        }).pipe(Effect.provide(layer)),
      );
    },
  );

  it.each([false, true])(
    "retains budgets through rebase and replay and deduplicates toolCallId (v9 checkpoint %s)",
    async (withCheckpoint) => {
      const PRE_REBASE_REJECT_TURN = TurnId.make(uuid(0xa201));
      const reject = (n: number, turnId: TurnId = TURN_ID) =>
        committed(n, "ToolCallRejected", {
          runId: RUN_ID,
          turnId,
          inferenceId: INFERENCE_ID,
          toolCallId: ToolCallId.make(uuid(n)),
          promptPart: Prompt.toolResultPart({
            id: "r" + n,
            name: "oops",
            isFailure: true,
            providerExecuted: false,
            result: { message: "invalid", reason: "invalid-params", modelFeedback: "try again" },
          }),
        });
      const prefix = [
        ...activeInferenceEvents(),
        committed(9, "ToolCallCompleted", {
          toolCallId: TOOL_CALL_ID,
          promptPart: Prompt.toolResultPart({
            id: "tool-1",
            name: "noop",
            isFailure: false,
            providerExecuted: false,
            result: {},
          }),
        }),
        reject(10, PRE_REBASE_REJECT_TURN),
        committed(11, "ContextRebased", {
          compactionId: CompactionId.make(uuid(1)),
          summaryId: SummaryId.make(uuid(2)),
          contextVersion: ContextVersion.make(1),
          retainedFromContextSeq: SequenceNumber.make(11),
        }),
      ];
      // Duplicate creation of the same toolCallId must not inflate the run's budget.
      const duplicateCreate = committed(12, "ToolCallCreated", {
        runId: RUN_ID,
        turnId: TURN_ID,
        inferenceId: INFERENCE_ID,
        toolCallId: TOOL_CALL_ID,
        promptPart: Prompt.toolCallPart({
          id: "tool-1-dup",
          name: "noop",
          params: {},
          providerExecuted: false,
        }),
      });
      const layer = makeEdaTestLayer({
        sessionId: SESSION_ID,
        seedEvents: [...prefix, duplicateCreate, reject(13), reject(14)].map((e) => e.event),
        wrapStore: (store) => ({
          ...store,
          loadReducerCheckpoint: (name) =>
            withCheckpoint
              ? Effect.succeed({
                  name,
                  schemaVersion: frameworkReducedStateReducerSchemaVersion,
                  throughSeq: SequenceNumber.make(11),
                  payload: encodeReducedStateCheckpoint(reduceCommittedEvents(prefix)),
                  updatedAtMs: 1,
                })
              : store.loadReducerCheckpoint(name),
        }),
      });
      await Effect.runPromise(
        Effect.gen(function* () {
          const session = yield* SessionState;
          expect(reduceCommittedEvents(prefix).toolCalls.has(TOOL_CALL_ID)).toBe(false);
          const budgets = session.registry.get(sessionAtoms.runBudgets);
          expect(budgets.get(RunId.make(RUN_ID))).toEqual({
            createdToolCallIds: new Set([TOOL_CALL_ID]),
            toolCalls: 1,
            rejectedTurnIds: new Set([PRE_REBASE_REJECT_TURN, TURN_ID]),
            createdToolTurnIds: new Set([TURN_ID]),
            rejectionOnlyTurnIds: new Set([PRE_REBASE_REJECT_TURN]),
            consecutiveRejectionOnlyTurns: 0,
          });
          yield* session.appendDurable(
            committed(15, "RunInterrupted", { runId: RUN_ID, reason: "stop" }).event,
          );
          expect(session.registry.get(sessionAtoms.runBudgets).size).toBe(0);
          expect(budgets.size).toBe(1);
        }).pipe(Effect.provide(layer)),
      );
    },
  );

  it("exposes read-only sessionAtoms handles that cannot be written externally", () => {
    for (const handle of Object.values(sessionAtoms)) {
      expect(Atom.isWritable(handle)).toBe(false);
    }
  });

  it("uses the current checkpoint schema version", () => {
    assert.strictEqual(frameworkReducedStateReducerSchemaVersion, 10);
  });

  it("folds and checkpoint-hydrates imported assistant context", () => {
    const importedMessageId = MessageId.make(uuid(0xd001));
    const imported = committed(1, "AssistantMessageImported", {
      inferenceId: INFERENCE_ID,
      messageId: importedMessageId,
      promptParts: [Prompt.textPart({ text: "Earlier Gia response" })],
      runId: RUN_ID,
      turnId: TURN_ID,
    });

    const state = reduceCommittedEvents([imported]);
    const hydrated = decodeReducedStateCheckpoint(encodeReducedStateCheckpoint(state), [imported]);

    expect(hydrated.messages.get(importedMessageId)).toMatchObject({
      _tag: "Assistant",
      content: { text: "Earlier Gia response" },
      imported: true,
    });
  });

  it("omits terminal fields from active lifecycle records", () => {
    const state = reduceCommittedEvents(activeInferenceEvents().slice(0, 6));
    const run = state.runs.get(RunId.make(RUN_ID));
    const turn = state.turns.get(TURN_ID);
    const inference = state.inferences.get(INFERENCE_ID);

    expect(Object.hasOwn(run ?? {}, "terminal")).toBe(false);
    expect(Object.hasOwn(turn ?? {}, "terminal")).toBe(false);
    expect(Object.hasOwn(inference ?? {}, "terminal")).toBe(false);
  });

  it("roundtrips recovery continuations through framework checkpoints", () => {
    const replacementRunId = RunId.make(uuid(0xe001));
    const events = [
      committed(1, "RunStarted", {
        runId: RUN_ID,
        commandIds: [COMMAND_ID],
        modelSelection: { provider: "test", modelId: "test-model" },
      }),
      committed(2, "RunFailed", { runId: RUN_ID, error: { message: "interrupted" } }),
      committed(3, "RunStarted", {
        runId: replacementRunId,
        commandIds: [COMMAND_ID],
        modelSelection: { provider: "test", modelId: "test-model" },
      }),
      committed(4, "RecoveryCompleted", {
        trigger: "runtime-restart",
        continuation: {
          commandId: COMMAND_ID,
          interruptedRunId: RUN_ID,
          replacementRunId,
        },
      }),
    ];
    const state = reduceCommittedEvents(events);

    const decoded = decodeReducedStateCheckpoint(encodeReducedStateCheckpoint(state), events);

    expect(Array.from(decoded.recoveryContinuations.entries())).toEqual([
      [
        replacementRunId,
        {
          commandId: COMMAND_ID,
          interruptedRunId: RUN_ID,
          replacementRunId,
          seq: SequenceNumber.make(4),
        },
      ],
    ]);
  });

  it("decodes legacy framework checkpoints without recovery continuations", () => {
    const { recoveryContinuations: _recoveryContinuations, ...legacyCheckpoint } =
      encodeReducedStateCheckpoint(initialReducedState);

    const decoded = decodeReducedStateCheckpoint(legacyCheckpoint, []);

    expect(decoded.recoveryContinuations.size).toBe(0);
  });

  it("prunes a recovery continuation after context rebase removes its replacement run", () => {
    const replacementRunId = RunId.make(uuid(0xe002));
    const compactionId = CompactionId.make(uuid(0xe003));
    const summaryId = SummaryId.make(uuid(0xe004));
    const state = reduceCommittedEvents([
      committed(1, "RunStarted", {
        runId: RUN_ID,
        commandIds: [COMMAND_ID],
        modelSelection: { provider: "test", modelId: "test-model" },
      }),
      committed(2, "RunFailed", { runId: RUN_ID, error: { message: "interrupted" } }),
      committed(3, "RunStarted", {
        runId: replacementRunId,
        commandIds: [COMMAND_ID],
        modelSelection: { provider: "test", modelId: "test-model" },
      }),
      committed(4, "RecoveryCompleted", {
        trigger: "runtime-restart",
        continuation: {
          commandId: COMMAND_ID,
          interruptedRunId: RUN_ID,
          replacementRunId,
        },
      }),
      committed(5, "RunCompleted", { runId: replacementRunId }),
      committed(6, "SummaryCreated", {
        compactionId,
        summaryId,
        sourceFromSeq: SequenceNumber.make(1),
        sourceToSeq: SequenceNumber.make(5),
        summary: { summaryId, text: "summary" },
      }),
      committed(7, "ContextRebased", {
        compactionId,
        summaryId,
        contextVersion: ContextVersion.make(1),
        retainedFromContextSeq: SequenceNumber.make(6),
      }),
    ]);

    expect(state.runs.has(replacementRunId)).toBe(false);
    expect(state.recoveryContinuations.size).toBe(0);
  });

  it("folds one pending message through promotion, pause, and multi-message consumption", () => {
    const secondMessageId = MessageId.make("018f6bd5-2f2a-7b1e-8f3e-1f2e3d4c5b6a");
    const state = reduceCommittedEvents([
      committed(1, "UserMessageSubmitted", {
        commandId: COMMAND_ID,
        messageId: MESSAGE_ID,
        disposition: "queue",
        content: command.content,
      }),
      committed(2, "UserMessageSubmitted", {
        commandId: STEER_COMMAND_ID,
        messageId: secondMessageId,
        disposition: "steer",
        content: steerCommand.content,
      }),
      committed(3, "UserMessagePromoted", {
        commandId: STOP_COMMAND_ID,
        from: "queue",
        messageId: MESSAGE_ID,
        to: "steer",
      }),
      committed(4, "TurnStarted", {
        runId: RUN_ID,
        turnId: TURN_ID,
        inputMessageIds: [MESSAGE_ID, secondMessageId],
      }),
    ]);

    expect(state.commandQueues.pendingQueue).toEqual([]);
    expect(state.commandQueues.pendingSteers).toEqual([]);
    expect(state.messages.get(MESSAGE_ID)).toMatchObject({
      requestedDisposition: "queue",
      disposition: "steer",
      promotedSeq: 3,
      consumedSeq: 4,
      consumedTurnId: TURN_ID,
    });
    expect(Object.hasOwn(state.messages.get(MESSAGE_ID) ?? {}, "pausedSeq")).toBe(false);
    expect(Object.hasOwn(state.messages.get(MESSAGE_ID) ?? {}, "pausedByCommandId")).toBe(false);
    expect(state.messages.get(secondMessageId)).toMatchObject({ consumedSeq: 4 });
  });

  it("derives paused queue members and removes cancelled members", () => {
    const paused = reduceCommittedEvents([
      committed(1, "UserMessageSubmitted", {
        commandId: STEER_COMMAND_ID,
        messageId: STEERING_MESSAGE_ID,
        disposition: "steer",
        content: steerCommand.content,
      }),
      committed(2, "MessageQueuePaused", {
        stopCommandId: STOP_COMMAND_ID,
        runId: RUN_ID,
        messageIds: [STEERING_MESSAGE_ID],
        reason: "user-interrupted",
      }),
    ]);
    expect(paused.commandQueues.pausedQueue).toEqual([
      expect.objectContaining({ messageId: STEERING_MESSAGE_ID, disposition: "queue" }),
    ]);

    const cancelled = foldReducedState(paused, [
      committed(3, "UserMessageCancelled", {
        commandId: STOP_COMMAND_ID,
        messageId: STEERING_MESSAGE_ID,
        reason: "user-cancel",
      }),
    ]);
    expect(cancelled.commandQueues.pausedQueue).toEqual([]);
    expect(cancelled.messages.get(STEERING_MESSAGE_ID)).toMatchObject({ cancelledSeq: 3 });
  });

  it("applies current pause, promotion, and cancellation facts to legacy steers", () => {
    const paused = reduceCommittedEvents([
      committed(1, "SteeringMessageQueued", {
        commandId: STEER_COMMAND_ID,
        messageId: STEERING_MESSAGE_ID,
        runId: RUN_ID,
        content: steerCommand.content,
      }),
      committed(2, "PendingMessagesPaused", {
        interruptionCommandId: STOP_COMMAND_ID,
        runId: RUN_ID,
        messageIds: [STEERING_MESSAGE_ID],
        reason: "user-interrupted",
      }),
    ]);
    expect(paused.commandQueues.pausedQueue).toEqual([
      expect.objectContaining({ messageId: STEERING_MESSAGE_ID, disposition: "queue" }),
    ]);

    const promoted = foldReducedState(paused, [
      committed(3, "UserMessagePromoted", {
        commandId: STOP_COMMAND_ID,
        from: "queue",
        messageId: STEERING_MESSAGE_ID,
        to: "steer",
      }),
    ]);
    expect(promoted.commandQueues.pendingSteers).toEqual([
      expect.objectContaining({ messageId: STEERING_MESSAGE_ID, effectiveSeq: 3 }),
    ]);

    const cancelled = foldReducedState(paused, [
      committed(3, "UserMessageCancelled", {
        commandId: STOP_COMMAND_ID,
        messageId: STEERING_MESSAGE_ID,
        reason: "user-cancel",
      }),
    ]);
    expect(cancelled.commandQueues.pausedQueue).toEqual([]);
    expect(cancelled.messages.get(STEERING_MESSAGE_ID)).toMatchObject({
      cancelledByCommandId: STOP_COMMAND_ID,
      cancelledSeq: 3,
    });
  });

  it("hydrates command records from checkpoint event pointers", () => {
    const event = committed(1, "CommandAdmitted", {
      command: new SubmitMessageCommand({
        commandId: COMMAND_ID,
        content: [Prompt.textPart({ text: "checkpoint replay" })],
        disposition: "queue",
        idempotencyKey: "checkpoint-command",
      }),
    });
    const source = reduceCommittedEvents([event]);
    const state = decodeReducedStateCheckpoint(encodeReducedStateCheckpoint(source), [event]);

    const decoded = state.commands.get(COMMAND_ID)?.command;
    expect(decoded).toBeInstanceOf(SubmitMessageCommand);
    expect(decoded).toMatchObject({
      _tag: "SubmitMessage",
      commandId: COMMAND_ID,
      content: [expect.objectContaining({ text: "checkpoint replay" })],
      disposition: "queue",
      idempotencyKey: "checkpoint-command",
    });
    expect(state.commandQueues.pendingCommands[0]?.command).toBe(decoded);
  });

  it("materializes command queues from pending command and steering state", () => {
    const state = reduceCommittedEvents([
      committed(1, "CommandAdmitted", { command }),
      committed(2, "CommandAdmitted", { command: steerCommand }),
      committed(3, "CommandAdmitted", {
        command: new StopTurnCommand({ commandId: STOP_COMMAND_ID }),
      }),
      committed(4, "SteeringMessageQueued", {
        commandId: STEER_COMMAND_ID,
        messageId: STEERING_MESSAGE_ID,
        runId: RUN_ID,
        content: steerCommand.content,
      }),
    ]);

    expect(state.commandQueues.pendingCommands.map((entry) => entry.commandId)).toEqual([
      COMMAND_ID,
      STEER_COMMAND_ID,
      STOP_COMMAND_ID,
    ]);
    expect(state.commandQueues.queuedCommands.map((entry) => entry.commandId)).toEqual([
      COMMAND_ID,
    ]);
    expect(state.commandQueues.activeControlCommands.map((entry) => entry.commandId)).toEqual([
      STEER_COMMAND_ID,
      STOP_COMMAND_ID,
    ]);
    expect(state.commandQueues.steeringByRun.get(RUN_ID)?.map((entry) => entry.messageId)).toEqual([
      STEERING_MESSAGE_ID,
    ]);
  });

  it("removes steering from CommandQueues when a turn consumes it", () => {
    const state = reduceCommittedEvents([
      committed(1, "SteeringMessageQueued", {
        commandId: STEER_COMMAND_ID,
        messageId: STEERING_MESSAGE_ID,
        runId: RUN_ID,
        content: steerCommand.content,
      }),
      committed(2, "TurnStarted", {
        runId: RUN_ID,
        turnId: TURN_ID,
        inputMessageIds: [STEERING_MESSAGE_ID],
      }),
    ]);
    const steering = state.messages.get(STEERING_MESSAGE_ID);

    expect(state.commandQueues.steeringByRun.get(RUN_ID)).toBeUndefined();
    expect(steering).toMatchObject({
      _tag: "Steering",
      consumedSeq: SequenceNumber.make(2),
      consumedTurnId: TURN_ID,
    });
  });

  it("skips foreign namespace events while retaining the durable watermark", () => {
    const foreign = {
      position: durablePosition(SequenceNumber.make(2)),
      event: {
        namespace: EventNamespace.make("foreign-system"),
        type: EventType.make("CommandAdmitted"),
        schemaVersion: schemaV1,
        durability: "durable",
        eventId: EventId.make("018f6bd5-2f2a-7b1e-9ff2-1f2e3d4c5b6a"),
        sessionId: SESSION_ID,
        createdAtMs: UnixEpochMillis.make(1_715_000_000_002),
        payload: { ignored: true },
      } as EDADurableEvent,
    } as CommittedDurableEvent;

    const state = reduceCommittedEvents([committed(1, "CommandAdmitted", { command }), foreign]);

    expect(state.lastSeq).toBe(SequenceNumber.make(2));
    expect(state.commands.get(COMMAND_ID)).toMatchObject({ admittedSeq: SequenceNumber.make(1) });
    expect(state.commandQueues.pendingCommands.map((entry) => entry.commandId)).toEqual([
      COMMAND_ID,
    ]);
  });

  it("aggregates token consumption from completed model inferences", () => {
    const state = reduceCommittedEvents([
      ...activeInferenceEvents(),
      committed(9, "InferenceCompleted", {
        runId: RUN_ID,
        turnId: TURN_ID,
        inferenceId: INFERENCE_ID,
        usage: {
          inputTokens: 10,
          cachedInputTokens: 4,
          outputTokens: 5,
          textTokens: 3,
          reasoningTokens: 2,
        },
      }),
      committed(10, "InferenceStarted", {
        runId: RUN_ID,
        turnId: TURN_ID,
        inferenceId: SECOND_INFERENCE_ID,
      }),
      committed(11, "InferenceCompleted", {
        runId: RUN_ID,
        turnId: TURN_ID,
        inferenceId: SECOND_INFERENCE_ID,
        usage: {
          inputTokens: 20,
          cachedInputTokens: 3,
          outputTokens: 7,
          textTokens: 6,
          reasoningTokens: 1,
        },
      }),
      committed(12, "TurnCompleted", {
        runId: RUN_ID,
        turnId: TURN_ID,
        usage: {
          inputTokens: 20,
          cachedInputTokens: 3,
          outputTokens: 7,
        },
      }),
    ]);

    expect(state.tokenConsumption.byModel).toEqual([
      {
        provider: "test",
        modelId: "test-model",
        usage: {
          inputTokens: 30,
          cachedInputTokens: 7,
          cacheWriteInputTokens: 0,
          outputTokens: 12,
          textTokens: 9,
          reasoningTokens: 3,
        },
      },
    ]);
    expect(state.inferences.get(INFERENCE_ID)?.terminal).toMatchObject({
      _tag: "Completed",
      usage: { cachedInputTokens: 4 },
    });
    expect(state.turns.get(TURN_ID)?.terminal).toMatchObject({
      _tag: "Completed",
      usage: { inputTokens: 20, outputTokens: 7 },
    });
  });

  it("preserves token consumption in framework checkpoints", () => {
    const events = [
      ...activeInferenceEvents(),
      committed(9, "InferenceCompleted", {
        runId: RUN_ID,
        turnId: TURN_ID,
        inferenceId: INFERENCE_ID,
        usage: { inputTokens: 8, outputTokens: 4, cachedInputTokens: 2 },
      }),
    ];
    const state = reduceCommittedEvents(events);

    const decoded = decodeReducedStateCheckpoint(encodeReducedStateCheckpoint(state), events);

    expect(decoded.tokenConsumption).toEqual(state.tokenConsumption);
    expect(decoded.inferences.get(INFERENCE_ID)?.terminal).toMatchObject({
      _tag: "Completed",
      usage: { inputTokens: 8, outputTokens: 4, cachedInputTokens: 2 },
    });
  });

  it("preserves initial selection and attributes calls to their immutable run selections", () => {
    const selected = {
      provider: "openai",
      modelId: "model-a",
      settings: { thinkingLevel: "high" },
    };
    const other = { provider: "openai", modelId: "model-b", settings: { thinkingLevel: "low" } };
    const events = [
      committed(1, "SessionConfigured", { modelSelection: selected }),
      committed(2, "RunStarted", {
        runId: RUN_ID,
        commandIds: [],
        modelSelection: selected,
        trace: makeEDARunTrace(),
      }),
      committed(3, "InferenceStarted", {
        runId: RUN_ID,
        turnId: TURN_ID,
        inferenceId: INFERENCE_ID,
      }),
      committed(4, "InferenceCompleted", {
        runId: RUN_ID,
        turnId: TURN_ID,
        inferenceId: INFERENCE_ID,
        usage: {
          inputTokens: 100,
          cachedInputTokens: 10,
          cacheWriteInputTokens: 5,
          outputTokens: 20,
        },
      }),
      committed(5, "RunStarted", {
        runId: uuid(99),
        commandIds: [],
        modelSelection: other,
        trace: makeEDARunTrace(),
      }),
      committed(6, "InferenceStarted", {
        runId: uuid(99),
        turnId: TURN_ID,
        inferenceId: SECOND_INFERENCE_ID,
      }),
      committed(7, "InferenceCompleted", {
        runId: uuid(99),
        turnId: TURN_ID,
        inferenceId: SECOND_INFERENCE_ID,
        usage: { inputTokens: 50, outputTokens: 10 },
      }),
      committed(8, "CompactionCompleted", {
        compactionId: uuid(100),
        modelSelection: other,
        usage: { inputTokens: 30, outputTokens: 4 },
      }),
      committed(9, "SessionConfigured", { modelSelection: other }),
    ];
    const state = reduceCommittedEvents(events);
    expect(state.modelSelection).toEqual(selected);
    expect(state.tokenConsumption.byModel).toMatchObject([
      {
        modelId: "model-a",
        usage: { inputTokens: 100, cacheWriteInputTokens: 5, outputTokens: 20 },
      },
      { modelId: "model-b", usage: { inputTokens: 80, outputTokens: 14 } },
    ]);
    const restored = decodeReducedStateCheckpoint(encodeReducedStateCheckpoint(state), events);
    expect(restored.modelSelection).toEqual(selected);
    expect(restored.tokenConsumption).toEqual(state.tokenConsumption);
    expect(restored.runs.get(RunId.make(uuid(99)))?.modelSelection).toEqual(other);
  });

  it("roundtrips heavyweight checkpoint fields through event pointers", () => {
    const heavy = "x".repeat(10_000);
    const events = [
      committed(1, "CommandAdmitted", {
        command: new SubmitMessageCommand({
          commandId: COMMAND_ID,
          disposition: "queue",
          content: [Prompt.textPart({ text: heavy })],
        }),
      }),
      committed(2, "UserMessageCommitted", {
        commandId: COMMAND_ID,
        messageId: MESSAGE_ID,
        content: [Prompt.textPart({ text: heavy })],
      }),
      committed(3, "ToolCallCreated", {
        runId: RUN_ID,
        turnId: TURN_ID,
        inferenceId: INFERENCE_ID,
        toolCallId: TOOL_CALL_ID,
        promptPart: Prompt.toolCallPart({
          id: ProviderPartId.make("tool-1"),
          name: ToolName.make("noop"),
          params: { heavy },
          providerExecuted: false,
        }),
      }),
      committed(4, "ToolCallStarted", { toolCallId: TOOL_CALL_ID }),
      committed(5, "ToolCallCompleted", {
        toolCallId: TOOL_CALL_ID,
        promptPart: Prompt.toolResultPart({
          id: ProviderPartId.make("tool-1"),
          name: ToolName.make("noop"),
          isFailure: false,
          providerExecuted: false,
          result: { heavy },
        }),
      }),
    ];
    const state = reduceCommittedEvents(events);
    const payload = encodeReducedStateCheckpoint(state);
    const encoded = JSON.stringify(payload);
    const decoded = decodeReducedStateCheckpoint(payload, events);

    expect(reducedStateCheckpointEventSeqs(payload)).toEqual([
      SequenceNumber.make(1),
      SequenceNumber.make(2),
      SequenceNumber.make(3),
      SequenceNumber.make(5),
    ]);
    expect(encoded).not.toContain(heavy);
    expect(encoded.length).toBeLessThan(5_000);
    expect(decoded.commands.get(COMMAND_ID)?.command).toMatchObject({
      content: [expect.objectContaining({ text: heavy })],
    });
    expect(decoded.messages.get(MESSAGE_ID)).toMatchObject({
      content: [expect.objectContaining({ text: heavy })],
    });
    expect(decoded.toolCalls.get(TOOL_CALL_ID)?.decision).toMatchObject({
      params: { heavy },
    });
    expect(decoded.toolCalls.get(TOOL_CALL_ID)?.terminal).toMatchObject({
      result: { heavy },
    });
  });

  it("folds wall-clock duration metadata for run, turn, inference, and tool lifecycles", () => {
    const events = [
      ...activeInferenceEvents(),
      committed(11, "ToolCallCompleted", {
        toolCallId: TOOL_CALL_ID,
        promptPart: Prompt.toolResultPart({
          id: ProviderPartId.make("tool-1"),
          name: ToolName.make("noop"),
          isFailure: false,
          providerExecuted: false,
          result: { ok: true },
        }),
      }),
      committed(12, "InferenceCompleted", {
        runId: RUN_ID,
        turnId: TURN_ID,
        inferenceId: INFERENCE_ID,
      }),
      committed(13, "TurnCompleted", { runId: RUN_ID, turnId: TURN_ID }),
      committed(14, "RunCompleted", { runId: RUN_ID }),
    ];

    const state = reduceCommittedEvents(events);
    const decoded = decodeReducedStateCheckpoint(encodeReducedStateCheckpoint(state), events);

    expect(state.runs.get(RUN_ID)).toMatchObject({
      durationMs: 10,
      startedAtMs: 1_715_000_000_004,
      terminalAtMs: 1_715_000_000_014,
    });
    expect(state.turns.get(TURN_ID)).toMatchObject({
      durationMs: 8,
      startedAtMs: 1_715_000_000_005,
      terminalAtMs: 1_715_000_000_013,
    });
    expect(state.inferences.get(INFERENCE_ID)).toMatchObject({
      durationMs: 6,
      startedAtMs: 1_715_000_000_006,
      terminalAtMs: 1_715_000_000_012,
    });
    expect(state.toolCalls.get(TOOL_CALL_ID)).toMatchObject({
      durationMs: 3,
      startedAtMs: 1_715_000_000_008,
      terminalAtMs: 1_715_000_000_011,
    });
    expect(decoded.runs.get(RUN_ID)?.durationMs).toBe(10);
    expect(decoded.turns.get(TURN_ID)?.durationMs).toBe(8);
    expect(decoded.inferences.get(INFERENCE_ID)?.durationMs).toBe(6);
    expect(decoded.toolCalls.get(TOOL_CALL_ID)?.durationMs).toBe(3);
  });

  it("classifies unfinished command/run/turn/inference/tool lifecycles", () => {
    const state = reduceCommittedEvents(activeInferenceEvents());
    const recoverable = classifyRecoverableWork(state);

    expect(state.lastSeq).toBe(SequenceNumber.make(8));
    expect(state.commands.get(COMMAND_ID)).toMatchObject({ startedSeq: SequenceNumber.make(2) });
    expect(state.messages.get(MESSAGE_ID)).toMatchObject({
      _tag: "User",
      commandId: COMMAND_ID,
      content: command.content,
    });
    expect(recoverable.activeCommands.map((entry) => entry.commandId)).toEqual([COMMAND_ID]);
    expect(recoverable.activeRuns.map((entry) => entry.runId)).toEqual([RUN_ID]);
    expect(recoverable.activeTurns.map((entry) => entry.turnId)).toEqual([TURN_ID]);
    expect(recoverable.activeInferences.map((entry) => entry.inferenceId)).toEqual([INFERENCE_ID]);
    expect(recoverable.openToolCalls.map((entry) => entry.toolCallId)).toEqual([TOOL_CALL_ID]);
    expect(recoverable.runningToolCalls.map((entry) => entry.toolCallId)).toEqual([TOOL_CALL_ID]);
  });

  it("clears recoverable work after interruption terminals and stop application", () => {
    const state = reduceCommittedEvents([
      ...activeInferenceEvents(),
      committed(9, "CommandAdmitted", {
        command: new StopTurnCommand({ commandId: STOP_COMMAND_ID }),
      }),
      committed(10, "CommandStarted", { commandId: STOP_COMMAND_ID }),
      committed(11, "StopTurnRequested", {
        commandId: STOP_COMMAND_ID,
        runId: RUN_ID,
        turnId: TURN_ID,
      }),
      committed(12, "ToolCallFailed", {
        toolCallId: TOOL_CALL_ID,
        error: { message: "turn stopped" },
        promptPart: Prompt.toolResultPart({
          id: ProviderPartId.make("tool-1"),
          name: ToolName.make("noop"),
          isFailure: true,
          providerExecuted: false,
          result: { message: "turn stopped" },
        }),
      }),
      committed(13, "InferenceFailed", {
        runId: RUN_ID,
        turnId: TURN_ID,
        inferenceId: INFERENCE_ID,
        error: { message: "inference interrupted" },
      }),
      committed(14, "TurnStopped", { runId: RUN_ID, turnId: TURN_ID, reason: "interrupted" }),
      committed(15, "RunInterrupted", { runId: RUN_ID, reason: "interrupted" }),
      committed(16, "CommandCancelled", { commandId: COMMAND_ID, reason: "interrupted" }),
      committed(17, "StopTurnApplied", {
        commandId: STOP_COMMAND_ID,
        runId: RUN_ID,
        turnId: TURN_ID,
        inferenceId: INFERENCE_ID,
      }),
      committed(18, "CommandCompleted", { commandId: STOP_COMMAND_ID }),
    ]);
    const recoverable = classifyRecoverableWork(state);

    expect(recoverable).toMatchObject({
      activeCommands: [],
      activeRuns: [],
      activeTurns: [],
      activeInferences: [],
      openToolCalls: [],
      runningToolCalls: [],
      pendingStopRequests: [],
    });
    expect(state.stopRequests.get(STOP_COMMAND_ID)).toMatchObject({
      requestedSeq: SequenceNumber.make(11),
      appliedSeq: SequenceNumber.make(17),
      appliedInferenceId: INFERENCE_ID,
    });
  });

  it("treats rejected tool decisions as closed model feedback, not recoverable tool work", () => {
    const state = reduceCommittedEvents([
      ...activeInferenceEvents().slice(0, 6),
      committed(7, "ToolCallRejected", {
        runId: RUN_ID,
        turnId: TURN_ID,
        inferenceId: INFERENCE_ID,
        toolCallId: TOOL_CALL_ID,
        promptPart: Prompt.toolResultPart({
          id: ProviderPartId.make("tool-1"),
          name: ToolName.make("noop"),
          isFailure: true,
          providerExecuted: false,
          result: {
            message: "Expected params",
            reason: "invalid-params",
            modelFeedback: "Tool noop arguments were invalid: Expected params",
          },
        }),
      }),
    ]);
    const recoverable = classifyRecoverableWork(state);

    expect(state.toolCalls.get(TOOL_CALL_ID)?.decision).toMatchObject({ _tag: "Rejected" });
    expect(recoverable.openToolCalls).toEqual([]);
    expect(recoverable.runningToolCalls).toEqual([]);
  });

  it("bounds runtime replay state across repeated context rebases", () => {
    const events: Array<CommittedDurableEvent> = [];
    let seq = 1;
    for (let index = 1; index <= 100; index += 1) {
      const userSeq = seq++;
      const assistantSeq = seq++;
      const summarySeq = seq++;
      const rebaseSeq = seq++;
      const completedSeq = seq++;
      const compactionId = CompactionId.make(uuid(0xa000 + index));
      const summaryId = SummaryId.make(uuid(0xb000 + index));
      const userMessageId = MessageId.make(uuid(0xc000 + index));
      const assistantMessageId = MessageId.make(uuid(0xd000 + index));
      events.push(
        committed(userSeq, "UserMessageCommitted", {
          commandId: COMMAND_ID,
          messageId: userMessageId,
          content: command.content,
        }),
        committed(assistantSeq, "AssistantMessageCommitted", {
          messageId: assistantMessageId,
          runId: RUN_ID,
          turnId: TURN_ID,
          inferenceId: INFERENCE_ID,
          promptParts: [Prompt.textPart({ text: `assistant ${index}` })],
        }),
        committed(summarySeq, "SummaryCreated", {
          compactionId,
          summaryId,
          sourceFromSeq: SequenceNumber.make(1),
          sourceToSeq: SequenceNumber.make(assistantSeq),
          summary: { summaryId, text: `summary ${index}` },
        }),
        committed(rebaseSeq, "ContextRebased", {
          compactionId,
          summaryId,
          contextVersion: ContextVersion.make(index),
          retainedFromContextSeq: SequenceNumber.make(assistantSeq + 1),
        }),
        committed(completedSeq, "CompactionCompleted", { compactionId }),
      );
    }

    const state = reduceCommittedEvents(events);
    const nonSystemMessages = Array.from(state.messages.values()).filter(
      (message) => message._tag !== "System",
    );

    expect(nonSystemMessages).toEqual([]);
    expect(state.compactions.size).toBe(1);
    expect(state.context).toEqual({
      version: ContextVersion.make(100),
      currentSummaryId: SummaryId.make(uuid(0xb000 + 100)),
    });
  });

  it("folds incrementally with the same result as one full replay", () => {
    const events = [
      ...activeInferenceEvents(),
      committed(9, "InferenceCompleted", {
        runId: RUN_ID,
        turnId: TURN_ID,
        inferenceId: INFERENCE_ID,
      }),
      committed(10, "AssistantMessageCommitted", {
        messageId: MESSAGE_ID,
        runId: RUN_ID,
        turnId: TURN_ID,
        inferenceId: INFERENCE_ID,
        promptParts: [Prompt.textPart({ text: "hello" })],
      }),
      committed(11, "TurnCompleted", { runId: RUN_ID, turnId: TURN_ID }),
      committed(12, "RunCompleted", { runId: RUN_ID }),
      committed(13, "CommandCompleted", { commandId: COMMAND_ID }),
    ];

    const allAtOnce = reduceCommittedEvents(events);
    const incremental = foldReducedState(
      foldReducedState(initialReducedState, events.slice(0, 5)),
      events.slice(5),
    );

    expect(incremental).toEqual(allAtOnce);
    expect(classifyRecoverableWork(incremental).activeCommands).toEqual([]);
  });
});

describe("a context rebase keeps every message no turn has consumed (OPP-080)", () => {
  const FIRST = CommandId.make(uuid(0x8010));
  const QUEUED = CommandId.make(uuid(0x8011));
  const STOP = CommandId.make(uuid(0x8012));
  const FIRST_MESSAGE = MessageId.make(uuid(0x8020));
  const QUEUED_MESSAGE = MessageId.make(uuid(0x8021));
  const REPLACEMENT_MESSAGE = MessageId.make(uuid(0x8022));
  const FIRST_RUN = RunId.make(uuid(0x8030));
  const SECOND_RUN = RunId.make(uuid(0x8031));
  const FIRST_TURN = TurnId.make(uuid(0x8040));
  const SECOND_TURN = TurnId.make(uuid(0x8041));
  const submit = (commandId: CommandId, text: string) =>
    new SubmitMessageCommand({
      commandId,
      disposition: "queue",
      content: [Prompt.textPart({ text })],
    });
  const first = submit(FIRST, "first");
  const queued = submit(QUEUED, "queued while running");

  /** A run consumes `first`; `queued` is admitted while it runs. */
  const runWithQueuedMessage = () => [
    committed(1, "CommandAdmitted", { command: first }),
    committed(2, "UserMessageSubmitted", {
      commandId: FIRST,
      messageId: FIRST_MESSAGE,
      disposition: "queue",
      content: first.content,
    }),
    committed(3, "CommandStarted", { commandId: FIRST }),
    committed(4, "RunStarted", {
      runId: FIRST_RUN,
      commandIds: [FIRST],
      modelSelection: { provider: "test", modelId: "test-model" },
    }),
    committed(5, "TurnStarted", {
      runId: FIRST_RUN,
      turnId: FIRST_TURN,
      inputMessageIds: [FIRST_MESSAGE],
    }),
    committed(6, "CommandAdmitted", { command: queued }),
    committed(7, "UserMessageSubmitted", {
      commandId: QUEUED,
      messageId: QUEUED_MESSAGE,
      disposition: "queue",
      content: queued.content,
    }),
  ];

  const rebase = (seq: number, retainedFromContextSeq: number) => [
    committed(seq, "SummaryCreated", {
      compactionId: CompactionId.make(uuid(0x8050)),
      summaryId: SummaryId.make(uuid(0x8051)),
      sourceFromSeq: SequenceNumber.make(1),
      sourceToSeq: SequenceNumber.make(retainedFromContextSeq - 1),
      summary: { summaryId: SummaryId.make(uuid(0x8051)), text: "summary" },
    }),
    committed(seq + 1, "ContextRebased", {
      compactionId: CompactionId.make(uuid(0x8050)),
      summaryId: SummaryId.make(uuid(0x8051)),
      contextVersion: ContextVersion.make(1),
      retainedFromContextSeq: SequenceNumber.make(retainedFromContextSeq),
    }),
  ];

  const firstRunCompleted = () => [
    committed(8, "TurnCompleted", { runId: FIRST_RUN, turnId: FIRST_TURN }),
    committed(9, "RunCompleted", { runId: FIRST_RUN }),
    committed(10, "CommandCompleted", { commandId: FIRST }),
  ];

  it("keeps a queued message pending", () => {
    const state = reduceCommittedEvents([
      ...runWithQueuedMessage(),
      ...firstRunCompleted(),
      ...rebase(11, 11),
    ]);
    expect(state.commandQueues.pendingQueue.map((message) => message.messageId)).toEqual([
      QUEUED_MESSAGE,
    ]);
  });

  it("keeps a message a Stop paused paused, so no run is grantable for it", () => {
    const state = reduceCommittedEvents([
      ...runWithQueuedMessage(),
      committed(8, "CommandAdmitted", { command: new StopTurnCommand({ commandId: STOP }) }),
      committed(9, "MessageQueuePaused", {
        stopCommandId: STOP,
        runId: FIRST_RUN,
        messageIds: [QUEUED_MESSAGE],
        reason: "user-interrupted",
      }),
      committed(10, "RunFailed", {
        runId: FIRST_RUN,
        error: { message: "stopped", code: "run.interrupted" },
      }),
      committed(11, "CommandFailed", { commandId: FIRST, error: { message: "stopped" } }),
      committed(12, "CommandCompleted", { commandId: STOP }),
      ...rebase(13, 13),
    ]);
    expect(state.commandQueues.pausedQueue.map((message) => message.messageId)).toEqual([
      QUEUED_MESSAGE,
    ]);
    expect(runGrantability(state, { _tag: "Command", commandId: QUEUED })).toEqual({
      _tag: "Blocked",
      reason: "paused-inputs",
    });
  });

  it("keeps a message submitted before the cursor and consumed after it in the prompt", () => {
    const state = reduceCommittedEvents([
      ...runWithQueuedMessage(),
      ...firstRunCompleted(),
      committed(11, "CommandStarted", { commandId: QUEUED }),
      committed(12, "RunStarted", {
        runId: SECOND_RUN,
        commandIds: [QUEUED],
        modelSelection: { provider: "test", modelId: "test-model" },
      }),
      committed(13, "TurnStarted", {
        runId: SECOND_RUN,
        turnId: SECOND_TURN,
        inputMessageIds: [QUEUED_MESSAGE],
      }),
      // The cursor sits after the message's submission (7) and before the turn that consumed it.
      ...rebase(14, 11),
    ]);
    expect(JSON.stringify(contextProjectionPrompt(state, undefined))).toContain(
      "queued while running",
    );
  });

  it("drops a pending submission that 0.2.2 replaced with a new message id at run start", () => {
    // 0.2.2 pruned the pending submission at the rebase, then its command committed the same
    // content under a new message id. Folding that log must not resurrect the submission.
    const state = reduceCommittedEvents([
      ...runWithQueuedMessage(),
      ...firstRunCompleted(),
      ...rebase(11, 11),
      committed(13, "CommandStarted", { commandId: QUEUED }),
      committed(14, "UserMessageCommitted", {
        commandId: QUEUED,
        messageId: REPLACEMENT_MESSAGE,
        content: queued.content,
      }),
      committed(15, "RunStarted", {
        runId: SECOND_RUN,
        commandIds: [QUEUED],
        modelSelection: { provider: "test", modelId: "test-model" },
      }),
      committed(16, "TurnStarted", {
        runId: SECOND_RUN,
        turnId: SECOND_TURN,
        inputMessageIds: [REPLACEMENT_MESSAGE],
      }),
    ]);
    expect(state.messages.has(QUEUED_MESSAGE)).toBe(false);
    expect(state.commandQueues.pendingQueue).toEqual([]);
    const prompt = JSON.stringify(contextProjectionPrompt(state, undefined));
    expect(prompt.split("queued while running")).toHaveLength(2);
  });

  it("retains multi-recovery batches (5 consecutive recoveries) intact for lagging sink diagnostics and consumedTurnId", () => {
    let seqNo = 1;
    const batch = [
      committed(seqNo++, "CommandAdmitted", { command }),
      committed(seqNo++, "CommandStarted", { commandId: COMMAND_ID }),
      committed(seqNo++, "UserMessageSubmitted", {
        commandId: COMMAND_ID,
        messageId: MESSAGE_ID,
        disposition: "queue",
        content: command.content,
      }),
      committed(seqNo++, "RunStarted", {
        runId: RunId.make(uuid(0xf100)),
        commandIds: [COMMAND_ID],
        modelSelection: { provider: "test", modelId: "test-model" },
      }),
    ];

    const interruptedRuns: Array<RunId> = [];
    const interruptedTurns: Array<TurnId> = [];
    const interruptedInferences: Array<InferenceId> = [];
    const replacementRuns: Array<RunId> = [];
    let currentRun = RunId.make(uuid(0xf100));

    for (let cycle = 1; cycle <= 5; cycle += 1) {
      const turnId = TurnId.make(uuid(0xf110 + cycle));
      const infId = InferenceId.make(uuid(0xf120 + cycle));
      const nextRun = RunId.make(uuid(0xf100 + cycle));
      interruptedRuns.push(currentRun);
      interruptedTurns.push(turnId);
      interruptedInferences.push(infId);
      replacementRuns.push(nextRun);
      batch.push(
        committed(seqNo++, "TurnStarted", {
          runId: currentRun,
          turnId,
          ...(cycle === 1 ? { inputMessageIds: [MESSAGE_ID] } : {}),
        }),
        committed(seqNo++, "InferenceStarted", {
          runId: currentRun,
          turnId,
          inferenceId: infId,
        }),
        committed(seqNo++, "InferenceFailed", {
          runId: currentRun,
          turnId,
          inferenceId: infId,
          error: { message: "interrupted", code: "inference.interrupted" },
        }),
        committed(seqNo++, "TurnFailed", {
          runId: currentRun,
          turnId,
          error: { message: "interrupted", code: "turn.interrupted" },
        }),
        committed(seqNo++, "RunFailed", {
          runId: currentRun,
          error: { message: "interrupted", code: "run.interrupted" },
        }),
        committed(seqNo++, "RunStarted", {
          runId: nextRun,
          commandIds: [COMMAND_ID],
          modelSelection: { provider: "test", modelId: "test-model" },
        }),
        committed(seqNo++, "RecoveryCompleted", {
          trigger: "runtime-restart",
          continuation: {
            commandId: COMMAND_ID,
            interruptedRunId: currentRun,
            replacementRunId: nextRun,
          },
        }),
      );
      currentRun = nextRun;
    }

    const state = reduceCommittedEvents(batch);
    // All 5 interrupted runs, their turns, inferences, and continuations stay intact
    for (const runId of interruptedRuns) expect(state.runs.has(runId)).toBe(true);
    for (const turnId of interruptedTurns) expect(state.turns.has(turnId)).toBe(true);
    for (const infId of interruptedInferences) expect(state.inferences.has(infId)).toBe(true);
    for (const repRunId of replacementRuns) {
      expect(state.recoveryContinuations.has(repRunId)).toBe(true);
    }
    expect(state.runs.has(currentRun)).toBe(true);
    const firstTurnId = interruptedTurns[0];
    expect(firstTurnId).toBeDefined();
    const userMessage = state.messages.get(MESSAGE_ID);
    const consumedTurnId = userMessage?._tag === "User" ? userMessage.consumedTurnId : undefined;
    expect(consumedTurnId).toBe(firstTurnId);
    expect(consumedTurnId !== undefined && state.turns.has(consumedTurnId)).toBe(true);
    expect(state.commands.get(COMMAND_ID)?.consecutiveRecoveries).toBe(5);

    // TurnCompleted resets consecutiveRecoveries
    const finalTurn = TurnId.make(uuid(0xf199));
    const afterProgress = foldReducedState(state, [
      committed(seqNo++, "TurnStarted", { runId: currentRun, turnId: finalTurn }),
      committed(seqNo++, "TurnCompleted", { runId: currentRun, turnId: finalTurn }),
    ]);
    expect(afterProgress.commands.get(COMMAND_ID)?.consecutiveRecoveries).toBeUndefined();
  });

  it("prunes bare attempts beyond the 32-run and 256-seq retention windows while preserving referenced runs", () => {
    const runBarePruned = RunId.make(uuid(0xf200));
    const turnBarePruned = TurnId.make(uuid(0xf210));
    const infBarePruned = InferenceId.make(uuid(0xf220));

    const runWithCompletedTurn = RunId.make(uuid(0xf201));
    const turnCompletedId = TurnId.make(uuid(0xf211));

    const runWithAssistant = RunId.make(uuid(0xf202));
    const turnAssistantId = TurnId.make(uuid(0xf212));
    const infAssistantId = InferenceId.make(uuid(0xf222));

    const runWithAssistantPartial = RunId.make(uuid(0xf203));
    const turnAssistantPartialId = TurnId.make(uuid(0xf213));
    const infAssistantPartialId = InferenceId.make(uuid(0xf223));

    const runWithActiveSteer = RunId.make(uuid(0xf204));

    const runWithConsumedSteer = RunId.make(uuid(0xf208));
    const consumedSteerCommandId = CommandId.make(uuid(0xf258));
    const consumedSteerMessageId = MessageId.make(uuid(0xf268));

    const runWithConsumedUser = RunId.make(uuid(0xf205));
    const turnConsumedUserId = TurnId.make(uuid(0xf215));
    const infConsumedUserId = InferenceId.make(uuid(0xf225));

    const runWithCompletedInference = RunId.make(uuid(0xf206));
    const turnCompletedInfId = TurnId.make(uuid(0xf216));
    const infCompletedId = InferenceId.make(uuid(0xf226));

    const runWithToolCall = RunId.make(uuid(0xf207));
    const turnToolCallId = TurnId.make(uuid(0xf217));
    const infToolCallId = InferenceId.make(uuid(0xf227));
    const protectedToolCallId = ToolCallId.make(uuid(0xf247));

    let seqNo = 1;
    let state = reduceCommittedEvents([
      committed(seqNo++, "CommandAdmitted", { command }),
      committed(seqNo++, "CommandStarted", { commandId: COMMAND_ID }),
      committed(seqNo++, "UserMessageSubmitted", {
        commandId: COMMAND_ID,
        messageId: MESSAGE_ID,
        disposition: "queue",
        content: command.content,
      }),
      // 1. Bare interrupted run (should be pruned once >32 newer interrupted runs follow)
      committed(seqNo++, "RunStarted", {
        runId: runBarePruned,
        commandIds: [COMMAND_ID],
        modelSelection: { provider: "test", modelId: "test-model" },
      }),
      committed(seqNo++, "TurnStarted", { runId: runBarePruned, turnId: turnBarePruned }),
      committed(seqNo++, "InferenceStarted", {
        runId: runBarePruned,
        turnId: turnBarePruned,
        inferenceId: infBarePruned,
      }),
      committed(seqNo++, "InferenceFailed", {
        runId: runBarePruned,
        turnId: turnBarePruned,
        inferenceId: infBarePruned,
        error: { message: "interrupted", code: "inference.interrupted" },
      }),
      committed(seqNo++, "TurnFailed", {
        runId: runBarePruned,
        turnId: turnBarePruned,
        error: { message: "interrupted", code: "turn.interrupted" },
      }),
      committed(seqNo++, "RunFailed", {
        runId: runBarePruned,
        error: { message: "interrupted", code: "run.interrupted" },
      }),
      // 2. Run with completed turn
      committed(seqNo++, "RunStarted", {
        runId: runWithCompletedTurn,
        commandIds: [COMMAND_ID],
        modelSelection: { provider: "test", modelId: "test-model" },
      }),
      committed(seqNo++, "RecoveryCompleted", {
        trigger: "runtime-restart",
        continuation: {
          commandId: COMMAND_ID,
          interruptedRunId: runBarePruned,
          replacementRunId: runWithCompletedTurn,
        },
      }),
      committed(seqNo++, "TurnStarted", { runId: runWithCompletedTurn, turnId: turnCompletedId }),
      committed(seqNo++, "TurnCompleted", { runId: runWithCompletedTurn, turnId: turnCompletedId }),
      committed(seqNo++, "RunFailed", {
        runId: runWithCompletedTurn,
        error: { message: "interrupted", code: "run.interrupted" },
      }),
      // 3. Run with committed assistant message
      committed(seqNo++, "RunStarted", {
        runId: runWithAssistant,
        commandIds: [COMMAND_ID],
        modelSelection: { provider: "test", modelId: "test-model" },
      }),
      committed(seqNo++, "RecoveryCompleted", {
        trigger: "runtime-restart",
        continuation: {
          commandId: COMMAND_ID,
          interruptedRunId: runWithCompletedTurn,
          replacementRunId: runWithAssistant,
        },
      }),
      committed(seqNo++, "TurnStarted", { runId: runWithAssistant, turnId: turnAssistantId }),
      committed(seqNo++, "AssistantMessageCommitted", {
        messageId: MessageId.make(uuid(0xf230)),
        runId: runWithAssistant,
        turnId: turnAssistantId,
        inferenceId: infAssistantId,
        promptParts: [Prompt.textPart({ text: "partial progress" })],
      }),
      committed(seqNo++, "TurnFailed", {
        runId: runWithAssistant,
        turnId: turnAssistantId,
        error: { message: "interrupted", code: "turn.interrupted" },
      }),
      committed(seqNo++, "RunFailed", {
        runId: runWithAssistant,
        error: { message: "interrupted", code: "run.interrupted" },
      }),
      // 4. Run with committed assistant partial message
      committed(seqNo++, "RunStarted", {
        runId: runWithAssistantPartial,
        commandIds: [COMMAND_ID],
        modelSelection: { provider: "test", modelId: "test-model" },
      }),
      committed(seqNo++, "RecoveryCompleted", {
        trigger: "runtime-restart",
        continuation: {
          commandId: COMMAND_ID,
          interruptedRunId: runWithAssistant,
          replacementRunId: runWithAssistantPartial,
        },
      }),
      committed(seqNo++, "TurnStarted", {
        runId: runWithAssistantPartial,
        turnId: turnAssistantPartialId,
      }),
      committed(seqNo++, "AssistantPartialCommitted", {
        messageId: MessageId.make(uuid(0xf231)),
        runId: runWithAssistantPartial,
        turnId: turnAssistantPartialId,
        inferenceId: infAssistantPartialId,
        promptParts: [Prompt.textPart({ text: "streamed partial" })],
        reason: "interrupted",
      }),
      committed(seqNo++, "TurnFailed", {
        runId: runWithAssistantPartial,
        turnId: turnAssistantPartialId,
        error: { message: "interrupted", code: "turn.interrupted" },
      }),
      committed(seqNo++, "RunFailed", {
        runId: runWithAssistantPartial,
        error: { message: "interrupted", code: "run.interrupted" },
      }),
      // 5. Run with active targeted legacy steer
      committed(seqNo++, "RunStarted", {
        runId: runWithActiveSteer,
        commandIds: [COMMAND_ID],
        modelSelection: { provider: "test", modelId: "test-model" },
      }),
      committed(seqNo++, "RecoveryCompleted", {
        trigger: "runtime-restart",
        continuation: {
          commandId: COMMAND_ID,
          interruptedRunId: runWithAssistantPartial,
          replacementRunId: runWithActiveSteer,
        },
      }),
      committed(seqNo++, "SteeringMessageQueued", {
        commandId: STEER_COMMAND_ID,
        messageId: STEERING_MESSAGE_ID,
        runId: runWithActiveSteer,
        content: steerCommand.content,
      }),
      committed(seqNo++, "RunFailed", {
        runId: runWithActiveSteer,
        error: { message: "interrupted", code: "run.interrupted" },
      }),
      // 5b. Run with a targeted legacy steer that is later consumed on a replacement run
      committed(seqNo++, "RunStarted", {
        runId: runWithConsumedSteer,
        commandIds: [COMMAND_ID],
        modelSelection: { provider: "test", modelId: "test-model" },
      }),
      committed(seqNo++, "RecoveryCompleted", {
        trigger: "runtime-restart",
        continuation: {
          commandId: COMMAND_ID,
          interruptedRunId: runWithActiveSteer,
          replacementRunId: runWithConsumedSteer,
        },
      }),
      committed(seqNo++, "SteeringMessageQueued", {
        commandId: consumedSteerCommandId,
        messageId: consumedSteerMessageId,
        runId: runWithConsumedSteer,
        content: steerCommand.content,
      }),
      committed(seqNo++, "RunFailed", {
        runId: runWithConsumedSteer,
        error: { message: "interrupted", code: "run.interrupted" },
      }),
      // 6. Run whose failed turn consumed a user message (consumedTurnId) and the legacy steer above
      committed(seqNo++, "RunStarted", {
        runId: runWithConsumedUser,
        commandIds: [COMMAND_ID],
        modelSelection: { provider: "test", modelId: "test-model" },
      }),
      committed(seqNo++, "RecoveryCompleted", {
        trigger: "runtime-restart",
        continuation: {
          commandId: COMMAND_ID,
          interruptedRunId: runWithConsumedSteer,
          replacementRunId: runWithConsumedUser,
        },
      }),
      committed(seqNo++, "TurnStarted", {
        runId: runWithConsumedUser,
        turnId: turnConsumedUserId,
        inputMessageIds: [MESSAGE_ID, consumedSteerMessageId],
      }),
      committed(seqNo++, "InferenceStarted", {
        runId: runWithConsumedUser,
        turnId: turnConsumedUserId,
        inferenceId: infConsumedUserId,
      }),
      committed(seqNo++, "InferenceFailed", {
        runId: runWithConsumedUser,
        turnId: turnConsumedUserId,
        inferenceId: infConsumedUserId,
        error: { message: "interrupted", code: "inference.interrupted" },
      }),
      committed(seqNo++, "TurnFailed", {
        runId: runWithConsumedUser,
        turnId: turnConsumedUserId,
        error: { message: "interrupted", code: "turn.interrupted" },
      }),
      committed(seqNo++, "RunFailed", {
        runId: runWithConsumedUser,
        error: { message: "interrupted", code: "run.interrupted" },
      }),
      // 7. Run with a completed inference whose turn later failed
      committed(seqNo++, "RunStarted", {
        runId: runWithCompletedInference,
        commandIds: [COMMAND_ID],
        modelSelection: { provider: "test", modelId: "test-model" },
      }),
      committed(seqNo++, "RecoveryCompleted", {
        trigger: "runtime-restart",
        continuation: {
          commandId: COMMAND_ID,
          interruptedRunId: runWithConsumedUser,
          replacementRunId: runWithCompletedInference,
        },
      }),
      committed(seqNo++, "TurnStarted", {
        runId: runWithCompletedInference,
        turnId: turnCompletedInfId,
      }),
      committed(seqNo++, "InferenceStarted", {
        runId: runWithCompletedInference,
        turnId: turnCompletedInfId,
        inferenceId: infCompletedId,
      }),
      committed(seqNo++, "InferenceCompleted", {
        runId: runWithCompletedInference,
        turnId: turnCompletedInfId,
        inferenceId: infCompletedId,
      }),
      committed(seqNo++, "TurnFailed", {
        runId: runWithCompletedInference,
        turnId: turnCompletedInfId,
        error: { message: "interrupted", code: "turn.interrupted" },
      }),
      committed(seqNo++, "RunFailed", {
        runId: runWithCompletedInference,
        error: { message: "interrupted", code: "run.interrupted" },
      }),
      // 8. Run with a tool call whose turn failed
      committed(seqNo++, "RunStarted", {
        runId: runWithToolCall,
        commandIds: [COMMAND_ID],
        modelSelection: { provider: "test", modelId: "test-model" },
      }),
      committed(seqNo++, "RecoveryCompleted", {
        trigger: "runtime-restart",
        continuation: {
          commandId: COMMAND_ID,
          interruptedRunId: runWithCompletedInference,
          replacementRunId: runWithToolCall,
        },
      }),
      committed(seqNo++, "TurnStarted", { runId: runWithToolCall, turnId: turnToolCallId }),
      committed(seqNo++, "InferenceStarted", {
        runId: runWithToolCall,
        turnId: turnToolCallId,
        inferenceId: infToolCallId,
      }),
      committed(seqNo++, "InferenceFailed", {
        runId: runWithToolCall,
        turnId: turnToolCallId,
        inferenceId: infToolCallId,
        error: { message: "interrupted", code: "inference.interrupted" },
      }),
      committed(seqNo++, "ToolCallCreated", {
        runId: runWithToolCall,
        turnId: turnToolCallId,
        inferenceId: infToolCallId,
        toolCallId: protectedToolCallId,
        promptPart: Prompt.toolCallPart({
          id: ProviderPartId.make("tool-protected"),
          name: ToolName.make("noop"),
          params: {},
          providerExecuted: false,
        }),
      }),
      committed(seqNo++, "TurnFailed", {
        runId: runWithToolCall,
        turnId: turnToolCallId,
        error: { message: "interrupted", code: "turn.interrupted" },
      }),
      committed(seqNo++, "RunFailed", {
        runId: runWithToolCall,
        error: { message: "interrupted", code: "run.interrupted" },
      }),
    ]);

    // Push all 9 runs past both the 32-run count window and the 256-seq window (90 * 3 = 270 seqs)
    let prevRun = runWithToolCall;
    let currentRun = RunId.make(uuid(0xf300));
    state = foldReducedState(state, [
      committed(seqNo++, "RunStarted", {
        runId: currentRun,
        commandIds: [COMMAND_ID],
        modelSelection: { provider: "test", modelId: "test-model" },
      }),
      committed(seqNo++, "RecoveryCompleted", {
        trigger: "runtime-restart",
        continuation: {
          commandId: COMMAND_ID,
          interruptedRunId: prevRun,
          replacementRunId: currentRun,
        },
      }),
    ]);

    for (let cycle = 1; cycle <= 90; cycle += 1) {
      const nextRun = RunId.make(uuid(0xf300 + cycle));
      state = foldReducedState(state, [
        committed(seqNo++, "RunFailed", {
          runId: currentRun,
          error: { message: "interrupted", code: "run.interrupted" },
        }),
        committed(seqNo++, "RunStarted", {
          runId: nextRun,
          commandIds: [COMMAND_ID],
          modelSelection: { provider: "test", modelId: "test-model" },
        }),
        committed(seqNo++, "RecoveryCompleted", {
          trigger: "runtime-restart",
          continuation: {
            commandId: COMMAND_ID,
            interruptedRunId: currentRun,
            replacementRunId: nextRun,
          },
        }),
      ]);
      prevRun = currentRun;
      currentRun = nextRun;
    }

    // Bare attempt beyond both windows is pruned along with its failed turn, inference, and continuation
    expect(state.runs.has(runBarePruned)).toBe(false);
    expect(state.turns.has(turnBarePruned)).toBe(false);
    expect(state.inferences.has(infBarePruned)).toBe(false);
    expect(state.recoveryContinuations.has(runWithCompletedTurn)).toBe(false);

    // All 8 referenced/progress-bearing runs stay intact (including consumed legacy steer admission runId)
    expect(state.runs.has(runWithCompletedTurn)).toBe(true);
    expect(state.turns.has(turnCompletedId)).toBe(true);
    expect(state.runs.has(runWithAssistant)).toBe(true);
    expect(state.turns.has(turnAssistantId)).toBe(true);
    expect(state.runs.has(runWithAssistantPartial)).toBe(true);
    expect(state.turns.has(turnAssistantPartialId)).toBe(true);
    expect(state.runs.has(runWithActiveSteer)).toBe(true);
    expect(state.runs.has(runWithConsumedSteer)).toBe(true);
    expect(state.runs.has(runWithConsumedUser)).toBe(true);
    expect(state.turns.has(turnConsumedUserId)).toBe(true);
    expect(state.runs.has(runWithCompletedInference)).toBe(true);
    expect(state.inferences.has(infCompletedId)).toBe(true);
    expect(state.runs.has(runWithToolCall)).toBe(true);
    expect(state.turns.has(turnToolCallId)).toBe(true);
    expect(state.toolCalls.has(protectedToolCallId)).toBe(true);

    // Zero dangling references across turns, inferences, toolCalls, messages, and recoveryContinuations
    for (const turn of state.turns.values()) {
      expect(state.runs.has(turn.runId)).toBe(true);
    }
    for (const inf of state.inferences.values()) {
      expect(state.runs.has(inf.runId)).toBe(true);
      expect(state.turns.has(inf.turnId)).toBe(true);
    }
    for (const tool of state.toolCalls.values()) {
      if (tool.decision !== undefined) {
        expect(state.runs.has(tool.decision.runId)).toBe(true);
        expect(state.turns.has(tool.decision.turnId)).toBe(true);
      }
    }
    for (const msg of state.messages.values()) {
      if ((msg._tag === "User" || msg._tag === "Steering") && msg.consumedTurnId !== undefined) {
        expect(state.turns.has(msg.consumedTurnId)).toBe(true);
      }
      if (msg._tag === "Steering") {
        expect(state.runs.has(msg.runId)).toBe(true);
      }
      if (msg._tag === "Assistant" || msg._tag === "AssistantPartial") {
        expect(state.runs.has(msg.runId)).toBe(true);
        expect(state.turns.has(msg.turnId)).toBe(true);
      }
    }
    for (const [replacementRunId, cont] of state.recoveryContinuations) {
      expect(state.runs.has(replacementRunId)).toBe(true);
      expect(state.runs.has(cont.interruptedRunId)).toBe(true);
    }
  });

  it("retains every interrupted run and failed inference in a 120-event batch of 40 recoveries and preserves pure reducer associativity", () => {
    const startupRestartReason = "runtime restarted before lifecycle completed";
    const isStartupRestartFailure = (
      error: { readonly details?: unknown } | undefined,
    ): boolean => {
      const details = error?.details;
      return (
        typeof details === "object" &&
        details !== null &&
        "reason" in details &&
        details.reason === startupRestartReason
      );
    };
    // Mirrors downstream describeRunRestart classification from stateAfter
    const describeRunRestartState = (
      state: ReturnType<typeof reduceCommittedEvents>,
      runId: RunId,
    ): "tool" | "inference" | "between" => {
      const hasFailedTool = Array.from(state.toolCalls.values()).some(
        (tool) =>
          tool.decision?._tag === "Created" &&
          tool.decision.runId === runId &&
          tool.startedSeq !== undefined &&
          tool.terminal?._tag === "Failed" &&
          isStartupRestartFailure(tool.terminal.error),
      );
      if (hasFailedTool) return "tool";
      const hasFailedInference = Array.from(state.inferences.values()).some(
        (inference) =>
          inference.runId === runId &&
          inference.terminal?._tag === "Failed" &&
          isStartupRestartFailure(inference.terminal.error),
      );
      return hasFailedInference ? "inference" : "between";
    };

    // Part 1: 40 minimal 3-event recoveries (InferenceFailed + RunFailed + RecoveryCompleted = 120 events <= 128)
    let seqNo = 1;
    const prefixEvents: Array<CommittedDurableEvent> = [
      committed(seqNo++, "CommandAdmitted", { command }),
      committed(seqNo++, "CommandStarted", { commandId: COMMAND_ID }),
      committed(seqNo++, "UserMessageSubmitted", {
        commandId: COMMAND_ID,
        messageId: MESSAGE_ID,
        disposition: "queue",
        content: command.content,
      }),
    ];

    const recoveryCount = 40;
    const runIdAt = (index: number) => RunId.make(uuid(0x40000 + index));
    const turnIdAt = (index: number) => TurnId.make(uuid(0x41000 + index));
    const inferenceIdAt = (index: number) => InferenceId.make(uuid(0x42000 + index));
    for (let i = 0; i <= recoveryCount; i += 1) {
      const runId = runIdAt(i);
      prefixEvents.push(
        committed(seqNo++, "RunStarted", {
          runId,
          commandIds: [COMMAND_ID],
          modelSelection: { provider: "test", modelId: "test-model" },
        }),
      );
      if (i < recoveryCount) {
        const turnId = turnIdAt(i);
        const inferenceId = inferenceIdAt(i);
        prefixEvents.push(
          committed(seqNo++, "TurnStarted", { runId, turnId }),
          committed(seqNo++, "TurnFailed", {
            runId,
            turnId,
            error: {
              message: "turn interrupted: runtime restarted before lifecycle completed",
              code: "turn.interrupted",
              details: { reason: startupRestartReason },
            },
          }),
          committed(seqNo++, "InferenceStarted", { runId, turnId, inferenceId }),
        );
      }
    }

    const batchEvents: Array<CommittedDurableEvent> = [];
    for (let i = 0; i < recoveryCount; i += 1) {
      const interruptedRunId = runIdAt(i);
      const replacementRunId = runIdAt(i + 1);
      const turnId = turnIdAt(i);
      const inferenceId = inferenceIdAt(i);
      batchEvents.push(
        committed(seqNo++, "InferenceFailed", {
          runId: interruptedRunId,
          turnId,
          inferenceId,
          error: {
            message: "inference interrupted: runtime restarted before lifecycle completed",
            code: "inference.interrupted",
            details: { reason: startupRestartReason },
          },
        }),
        committed(seqNo++, "RunFailed", {
          runId: interruptedRunId,
          error: {
            message: "run interrupted: runtime restarted before lifecycle completed",
            code: "run.interrupted",
            details: { reason: startupRestartReason, runId: interruptedRunId, recoverable: true },
          },
        }),
        committed(seqNo++, "RecoveryCompleted", {
          trigger: "runtime-restart",
          continuation: {
            commandId: COMMAND_ID,
            interruptedRunId,
            replacementRunId,
          },
        }),
      );
    }
    expect(batchEvents.length).toBe(120);

    const stateBefore = reduceCommittedEvents(prefixEvents);
    const stateAfter = foldReducedState(stateBefore, batchEvents);

    // Every single one of the 40 interrupted runs and failed inferences stays present in stateAfter
    for (let i = 0; i < recoveryCount; i += 1) {
      const runId = runIdAt(i);
      const inferenceId = inferenceIdAt(i);
      expect(stateAfter.runs.has(runId)).toBe(true);
      expect(stateAfter.inferences.has(inferenceId)).toBe(true);
      expect(describeRunRestartState(stateAfter, runId)).toBe("inference");
    }

    // Part 2: Pure reducer associativity across the >256-seq pruning boundary
    let chainRun = runIdAt(recoveryCount);
    const tailEvents: Array<CommittedDurableEvent> = [];
    for (let i = 1; i <= 90; i += 1) {
      const nextRun = RunId.make(uuid(0x43000 + i));
      tailEvents.push(
        committed(seqNo++, "RunFailed", {
          runId: chainRun,
          error: {
            message: "run interrupted: runtime restarted before lifecycle completed",
            code: "run.interrupted",
            details: { reason: startupRestartReason, runId: chainRun, recoverable: true },
          },
        }),
        committed(seqNo++, "RunStarted", {
          runId: nextRun,
          commandIds: [COMMAND_ID],
          modelSelection: { provider: "test", modelId: "test-model" },
        }),
        committed(seqNo++, "RecoveryCompleted", {
          trigger: "runtime-restart",
          continuation: {
            commandId: COMMAND_ID,
            interruptedRunId: chainRun,
            replacementRunId: nextRun,
          },
        }),
      );
      chainRun = nextRun;
    }

    const allEvents = [...prefixEvents, ...batchEvents, ...tailEvents];
    const allAtOnce = reduceCommittedEvents(allEvents);
    const byBatch = foldReducedState(stateAfter, tailEvents);
    const oneByOne = allEvents.reduce(
      (acc, entry) => foldReducedState(acc, [entry]),
      initialReducedState,
    );
    let byOddChunks = initialReducedState;
    for (let offset = 0; offset < allEvents.length; offset += 19) {
      byOddChunks = foldReducedState(byOddChunks, allEvents.slice(offset, offset + 19));
    }

    const canonicalCheckpoint = JSON.stringify(encodeReducedStateCheckpoint(allAtOnce));
    // Once past both the 32-run and 256-seq windows, the earliest batch attempt is actually pruned
    expect(allAtOnce.runs.has(runIdAt(0))).toBe(false);
    expect(allAtOnce.inferences.has(inferenceIdAt(0))).toBe(false);
    expect(JSON.stringify(encodeReducedStateCheckpoint(byBatch))).toBe(canonicalCheckpoint);
    expect(JSON.stringify(encodeReducedStateCheckpoint(oneByOne))).toBe(canonicalCheckpoint);
    expect(JSON.stringify(encodeReducedStateCheckpoint(byOddChunks))).toBe(canonicalCheckpoint);
  });

  it("keeps ReducedState checkpoint size tightly bounded (< 100 KiB) across 1,000 consecutive run.interrupted recovery cycles", () => {
    let seqNo = 1;
    let currentRun = RunId.make(uuid(0x10000));
    let state = reduceCommittedEvents([
      committed(seqNo++, "CommandAdmitted", { command }),
      committed(seqNo++, "CommandStarted", { commandId: COMMAND_ID }),
      committed(seqNo++, "UserMessageSubmitted", {
        commandId: COMMAND_ID,
        messageId: MESSAGE_ID,
        disposition: "queue",
        content: command.content,
      }),
      committed(seqNo++, "RunStarted", {
        runId: currentRun,
        commandIds: [COMMAND_ID],
        modelSelection: { provider: "test", modelId: "test-model" },
      }),
    ]);

    for (let cycle = 1; cycle <= 1_000; cycle += 1) {
      const turn = TurnId.make(uuid(0x20000 + cycle));
      const inference = InferenceId.make(uuid(0x30000 + cycle));
      const nextRun = RunId.make(uuid(0x10000 + cycle));
      state = foldReducedState(state, [
        committed(seqNo++, "TurnStarted", { runId: currentRun, turnId: turn }),
        committed(seqNo++, "InferenceStarted", {
          runId: currentRun,
          turnId: turn,
          inferenceId: inference,
        }),
        committed(seqNo++, "InferenceFailed", {
          runId: currentRun,
          turnId: turn,
          inferenceId: inference,
          error: {
            message: "inference interrupted: runtime restarted before lifecycle completed",
            code: "inference.interrupted",
          },
        }),
        committed(seqNo++, "TurnFailed", {
          runId: currentRun,
          turnId: turn,
          error: {
            message: "turn interrupted: runtime restarted before lifecycle completed",
            code: "turn.interrupted",
            details: { runId: currentRun, turnId: turn, recoverable: true },
          },
        }),
        committed(seqNo++, "RunFailed", {
          runId: currentRun,
          error: {
            message: "run interrupted: runtime restarted before lifecycle completed",
            code: "run.interrupted",
            details: { runId: currentRun, recoverable: true },
          },
        }),
        committed(seqNo++, "RunStarted", {
          runId: nextRun,
          commandIds: [COMMAND_ID],
          modelSelection: { provider: "test", modelId: "test-model" },
        }),
        committed(seqNo++, "RecoveryCompleted", {
          trigger: "runtime-restart",
          continuation: {
            commandId: COMMAND_ID,
            interruptedRunId: currentRun,
            replacementRunId: nextRun,
          },
        }),
      ]);
      currentRun = nextRun;
    }

    const serializedBytes = Buffer.byteLength(
      JSON.stringify(encodeReducedStateCheckpoint(state)),
      "utf8",
    );
    // 37 interrupted runs within the 256-seq window (7 events/cycle) + 1 active replacement run
    expect(state.runs.size).toBe(38);
    expect(state.turns.size).toBe(37);
    expect(state.inferences.size).toBe(37);
    expect(state.recoveryContinuations.size).toBe(37);
    expect(state.commands.get(COMMAND_ID)?.consecutiveRecoveries).toBe(1_000);
    expect(serializedBytes).toBeLessThan(100 * 1024);
  });
});
