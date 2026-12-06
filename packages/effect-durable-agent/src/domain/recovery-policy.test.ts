import * as Prompt from "effect/ai/Prompt";
import { describe, expect, it } from "vite-plus/test";

import type { PendingUserMessage } from "./command-queues";
import { initialReducedState, type MessageRecord } from "./reduced-state";
import {
  defaultMaxConsecutiveRecoveries,
  isSessionRecoveryPlanEmpty,
  normalizeMaxConsecutiveRecoveries,
  planSessionRecovery,
} from "./recovery-policy";
import { ResumePendingMessagesCommand, SubmitMessageCommand } from "../types/commands";
import {
  CommandId,
  CompactionId,
  InferenceId,
  MessageId,
  RunId,
  SequenceNumber,
  TurnId,
} from "../types/core";
import { makeEDARunTrace } from "../types/tracing";

const commandId = CommandId.make("018f6bd5-2f2a-7b1e-8f1a-1f2e3d4c5b6a");
const resumeCommandId = CommandId.make("018f6bd5-2f2a-7b1e-8f1b-1f2e3d4c5b6a");
const messageId = MessageId.make("018f6bd5-2f2a-7b1e-8f2a-1f2e3d4c5b6a");
const queuedMessageId = MessageId.make("018f6bd5-2f2a-7b1e-8f2b-1f2e3d4c5b6a");
const runId = RunId.make("018f6bd5-2f2a-7b1e-9f1a-1f2e3d4c5b6a");
const turnId = TurnId.make("018f6bd5-2f2a-7b1e-af1a-1f2e3d4c5b6a");
const compactionId = CompactionId.make("018f6bd5-2f2a-7b1e-bf1a-1f2e3d4c5b6a");
const seq = (value: number) => SequenceNumber.make(value);

const steer: PendingUserMessage = {
  messageId,
  commandId,
  content: [Prompt.textPart({ text: "steer" })],
  submittedSeq: seq(1),
  effectiveSeq: seq(1),
  disposition: "steer",
};

const queued: PendingUserMessage = {
  ...steer,
  messageId: queuedMessageId,
  content: [Prompt.textPart({ text: "queue" })],
  disposition: "queue",
};

/** The durable record behind a pending-queue entry; recovery selects inputs from these records. */
const userRecord = (
  message: PendingUserMessage,
  extras: Partial<Extract<MessageRecord, { readonly _tag: "User" }>> = {},
): readonly [MessageId, MessageRecord] => [
  message.messageId,
  {
    _tag: "User",
    messageId: message.messageId,
    commandId: message.commandId,
    content: message.content,
    seq: message.submittedSeq,
    disposition: message.disposition,
    ...extras,
  },
];

describe("planSessionRecovery", () => {
  it("is empty for an idle session", () => {
    expect(isSessionRecoveryPlanEmpty(planSessionRecovery(initialReducedState))).toBe(true);
  });

  it("assigns one recovery owner to an ownerless steer", () => {
    const plan = planSessionRecovery({
      ...initialReducedState,
      commandQueues: { ...initialReducedState.commandQueues, pendingSteers: [steer] },
    });

    expect(plan.messageIdsToResume).toEqual([messageId]);
  });

  it("does not duplicate an existing resume owner", () => {
    const resume = new ResumePendingMessagesCommand({
      commandId: resumeCommandId,
      messageIds: [messageId],
    });
    const plan = planSessionRecovery({
      ...initialReducedState,
      commandQueues: {
        ...initialReducedState.commandQueues,
        pendingSteers: [steer],
        pendingCommands: [{ commandId: resumeCommandId, command: resume, admittedSeq: seq(2) }],
      },
    });

    expect(plan.messageIdsToResume).toEqual([]);
  });

  it("continues only still-pending inputs from an active resume command", () => {
    const resume = new ResumePendingMessagesCommand({
      commandId: resumeCommandId,
      messageIds: [messageId, queuedMessageId],
    });
    const plan = planSessionRecovery({
      ...initialReducedState,
      commands: new Map([
        [resumeCommandId, { commandId: resumeCommandId, command: resume, startedSeq: seq(2) }],
      ]),
      runs: new Map([
        [
          runId,
          {
            runId,
            commandIds: [resumeCommandId],
            startedSeq: seq(3),
            trace: makeEDARunTrace(),
          },
        ],
      ]),
      messages: new Map([userRecord(steer), userRecord(queued, { consumedSeq: seq(4) })]),
      commandQueues: {
        ...initialReducedState.commandQueues,
        active: { commandId: resumeCommandId, runId },
        pendingSteers: [steer],
      },
    });

    expect(plan.continuation?.inputMessageIds).toEqual([messageId]);
  });

  it("continues the paused inputs an active resume names, and no other paused message", () => {
    const stopCommandId = CommandId.make("018f6bd5-2f2a-7b1e-8f1c-1f2e3d4c5b6a");
    const resume = new ResumePendingMessagesCommand({
      commandId: resumeCommandId,
      messageIds: [queuedMessageId],
    });
    const paused = { pausedByCommandId: stopCommandId, pausedSeq: seq(2) };
    const plan = planSessionRecovery({
      ...initialReducedState,
      commands: new Map([
        [resumeCommandId, { commandId: resumeCommandId, command: resume, startedSeq: seq(3) }],
      ]),
      runs: new Map([
        [
          runId,
          {
            runId,
            commandIds: [resumeCommandId, commandId],
            startedSeq: seq(4),
            trace: makeEDARunTrace(),
          },
        ],
      ]),
      messages: new Map([
        userRecord({ ...steer, disposition: "queue" }, paused),
        userRecord(queued, paused),
      ]),
      commandQueues: {
        ...initialReducedState.commandQueues,
        active: { commandId: resumeCommandId, runId },
        pausedQueue: [
          { ...steer, disposition: "queue", pausedByCommandId: stopCommandId },
          { ...queued, pausedByCommandId: stopCommandId },
        ],
      },
    });

    expect(plan.continuation?.inputMessageIds).toEqual([queuedMessageId]);
    expect(plan.messageIdsToResume).toEqual([]);
  });

  it("continues active submit work and owns its unconsumed source message", () => {
    const command = new SubmitMessageCommand({
      commandId,
      disposition: "queue",
      content: [Prompt.textPart({ text: "queue" })],
    });
    const plan = planSessionRecovery({
      ...initialReducedState,
      commands: new Map([[commandId, { commandId, command, startedSeq: seq(2) }]]),
      runs: new Map([
        [
          runId,
          {
            runId,
            commandIds: [commandId],
            startedSeq: seq(3),
            trace: makeEDARunTrace(),
          },
        ],
      ]),
      messages: new Map([userRecord(queued)]),
      commandQueues: {
        ...initialReducedState.commandQueues,
        active: { commandId, runId },
        pendingQueue: [queued],
      },
    });

    expect(plan.continuation).toMatchObject({
      command: { commandId },
      run: { runId },
      inputMessageIds: [queuedMessageId],
    });
    expect(plan.messageIdsToResume).toEqual([]);
  });

  it("does not continue work targeted by a pending stop", () => {
    const command = new SubmitMessageCommand({
      commandId,
      disposition: "queue",
      content: [Prompt.textPart({ text: "queue" })],
    });
    const plan = planSessionRecovery({
      ...initialReducedState,
      commands: new Map([[commandId, { commandId, command, startedSeq: seq(2) }]]),
      runs: new Map([
        [
          runId,
          {
            runId,
            commandIds: [commandId],
            startedSeq: seq(3),
            trace: makeEDARunTrace(),
          },
        ],
      ]),
      stopRequests: new Map([
        [
          resumeCommandId,
          {
            commandId: resumeCommandId,
            requestedSeq: seq(4),
            requestedRunId: runId,
            requestedTurnId: turnId,
          },
        ],
      ]),
      commandQueues: {
        ...initialReducedState.commandQueues,
        active: { commandId, runId },
        pendingQueue: [queued],
      },
    });

    expect(plan.continuation).toBeUndefined();
    expect(plan.messageIdsToPause).toEqual([queuedMessageId]);
  });

  it("plans pending queue and steer messages into the interruption pause", () => {
    const plan = planSessionRecovery({
      ...initialReducedState,
      stopRequests: new Map([
        [
          commandId,
          { commandId, requestedSeq: seq(3), requestedRunId: runId, requestedTurnId: turnId },
        ],
      ]),
      commandQueues: {
        ...initialReducedState.commandQueues,
        pendingQueue: [queued],
        pendingSteers: [steer],
      },
    });

    expect(plan.messageIdsToPause).toEqual([queuedMessageId, messageId]);
    expect(plan.messageIdsToResume).toEqual([]);
  });

  it("includes unfinished compaction in the same recovery plan", () => {
    const plan = planSessionRecovery({
      ...initialReducedState,
      compactions: new Map([[compactionId, { compactionId, requestedSeq: seq(1) }]]),
    });

    expect(plan.openCompactions).toEqual([{ compactionId, requestedSeq: seq(1) }]);
  });

  it("clears an untargeted stop from recovery when its command terminalizes", () => {
    const active = planSessionRecovery({
      ...initialReducedState,
      commands: new Map([[commandId, { commandId, startedSeq: seq(1) }]]),
      stopRequests: new Map([[commandId, { commandId, requestedSeq: seq(2) }]]),
    });
    expect(active.pendingStopRequests).toHaveLength(1);

    const terminal = planSessionRecovery({
      ...initialReducedState,
      commands: new Map([
        [
          commandId,
          {
            commandId,
            startedSeq: seq(1),
            terminal: { _tag: "Cancelled", seq: seq(3), reason: "restart" },
          },
        ],
      ]),
      stopRequests: new Map([[commandId, { commandId, requestedSeq: seq(2) }]]),
    });
    expect(terminal.pendingStopRequests).toEqual([]);
  });

  it("continues recovery up to maxConsecutiveRecoveries - 1 and exhausts at maxConsecutiveRecoveries", () => {
    const command = new SubmitMessageCommand({
      commandId,
      disposition: "queue",
      content: [Prompt.textPart({ text: "queue" })],
    });
    const makeState = (consecutiveRecoveries: number) => ({
      ...initialReducedState,
      commands: new Map([
        [commandId, { commandId, command, startedSeq: seq(2), consecutiveRecoveries }],
      ]),
      runs: new Map([
        [
          runId,
          {
            runId,
            commandIds: [commandId],
            startedSeq: seq(3),
            trace: makeEDARunTrace(),
          },
        ],
      ]),
      messages: new Map([userRecord(queued)]),
      commandQueues: {
        ...initialReducedState.commandQueues,
        active: { commandId, runId },
        pendingQueue: [queued],
      },
    });

    const belowLimit = planSessionRecovery(makeState(defaultMaxConsecutiveRecoveries - 1));
    expect(belowLimit.continuation).toMatchObject({
      command: { commandId },
      run: { runId },
      inputMessageIds: [queuedMessageId],
    });
    expect(belowLimit.exhaustion).toBeUndefined();

    const atLimit = planSessionRecovery(makeState(defaultMaxConsecutiveRecoveries));
    expect(atLimit.continuation).toBeUndefined();
    expect(atLimit.exhaustion).toMatchObject({
      command: { commandId },
      run: { runId },
      inputMessageIds: [queuedMessageId],
      consecutiveRecoveries: defaultMaxConsecutiveRecoveries,
    });
    expect(atLimit.messageIdsToResume).toEqual([]);
    expect(isSessionRecoveryPlanEmpty(atLimit)).toBe(false);

    const customLimit = planSessionRecovery(makeState(2), undefined, {
      maxConsecutiveRecoveries: 2,
    });
    expect(customLimit.continuation).toBeUndefined();
    expect(customLimit.exhaustion).toMatchObject({
      command: { commandId },
      run: { runId },
      consecutiveRecoveries: 2,
    });
  });

  it("cancels owned steers on exhaustion while leaving unrelated pending commands untouched", () => {
    const unrelatedCommandId = CommandId.make("018f6bd5-2f2a-7b1e-8f1d-1f2e3d4c5b6a");
    const unrelatedSteerId = MessageId.make("018f6bd5-2f2a-7b1e-8f2c-1f2e3d4c5b6a");
    const command = new SubmitMessageCommand({
      commandId,
      disposition: "queue",
      content: [Prompt.textPart({ text: "queue" })],
    });
    const unrelatedSteerCommand = new SubmitMessageCommand({
      commandId: unrelatedCommandId,
      disposition: "steer",
      content: [Prompt.textPart({ text: "unrelated pending steer" })],
    });
    const ownedSteer: PendingUserMessage = {
      ...steer,
      commandId: resumeCommandId, // already completed command (not in pendingCommands)
    };
    const unrelatedSteer: PendingUserMessage = {
      ...steer,
      messageId: unrelatedSteerId,
      commandId: unrelatedCommandId,
      submittedSeq: seq(5),
      effectiveSeq: seq(5),
    };

    const plan = planSessionRecovery(
      {
        ...initialReducedState,
        commands: new Map([
          [commandId, { commandId, command, startedSeq: seq(2), consecutiveRecoveries: 3 }],
          [
            unrelatedCommandId,
            { commandId: unrelatedCommandId, command: unrelatedSteerCommand, admittedSeq: seq(5) },
          ],
        ]),
        runs: new Map([
          [
            runId,
            {
              runId,
              commandIds: [commandId],
              startedSeq: seq(3),
              trace: makeEDARunTrace(),
            },
          ],
        ]),
        messages: new Map([userRecord(queued), userRecord(ownedSteer), userRecord(unrelatedSteer)]),
        commandQueues: {
          ...initialReducedState.commandQueues,
          active: { commandId, runId },
          pendingCommands: [
            {
              commandId: unrelatedCommandId,
              command: unrelatedSteerCommand,
              admittedSeq: seq(5),
            },
          ],
          pendingQueue: [queued],
          pendingSteers: [ownedSteer, unrelatedSteer],
        },
      },
      undefined,
      { maxConsecutiveRecoveries: 3 },
    );

    expect(plan.continuation).toBeUndefined();
    expect(plan.exhaustion?.inputMessageIds).toEqual([queuedMessageId, messageId]);
    expect(plan.messageIdsToResume).toEqual([]);
  });

  it("prefers answered-run completion over recovery exhaustion at the limit", () => {
    const command = new SubmitMessageCommand({
      commandId,
      disposition: "queue",
      content: [Prompt.textPart({ text: "queue" })],
    });
    const plan = planSessionRecovery(
      {
        ...initialReducedState,
        commands: new Map([
          [commandId, { commandId, command, startedSeq: seq(2), consecutiveRecoveries: 5 }],
        ]),
        runs: new Map([
          [
            runId,
            {
              runId,
              commandIds: [commandId],
              startedSeq: seq(3),
              trace: makeEDARunTrace(),
            },
          ],
        ]),
        commandQueues: {
          ...initialReducedState.commandQueues,
          active: { commandId, runId },
        },
      },
      {
        runId,
        turnId,
        inference: {
          inferenceId: InferenceId.make("018f6bd5-2f2a-7b1e-bf2a-1f2e3d4c5b6a"),
          completed: true,
        },
        toolDecisions: 0,
      },
      { maxConsecutiveRecoveries: 5 },
    );

    expect(plan.completion).toMatchObject({ command: { commandId }, run: { runId } });
    expect(plan.exhaustion).toBeUndefined();
    expect(plan.continuation).toBeUndefined();
  });

  it("validates maxConsecutiveRecoveries and supports 0 with answered-run completion precedence", () => {
    expect(normalizeMaxConsecutiveRecoveries(undefined)).toBe(defaultMaxConsecutiveRecoveries);
    expect(normalizeMaxConsecutiveRecoveries(0)).toBe(0);
    expect(normalizeMaxConsecutiveRecoveries(3)).toBe(3);

    for (const invalid of [
      Number.NaN,
      Number.POSITIVE_INFINITY,
      Number.NEGATIVE_INFINITY,
      -1,
      1.5,
    ]) {
      expect(() => normalizeMaxConsecutiveRecoveries(invalid)).toThrow(RangeError);
      expect(() =>
        planSessionRecovery(initialReducedState, undefined, {
          maxConsecutiveRecoveries: invalid,
        }),
      ).toThrow(RangeError);
    }

    const command = new SubmitMessageCommand({
      commandId,
      disposition: "queue",
      content: [Prompt.textPart({ text: "queue" })],
    });
    const activeState = {
      ...initialReducedState,
      commands: new Map([[commandId, { commandId, command, startedSeq: seq(2) }]]),
      runs: new Map([
        [
          runId,
          {
            runId,
            commandIds: [commandId],
            startedSeq: seq(3),
            trace: makeEDARunTrace(),
          },
        ],
      ]),
      messages: new Map([userRecord(queued)]),
      commandQueues: {
        ...initialReducedState.commandQueues,
        active: { commandId, runId },
        pendingQueue: [queued],
      },
    };

    const exhaustedAtZero = planSessionRecovery(activeState, undefined, {
      maxConsecutiveRecoveries: 0,
    });
    expect(exhaustedAtZero.continuation).toBeUndefined();
    expect(exhaustedAtZero.exhaustion).toMatchObject({
      command: { commandId },
      run: { runId },
      inputMessageIds: [queuedMessageId],
      consecutiveRecoveries: 0,
    });

    const answeredAtZero = planSessionRecovery(
      activeState,
      {
        runId,
        turnId,
        inference: {
          inferenceId: InferenceId.make("018f6bd5-2f2a-7b1e-bf2b-1f2e3d4c5b6a"),
          completed: true,
        },
        toolDecisions: 0,
      },
      { maxConsecutiveRecoveries: 0 },
    );
    expect(answeredAtZero.completion).toMatchObject({ command: { commandId }, run: { runId } });
    expect(answeredAtZero.exhaustion).toBeUndefined();
    expect(answeredAtZero.continuation).toBeUndefined();
  });
});
