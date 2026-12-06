import * as Prompt from "effect/ai/Prompt";
import { describe, expect, it } from "vite-plus/test";

import { initialReducedState } from "./reduced-state";
import { decideRunContinuation } from "./run-continuation-policy";
import {
  CommandId,
  InferenceId,
  MessageId,
  RunId,
  SequenceNumber,
  ToolCallId,
  TurnId,
} from "../types/core";
import { ProviderPartId, ToolName } from "../types/events";

const RUN_ID = RunId.make("018f6bd5-2f2a-7b1e-9f1a-1f2e3d4c5b6a");
const TURN_ID = TurnId.make("018f6bd5-2f2a-7b1e-af1a-1f2e3d4c5b6a");
const COMMAND_ID = CommandId.make("018f6bd5-2f2a-7b1e-8f1b-1f2e3d4c5b6a");
const FIRST_MESSAGE_ID = MessageId.make("018f6bd5-2f2a-7b1e-8f2a-1f2e3d4c5b6a");
const SECOND_MESSAGE_ID = MessageId.make("018f6bd5-2f2a-7b1e-8f2b-1f2e3d4c5b6a");

const steering = (messageId: MessageId, queuedSeq: number) => ({
  messageId,
  commandId: COMMAND_ID,
  runId: RUN_ID,
  content: [Prompt.textPart({ text: `steer ${queuedSeq}` })],
  queuedSeq: SequenceNumber.make(queuedSeq),
});

const stateWithSteering = (
  steeringByRun: ReadonlyMap<RunId, ReadonlyArray<ReturnType<typeof steering>>>,
) => ({
  ...initialReducedState,
  commandQueues: { ...initialReducedState.commandQueues, steeringByRun },
});

describe("run-continuation-policy", () => {
  it("batches legacy pending steering messages in FIFO order", () => {
    const first = steering(FIRST_MESSAGE_ID, 2);
    const second = steering(SECOND_MESSAGE_ID, 3);

    expect(
      decideRunContinuation({
        runId: RUN_ID,
        turnId: TURN_ID,
        state: stateWithSteering(new Map([[RUN_ID, [first, second]]])),
      }),
    ).toEqual({ _tag: "ContinueWithSteering", steerings: [first, second] });
  });

  it("prefers new lifecycle pending steers and batches them in effective order", () => {
    const first = {
      messageId: FIRST_MESSAGE_ID,
      commandId: COMMAND_ID,
      content: [Prompt.textPart({ text: "first" })],
      submittedSeq: SequenceNumber.make(2),
      effectiveSeq: SequenceNumber.make(2),
      disposition: "steer" as const,
    };
    const second = { ...first, messageId: SECOND_MESSAGE_ID, effectiveSeq: SequenceNumber.make(3) };
    const base = stateWithSteering(new Map([[RUN_ID, [steering(FIRST_MESSAGE_ID, 1)]]]));
    const state = {
      ...base,
      commandQueues: { ...base.commandQueues, pendingSteers: [first, second] },
    };

    expect(decideRunContinuation({ runId: RUN_ID, turnId: TURN_ID, state })).toEqual({
      _tag: "ContinueWithSteering",
      steerings: [first, second],
    });
  });

  it("completes the run when no steering is pending", () => {
    expect(
      decideRunContinuation({
        runId: RUN_ID,
        turnId: TURN_ID,
        state: stateWithSteering(new Map()),
      }),
    ).toEqual({ _tag: "CompleteRun" });
  });

  it("allows up to 2 consecutive rejection-only turns, resets on valid tool turns, and enforces run-wide cap of 5", () => {
    const turn = (n: number) =>
      TurnId.make(`018f6bd5-2f2a-7b1e-af1a-${String(n).padStart(12, "0")}`);
    const call = (n: number) =>
      ToolCallId.make(`018f6bd5-2f2a-7b1e-8f1a-${String(n).padStart(12, "0")}`);
    const inferenceId = InferenceId.make("018f6bd5-2f2a-7b1e-bf1a-1f2e3d4c5b6a");
    const makeRejected = (n: number, turnId: TurnId) => ({
      toolCallId: call(n),
      decision: {
        _tag: "Rejected" as const,
        seq: SequenceNumber.make(n),
        runId: RUN_ID,
        turnId,
        inferenceId,
        providerPartId: ProviderPartId.make(`p-${n}`),
        toolName: ToolName.make("bash"),
        promptPart: Prompt.toolResultPart({
          id: `p-${n}`,
          name: "bash",
          isFailure: true,
          providerExecuted: false,
          result: { message: "bad", reason: "unknown-tool", modelFeedback: "bad" },
        }),
      },
    });
    const makeCreated = (n: number, turnId: TurnId) => ({
      toolCallId: call(n),
      decision: {
        _tag: "Created" as const,
        seq: SequenceNumber.make(n),
        runId: RUN_ID,
        turnId,
        inferenceId,
        providerPartId: ProviderPartId.make(`p-${n}`),
        toolName: ToolName.make("runBash"),
        providerExecuted: false,
        promptPart: Prompt.toolCallPart({
          id: `p-${n}`,
          name: "runBash",
          params: { command: "pwd" },
          providerExecuted: false,
        }),
      },
      terminal: {
        _tag: "Completed" as const,
        seq: SequenceNumber.make(n + 1),
        promptPart: Prompt.toolResultPart({
          id: `p-${n}`,
          name: "runBash",
          isFailure: false,
          providerExecuted: false,
          result: "ok",
        }),
      },
    });

    // 2 consecutive rejection-only turns are allowed
    const twoConsecutive = {
      ...initialReducedState,
      toolCalls: new Map([
        [call(1), makeRejected(1, turn(1))],
        [call(2), makeRejected(2, turn(2))],
      ]),
    };
    expect(
      decideRunContinuation({ runId: RUN_ID, turnId: turn(2), state: twoConsecutive }),
    ).toEqual({ _tag: "ContinueWithToolFeedback" });

    // 3rd consecutive rejection-only turn fails
    const threeConsecutive = {
      ...twoConsecutive,
      toolCalls: new Map([...twoConsecutive.toolCalls, [call(3), makeRejected(3, turn(3))]]),
    };
    expect(
      decideRunContinuation({ runId: RUN_ID, turnId: turn(3), state: threeConsecutive }),
    ).toMatchObject({
      _tag: "FailRun",
      error: { code: "tool.rejection_correction_exhausted" },
    });

    // Valid tool call turn resets consecutive counter; 5 total rejection-only turns are allowed, 6th fails
    const withResets = {
      ...initialReducedState,
      toolCalls: new Map([
        [call(1), makeRejected(1, turn(1))],
        [call(2), makeRejected(2, turn(2))],
        [call(3), makeCreated(3, turn(3))],
        [call(5), makeRejected(5, turn(4))],
        [call(6), makeRejected(6, turn(5))],
        [call(7), makeCreated(7, turn(6))],
        [call(9), makeRejected(9, turn(7))],
      ]),
    };
    expect(decideRunContinuation({ runId: RUN_ID, turnId: turn(7), state: withResets })).toEqual({
      _tag: "ContinueWithToolFeedback",
    });

    const sixthTotal = {
      ...withResets,
      toolCalls: new Map([...withResets.toolCalls, [call(10), makeRejected(10, turn(8))]]),
    };
    expect(
      decideRunContinuation({ runId: RUN_ID, turnId: turn(8), state: sixthTotal }),
    ).toMatchObject({
      _tag: "FailRun",
      error: { code: "tool.rejection_correction_exhausted" },
    });

    // Mixed turn (valid + rejected in same turn) does not fail even when consecutive/total cap reached
    const mixedTurn = {
      ...withResets,
      toolCalls: new Map([
        ...withResets.toolCalls,
        [call(10), makeCreated(10, turn(8))],
        [call(12), makeRejected(12, turn(8))],
      ]),
    };
    expect(decideRunContinuation({ runId: RUN_ID, turnId: turn(8), state: mixedTurn })).toEqual({
      _tag: "ContinueWithToolFeedback",
    });
  });
});
