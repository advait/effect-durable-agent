import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import { EDACommand, GrantRunCommand } from "../types/commands";
import { CommandId, DurablePosition, SequenceNumber, durablePosition } from "../types/core";
import {
  CommandCompletedEvent,
  CommandFailedEvent,
  CommandCancelledEvent,
  ModelSelectionPayload,
  NonNegativeInt,
  SystemPromptText,
} from "../types/events";
import type { PositionedEvent } from "../types/events";
import type { EDALeaseGrantInput } from "./middleware";
import { SessionState } from "./session-state";
import type {
  EDASubmittable,
  SessionCommandAdmissionError,
  SessionStateShape,
} from "./session-state";
import type { EDADecider, EDADeciderError, EDADeciderOutcome } from "./decider";
import { CommittedDurableEvent } from "./session-store";
import { EDASessionQuery } from "./session-query";
import { annotateEdaSpan, committedBatchAttributes } from "./tracing";
import type { EDASessionQueryShape } from "./session-query";

/** Configuration for one scoped session runtime instance. */
export const EDARuntimeConfig = Schema.Struct({
  modelSelection: ModelSelectionPayload,
  /** Maximum framework-owned tool calls one model run may execute before failing safely. */
  maxToolCallsPerRun: Schema.optionalKey(NonNegativeInt),
  systemPrompt: Schema.optionalKey(SystemPromptText),
});
export type EDARuntimeConfig = typeof EDARuntimeConfig.Type;

/** Public runtime error surface for command admission helpers. */
export type EDARuntimeError = SessionCommandAdmissionError;

/** Command terminal events observed by blocking runtime helpers. */
export type EDACommandTerminalEvent =
  | CommandCompletedEvent
  | CommandFailedEvent
  | CommandCancelledEvent;

/** Committed durable event narrowed to a command terminal boundary. */
export const CommittedCommandTerminalEvent = Schema.Struct({
  position: DurablePosition,
  event: Schema.Union([CommandCompletedEvent, CommandFailedEvent, CommandCancelledEvent]),
});
export type CommittedCommandTerminalEvent = typeof CommittedCommandTerminalEvent.Type;

/** Overloaded public submit API for single commands or ordered durable batches. */
export interface EDARuntimeSubmit {
  /** Submit one command and return its committed CommandAdmitted event. */
  (command: EDACommand): Effect.Effect<CommittedDurableEvent, EDARuntimeError>;
  /** Submit one ordered durable batch of commands and/or app events. */
  (
    input: ReadonlyArray<EDASubmittable>,
  ): Effect.Effect<ReadonlyArray<CommittedDurableEvent>, EDARuntimeError>;
}

/** Public facade exposed to hosts and route handlers for one live session runtime. */
export interface EDARuntimeShape {
  readonly registry: SessionStateShape["registry"];
  readonly sessionAtoms: SessionStateShape["sessionAtoms"];
  /** Trusted scheduler callback, deliberately separate from ordinary command admission. */
  /** Durable request reconciliation for trusted external schedulers. */
  readonly runRequestOutcome: EDASessionQueryShape["runRequestOutcome"];
  readonly grantRun: (command: GrantRunCommand) => ReturnType<SessionStateShape["grantRun"]>;
  /** Trusted async lease-grant (`unblock`) callback from an external run-capacity coordinator. */
  readonly grantLease: (grant: EDALeaseGrantInput) => ReturnType<SessionStateShape["grantLease"]>;
  /** Reconcile a durable `AwaitingLease` record with an idempotent `acquire(reqId)` call. */
  readonly reconcileAwaitingLease: () => ReturnType<SessionStateShape["reconcileAwaitingLease"]>;
  /** Durable host wakeup callback; retry delivery without waiting for authorization. */
  readonly retryRunSchedulingDelivery: SessionStateShape["retryRunSchedulingDelivery"];
  /** Submit commands and/or app durable events durably and wake the dispatch process if needed. */
  readonly submit: EDARuntimeSubmit;
  /**
   * Run a registered decider: read the committed state and append what it decides as one step,
   * so no other writer (a tool, a sink, the control loop) commits in between. A retry with the
   * same idempotency key returns the first acceptance with `replayed: true` and commits nothing.
   * A rejection commits nothing. An unregistered decider fails with `unknown_decider`.
   */
  readonly decide: <Input, Result, Rejection>(
    decider: EDADecider<string, Input, Result, Rejection>,
    input: Input,
  ) => Effect.Effect<EDADeciderOutcome<Result, Rejection>, EDARuntimeError | EDADeciderError>;
  /** Block until the command reaches CommandCompleted, CommandFailed, or CommandCancelled. */
  readonly blockOnCommand: (
    commandId: CommandId,
    afterSeq?: SequenceNumber,
  ) => Effect.Effect<CommittedCommandTerminalEvent, EDARuntimeError>;
  /** Admit one command and block until that command reaches a terminal command boundary. */
  readonly submitAndBlock: (
    command: EDACommand,
  ) => Effect.Effect<CommittedCommandTerminalEvent, EDARuntimeError>;
  /** Read the authoritative live session snapshot. */
  readonly snapshot: EDASessionQueryShape["snapshot"];
  /** Backfill durable events after a committed sequence, then follow live events. */
  readonly eventsAfter: EDASessionQueryShape["eventsAfter"];
  /** Read one bounded page of committed durable events plus the committed head. */
  readonly readEventPage: EDASessionQueryShape["readEventPage"];
}

/** Top-level public facade for one effect-durable-agent session runtime. */
export class EDARuntime extends Context.Service<EDARuntime, EDARuntimeShape>()(
  "@effect-durable-agent/EDARuntime",
) {
  static readonly Live = (config: EDARuntimeConfig) =>
    Layer.effect(EDARuntime, makeLiveRuntime(config));
}

const makeLiveRuntime = (config: EDARuntimeConfig) =>
  Effect.gen(function* () {
    const sessionState = yield* SessionState;
    const query = yield* EDASessionQuery;

    const runInput = {
      modelSelection: config.modelSelection,
      ...(config.maxToolCallsPerRun === undefined
        ? {}
        : { maxToolCallsPerRun: config.maxToolCallsPerRun }),
      ...(config.systemPrompt === undefined ? {} : { systemPrompt: config.systemPrompt }),
    };
    yield* sessionState.start(runInput);

    const blockOnCommand = Effect.fn(function* (
      commandId: CommandId,
      afterSeq: SequenceNumber = SequenceNumber.make(0),
    ) {
      yield* annotateEdaSpan({ "eda.command.id": commandId, "eda.seq.after": afterSeq });
      return yield* Effect.scoped(
        Effect.gen(function* () {
          const events = yield* query.eventsAfter(afterSeq);
          const terminal = yield* events.pipe(
            Stream.filter(isCommandTerminalFor(commandId)),
            Stream.take(1),
            Stream.map(toCommittedCommandTerminal),
            Stream.runCollect,
            Effect.map((events) => events[0]),
          );
          return terminal === undefined
            ? yield* Effect.die(new Error("Expected command terminal event"))
            : terminal;
        }),
      );
    });

    const submit = Effect.fn(function* (input: EDACommand | ReadonlyArray<EDASubmittable>) {
      const items = Array.isArray(input) ? input : [input as EDACommand];
      yield* annotateEdaSpan({
        "eda.command.submittable_count": items.length,
        "eda.command.count": items.filter((item) => "_tag" in item).length,
      });
      const committed = Array.isArray(input)
        ? yield* sessionState.submitBatch(input)
        : [yield* sessionState.admitCommand(input as EDACommand)];
      yield* annotateEdaSpan(committedBatchAttributes(committed));
      return Array.isArray(input) ? committed : committed[0]!;
    }) as EDARuntimeSubmit;

    return {
      registry: sessionState.registry,
      sessionAtoms: sessionState.sessionAtoms,
      runRequestOutcome: query.runRequestOutcome,
      grantRun: (command: GrantRunCommand) => sessionState.grantRun(command, runInput),
      grantLease: (grant: EDALeaseGrantInput) => sessionState.grantLease(grant, runInput),
      reconcileAwaitingLease: () => sessionState.reconcileAwaitingLease(runInput),
      retryRunSchedulingDelivery: () => sessionState.retryRunSchedulingDelivery(),
      submit,
      decide: <Input, Result, Rejection>(
        decider: EDADecider<string, Input, Result, Rejection>,
        input: Input,
      ) => sessionState.decide(decider, input),
      blockOnCommand,
      submitAndBlock: Effect.fn(function* (command: EDACommand) {
        yield* annotateEdaSpan({
          "eda.command.kind": command._tag,
          "eda.command.id": command.commandId,
          "eda.command.disposition": "disposition" in command ? command.disposition : undefined,
        });
        const admitted = yield* sessionState.admitCommand(command);
        return yield* blockOnCommand(commandIdFromCommandAdmitted(admitted), admitted.position.seq);
      }),
      snapshot: () => query.snapshot(),
      eventsAfter: (afterSeq: SequenceNumber) => query.eventsAfter(afterSeq),
      readEventPage: (afterSeq: SequenceNumber, limit: number) =>
        query.readEventPage(afterSeq, limit),
    };
  });

const isCommandTerminalFor =
  (commandId: CommandId) =>
  (
    event: PositionedEvent,
  ): event is PositionedEvent & { readonly event: EDACommandTerminalEvent } => {
    if (
      !Schema.is(CommandCompletedEvent)(event.event) &&
      !Schema.is(CommandFailedEvent)(event.event) &&
      !Schema.is(CommandCancelledEvent)(event.event)
    ) {
      return false;
    }
    return event.event.payload.commandId === commandId;
  };

const toCommittedCommandTerminal = (
  event: PositionedEvent & { readonly event: EDACommandTerminalEvent },
): CommittedCommandTerminalEvent => ({
  position: durablePosition(event.position.seq),
  event: event.event,
});

const commandIdFromCommandAdmitted = (committed: CommittedDurableEvent): CommandId => {
  const commandId =
    committed.event.type === "CommandAdmitted"
      ? committed.event.payload.command.commandId
      : undefined;
  if (commandId === undefined) {
    throw new Error("CommandAdmitted event is missing a framework commandId");
  }
  return commandId;
};
