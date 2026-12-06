import * as Schema from "effect/Schema";
import * as Tool from "effect/ai/Tool";
import { makeEDAToolkit } from "./tool-registry";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as Response from "effect/ai/Response";
import { Atom } from "effect/reactivity";
import { describe, expect, it } from "vite-plus/test";
import {
  SESSION_ID,
  COMMAND_ID,
  command,
  modelSelection,
  usage,
} from "./session-state-control-testkit";
import { SessionId, CommandId, EventId } from "../types/core";
import { DurableEventEnvelope, UnixEpochMillis, schemaV1 } from "../types/events";
import { EDARuntime } from "./runtime";
import { SessionState } from "./session-state";
import { sessionAtoms } from "./session-atoms";
import { makeEdaTestLayer } from "../testkit/layers";
import { sequentialUuidV7 } from "./id-generator";

const sessionId = SessionId.make(SESSION_ID);
const appFact = (type: string, index: number) =>
  DurableEventEnvelope.make({
    sessionId,
    eventId: EventId.make(sequentialUuidV7(8000 + index)),
    type,
    namespace: "test",
    durability: "durable",
    schemaVersion: schemaV1,
    createdAtMs: UnixEpochMillis.make(1),
    payload: {},
  });
const finish = Stream.make(
  Response.makePart("finish", { reason: "stop", usage: usage(), response: undefined }),
);

describe("policy middleware", () => {
  it("defers dispatch and then wraps the run and turn boundaries in registration order", async () => {
    const order: string[] = [],
      batches: string[][] = [];
    let defer = true,
      calls = 0;
    const layer = makeEdaTestLayer({
      sessionId,
      parts: finish,
      onStreamText: () => {
        calls++;
      },
      wrapStore: (store) => ({
        ...store,
        append: (batch) => {
          batches.push(batch.entries.map((e) => e.event.type));
          return store.append(batch);
        },
      }),
      policyMiddleware: [
        {
          wrapDispatch: (_ctx, next) => (defer ? { _tag: "DeferDispatch" } : next()),
          wrapRunStart: (ctx, next) => {
            expect(ctx.registry.get(sessionAtoms.reducedState)).toBe(ctx.state);
            order.push("outer enter");
            const decision = next();
            order.push("outer exit");
            return { ...decision, events: [appFact("Start", 1)] };
          },
          wrapTurnContinuation: (ctx, next) => {
            expect(ctx.state.turns.get(ctx.turnId)?.terminal?._tag).toBe("Completed");
            expect(next()._tag).toBe("CompleteRun");
            return { _tag: "FailRun", error: { message: "policy" }, events: [appFact("End", 2)] };
          },
        },
        {
          wrapRunStart: (_ctx, next) => {
            order.push("inner");
            return next();
          },
        },
      ],
    });
    await Effect.runPromise(
      Effect.gen(function* () {
        const state = yield* SessionState;
        yield* state.admitCommand(command);
        yield* state.drainReadyWork({ modelSelection });
        expect(calls).toBe(0);
        expect((yield* state.snapshot()).runs.size).toBe(0);
        defer = false;
        const runtime = yield* EDARuntime;
        yield* runtime.submit([appFact("Resume", 4)]);
        const terminal = yield* runtime.blockOnCommand(CommandId.make(COMMAND_ID));
        expect(terminal.event.type).toBe("CommandFailed");
      }).pipe(Effect.provide(EDARuntime.Live({ modelSelection }).pipe(Layer.provideMerge(layer)))),
    );
    expect(calls).toBe(1);
    expect(order).toEqual(["outer enter", "inner", "outer exit"]);
    expect(batches.some((b) => b.includes("RunStarted") && b.includes("Start"))).toBe(true);
    expect(batches.some((b) => b.includes("RunFailed") && b.includes("End"))).toBe(true);
  });

  it.each(["CancelCommand", "CompleteCommand"] as const)(
    "handles %s without opening inference",
    async (tag) => {
      let calls = 0;
      const layer = makeEdaTestLayer({
        sessionId,
        parts: finish,
        onStreamText: () => {
          calls++;
        },
        policyMiddleware: [
          {
            wrapRunStart: () => ({ _tag: tag, reason: "handoff", events: [appFact("Handoff", 1)] }),
          },
        ],
      });
      await Effect.runPromise(
        Effect.gen(function* () {
          const runtime = yield* EDARuntime;
          const terminal = yield* runtime.submitAndBlock(command);
          expect(terminal.event.type).toBe(
            tag === "CancelCommand" ? "CommandCancelled" : "CommandCompleted",
          );
          const derived = Atom.make((get) => [
            get(runtime.sessionAtoms.pendingSteers).length,
            get(runtime.sessionAtoms.reducerStates).size,
            get(runtime.sessionAtoms.activeLifecycle).runs.size,
          ]);
          expect(runtime.registry.get(derived)).toEqual([0, 0, 0]);
          expect(calls).toBe(0);
        }).pipe(Effect.provide(EDARuntime.Live({ modelSelection }).pipe(Layer.provide(layer)))),
      );
    },
  );

  it("completes a tool-feedback turn with zero follow-up inference", async () => {
    let calls = 0;
    const toolkit = Effect.runSync(
      makeEDAToolkit(
        [Tool.make("end_conversation", { parameters: Schema.Struct({}), success: Schema.String })],
        { end_conversation: () => Effect.succeed("closed") },
      ),
    );
    const layer = makeEdaTestLayer({
      sessionId,
      toolkit,
      parts: Stream.make(
        Response.makePart("tool-call", {
          id: "end",
          name: "end_conversation",
          params: {},
          providerExecuted: false,
        }),
        Response.makePart("finish", { reason: "tool-calls", usage: usage(), response: undefined }),
      ),
      onStreamText: () => {
        calls++;
      },
      policyMiddleware: [
        {
          wrapTurnContinuation: (_ctx, next) => {
            expect(next()._tag).toBe("ContinueWithToolFeedback");
            return { _tag: "CompleteRun", events: [appFact("ConversationEnded", 10)] };
          },
        },
      ],
    });
    await Effect.runPromise(
      Effect.gen(function* () {
        const control = yield* EDARuntime;
        const result = yield* control.submitAndBlock(command);
        expect(result.event.type).toBe("CommandCompleted");
        expect(calls).toBe(1);
      }).pipe(Effect.provide(EDARuntime.Live({ modelSelection }).pipe(Layer.provide(layer)))),
    );
  });

  it("refuses a middleware lifecycle event cleanly without starting a run or crashing the loop", async () => {
    const layer = makeEdaTestLayer({
      sessionId,
      policyMiddleware: [
        {
          wrapRunStart: () => ({
            _tag: "StartRun",
            events: [{ ...appFact("RunStarted", 3), namespace: "effect-durable-agent" }],
          }),
        },
      ],
    });
    await Effect.runPromise(
      Effect.gen(function* () {
        const state = yield* SessionState;
        yield* state.admitCommand(command);
        const drained = yield* state.drainReadyWork({ modelSelection });
        expect(drained.processed).toHaveLength(1);
        const snapshot = yield* state.snapshot();
        expect(snapshot.runs.size).toBe(0);
        expect(snapshot.commands.get(CommandId.make(COMMAND_ID))?.terminal?._tag).toBe("Cancelled");
      }).pipe(Effect.provide(layer)),
    );
  });

  it("exposes rich run-start context and does not strand a completed turn when dispatch defers", async () => {
    let defer = false;
    let seenCommandTag: string | undefined;
    let seenInputCount: number | undefined;
    let continuationCalls = 0;
    const layer = makeEdaTestLayer({
      sessionId,
      parts: finish,
      policyMiddleware: [
        {
          wrapDispatch: (_ctx, next) => (defer ? { _tag: "DeferDispatch" } : next()),
          wrapRunStart: (ctx, next) => {
            seenCommandTag = ctx.command._tag;
            seenInputCount = ctx.inputMessageIds.length;
            // Defer subsequent dispatches while this turn finishes
            defer = true;
            return next();
          },
          wrapTurnContinuation: (_ctx, next) => {
            continuationCalls += 1;
            return next();
          },
        },
      ],
    });
    await Effect.runPromise(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        const terminal = yield* runtime.submitAndBlock(command);
        expect(terminal.event.type).toBe("CommandCompleted");
      }).pipe(Effect.provide(EDARuntime.Live({ modelSelection }).pipe(Layer.provide(layer)))),
    );
    expect(seenCommandTag).toBe("SubmitMessage");
    expect(seenInputCount).toBe(1);
    expect(continuationCalls).toBe(1);
  });

  it("does not strand a completed turn when dispatch returns CancelDispatch for a non-pending command", async () => {
    let cancelActive = false;
    const layer = makeEdaTestLayer({
      sessionId,
      parts: finish,
      policyMiddleware: [
        {
          wrapDispatch: (_ctx, next) =>
            cancelActive
              ? {
                  _tag: "CancelDispatch",
                  commandId: CommandId.make(COMMAND_ID),
                  reason: "already running",
                }
              : next(),
          wrapRunStart: (_ctx, next) => {
            cancelActive = true;
            return next();
          },
        },
      ],
    });
    await Effect.runPromise(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        const terminal = yield* runtime.submitAndBlock(command);
        expect(terminal.event.type).toBe("CommandCompleted");
      }).pipe(Effect.provide(EDARuntime.Live({ modelSelection }).pipe(Layer.provide(layer)))),
    );
  });
});
