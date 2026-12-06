import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as Prompt from "effect/ai/Prompt";
import * as Response from "effect/ai/Response";
import { describe, expect, it } from "vite-plus/test";

import {
  CancelPendingMessageCommand,
  StopTurnCommand,
  SubmitMessageCommand,
} from "../types/commands";
import { CommandId, LeaseRequestId, LeaseToken, SequenceNumber, SessionId } from "../types/core";
import { projectBatches, testDefinition } from "../transcript/transcript-testkit";
import {
  EDALeaseError,
  EDALeaseMiddleware,
  type EDALeaseAcquireContext,
  type EDALeaseCancelWaiterInput,
  type EDALeaseReleaseInput,
} from "./middleware";
import { EDARuntime } from "./runtime";
import { RunSchedulingWakeup } from "./run-scheduling-wakeup";
import { makeEdaTestLayer } from "../testkit/layers";

const SESSION_ID = SessionId.make("018f6bd5-2f2a-7b1e-8f1a-1f2e3d4c5b6a");
const CMD_1 = CommandId.make("018f6bd5-2f2a-7b1e-8f1b-000000000001");
const CMD_2 = CommandId.make("018f6bd5-2f2a-7b1e-8f1b-000000000002");
const STOP_CMD = CommandId.make("018f6bd5-2f2a-7b1e-8f1b-000000000003");
const CANCEL_CMD = CommandId.make("018f6bd5-2f2a-7b1e-8f1b-000000000004");

const modelSelection = { provider: "test", modelId: "test-model" };

const usage = () =>
  new Response.Usage({
    inputTokens: { uncached: undefined, total: 10, cacheRead: undefined, cacheWrite: undefined },
    outputTokens: { total: 5, text: undefined, reasoning: undefined },
  });

const textStream = (text: string) =>
  Stream.make(
    Response.makePart("text-delta", { id: "t-1", delta: text }),
    Response.makePart("finish", { reason: "stop", usage: usage(), response: undefined }),
  );

const submitCmd = (commandId: CommandId, text: string) =>
  new SubmitMessageCommand({
    commandId,
    disposition: "queue",
    content: [Prompt.textPart({ text })],
  });

const waitUntil = <A>(check: Effect.Effect<A | undefined>, maxPolls = 200): Effect.Effect<A> =>
  Effect.gen(function* () {
    for (let i = 0; i < maxPolls; i++) {
      const value = yield* check;
      if (value !== undefined) return value;
      yield* Effect.yieldNow;
    }
    return yield* Effect.die(new Error("Timed out waiting for condition"));
  });

describe("EDALeaseMiddleware", () => {
  it("fast-path Granted commits zero RunScheduling* events, zero alarm writes, records leaseToken, and releases on RunCompleted", async () => {
    const acquired: Array<EDALeaseAcquireContext> = [];
    const released: Array<EDALeaseReleaseInput> = [];
    const wakeupCalls: Array<boolean> = [];
    const token = LeaseToken.make(42);

    const leaseMiddleware = EDALeaseMiddleware.make({
      acquire: (ctx) => {
        acquired.push(ctx);
        return Effect.succeed({
          _tag: "Granted",
          requestId: ctx.requestId,
          leaseToken: token,
        });
      },
      release: (input) => {
        released.push(input);
        return Effect.void;
      },
      cancelWaiter: () => Effect.void,
    });

    const layer = EDARuntime.Live({ modelSelection }).pipe(
      Layer.provideMerge(
        makeEdaTestLayer({
          sessionId: SESSION_ID,
          parts: [textStream("fast-path ok")],
          leaseMiddleware,
          runSchedulingWakeupLayer: Layer.succeed(RunSchedulingWakeup, {
            setPending: (pending) =>
              Effect.sync(() => {
                wakeupCalls.push(pending);
              }),
          }),
        }),
      ),
    );

    const { events, terminal, snapshot } = await Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        // Clear startup reconcile(false) so we measure only post-submit writes.
        wakeupCalls.length = 0;
        const terminal = yield* runtime.submitAndBlock(submitCmd(CMD_1, "hello"));
        yield* waitUntil(Effect.sync(() => (released.length >= 1 ? true : undefined)));
        const snapshot = yield* runtime.snapshot();
        const replay = yield* runtime.eventsAfter(SequenceNumber.make(0));
        const events = Array.from(
          yield* replay.pipe(Stream.take(snapshot.state.lastSeq), Stream.runCollect),
        );
        return { events, terminal, snapshot };
      }),
    ).pipe(Effect.provide(layer), Effect.runPromise);

    expect(terminal.event.type).toBe("CommandCompleted");
    expect(acquired).toHaveLength(1);
    expect(acquired[0]?.requestId).toBe(1);
    expect(wakeupCalls).toEqual([]);
    const types = events.map((e) => e.event.type);
    expect(types).not.toContain("RunSchedulingRequested");
    expect(types).not.toContain("RunSchedulingDelivered");
    expect(types).not.toContain("RunSchedulingGranted");
    expect(types).not.toContain("RunLeaseAwaited");
    const runStarted = events.find((e) => e.event.type === "RunStarted");
    expect(runStarted?.event.type).toBe("RunStarted");
    if (runStarted?.event.type === "RunStarted") {
      expect(runStarted.event.payload.leaseToken).toBe(42);
      expect(runStarted.event.payload.leaseRequestId).toBe(1);
      expect(snapshot.state.runs.get(runStarted.event.payload.runId)?.leaseToken).toBe(42);
      expect(released).toEqual([
        {
          sessionId: SESSION_ID,
          leaseToken: 42,
          runId: runStarted.event.payload.runId,
          commandId: CMD_1,
          reason: "run-completed",
        },
      ]);
    }
    expect(snapshot.state.lastLeaseRequestId).toBe(1);
    expect(snapshot.state.awaitingLease).toBeUndefined();
  });

  it("contended Wait separates AwaitingLease from queuedCommands/pendingQueue, projects AwaitingLease in transcript, queues follow-ups behind it, and drains on grantLease", async () => {
    const released: Array<EDALeaseReleaseInput> = [];
    const wakeupCalls: Array<boolean> = [];
    const acquiredReqs: Array<{ readonly commandId: CommandId; readonly requestId: number }> = [];

    const leaseMiddleware = EDALeaseMiddleware.make({
      acquire: (ctx) => {
        acquiredReqs.push({ commandId: ctx.commandId, requestId: ctx.requestId });
        if (ctx.commandId === CMD_1) {
          return Effect.succeed({
            _tag: "Wait",
            requestId: ctx.requestId,
            position: 2,
            reason: "owner-limit",
          });
        }
        return Effect.succeed({
          _tag: "Granted",
          requestId: ctx.requestId,
          leaseToken: LeaseToken.make(200),
        });
      },
      release: (input) => {
        released.push(input);
        return Effect.void;
      },
      cancelWaiter: () => Effect.void,
    });

    const layer = EDARuntime.Live({ modelSelection }).pipe(
      Layer.provideMerge(
        makeEdaTestLayer({
          sessionId: SESSION_ID,
          parts: [textStream("first answer"), textStream("second answer")],
          leaseMiddleware,
          runSchedulingWakeupLayer: Layer.succeed(RunSchedulingWakeup, {
            setPending: (pending) =>
              Effect.sync(() => {
                wakeupCalls.push(pending);
              }),
          }),
        }),
      ),
    );

    const outcome = await Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        wakeupCalls.length = 0;

        yield* runtime.submit(submitCmd(CMD_1, "first"));
        const awaitingSnap = yield* waitUntil(
          runtime
            .snapshot()
            .pipe(Effect.map((s) => (s.state.awaitingLease !== undefined ? s : undefined))),
        );

        // Strict separation: AwaitingLease is excluded from queuedCommands and pendingQueue
        expect(awaitingSnap.state.awaitingLease).toMatchObject({
          commandId: CMD_1,
          requestId: 1,
          reason: "owner-limit",
          details: { position: 2 },
        });
        expect(awaitingSnap.state.commandQueues.awaitingLease?.commandId).toBe(CMD_1);
        expect(awaitingSnap.state.commandQueues.queuedCommands).toEqual([]);
        expect(awaitingSnap.state.commandQueues.pendingQueue).toEqual([]);
        expect(wakeupCalls).toEqual([]);

        // Verify transcript projects first-class AwaitingLease state (distinct from Pending)
        const awaitingEvents = Array.from(
          yield* (yield* runtime.eventsAfter(SequenceNumber.make(0))).pipe(
            Stream.take(awaitingSnap.state.lastSeq),
            Stream.runCollect,
          ),
        );
        const projected = projectBatches(testDefinition(), [awaitingEvents]);
        const userRecord = projected.records.get(`user:${CMD_1}`);
        expect(userRecord?.kind === "user" && userRecord.state).toEqual({
          _tag: "AwaitingLease",
          requestId: 1,
          reason: "owner-limit",
          details: { position: 2 },
        });

        // Submit follow-up while CMD_1 is AwaitingLease: enters queuedCommands + pendingQueue
        yield* runtime.submit(submitCmd(CMD_2, "second"));
        const withFollowUp = yield* runtime.snapshot();
        expect(withFollowUp.state.commandQueues.awaitingLease?.commandId).toBe(CMD_1);
        expect(withFollowUp.state.commandQueues.queuedCommands.map((c) => c.commandId)).toEqual([
          CMD_2,
        ]);
        expect(withFollowUp.state.commandQueues.pendingQueue.map((m) => m.commandId)).toEqual([
          CMD_2,
        ]);

        // Coordinator pushes grantLease(unblock) for CMD_1
        const grantResult = yield* runtime.grantLease({
          sessionId: SESSION_ID,
          commandId: CMD_1,
          requestId: LeaseRequestId.make(1),
          leaseToken: LeaseToken.make(100),
        });
        expect(grantResult).toEqual({ _tag: "Accepted" });

        const t1 = yield* runtime.blockOnCommand(CMD_1);
        const t2 = yield* runtime.blockOnCommand(CMD_2);
        yield* waitUntil(Effect.sync(() => (released.length >= 2 ? true : undefined)));
        return { t1, t2 };
      }),
    ).pipe(Effect.provide(layer), Effect.runPromise);

    expect(outcome.t1.event.type).toBe("CommandCompleted");
    expect(outcome.t2.event.type).toBe("CommandCompleted");
    expect(acquiredReqs).toEqual([
      { commandId: CMD_1, requestId: 1 },
      { commandId: CMD_2, requestId: 2 },
    ]);
    expect(released.map((r) => r.leaseToken)).toEqual([100, 200]);
  });

  it("StopTurn while Acquiring executes immediately outside controlGate and CAS-aborts late Granted with release", async () => {
    const acquireStarted = Effect.runSync(Deferred.make<void>());
    const releaseAcquire = Effect.runSync(Deferred.make<void>());
    const released: Array<EDALeaseReleaseInput> = [];

    const leaseMiddleware = EDALeaseMiddleware.make({
      acquire: (ctx) =>
        Effect.gen(function* () {
          yield* Deferred.succeed(acquireStarted, undefined);
          yield* Deferred.await(releaseAcquire);
          return {
            _tag: "Granted" as const,
            requestId: ctx.requestId,
            leaseToken: LeaseToken.make(77),
          };
        }),
      release: (input) => {
        released.push(input);
        return Effect.void;
      },
      cancelWaiter: () => Effect.void,
    });

    const layer = EDARuntime.Live({ modelSelection }).pipe(
      Layer.provideMerge(
        makeEdaTestLayer({
          sessionId: SESSION_ID,
          parts: [textStream("must never run")],
          leaseMiddleware,
        }),
      ),
    );

    const events = await Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        yield* runtime.submit(submitCmd(CMD_1, "cancel while acquiring"));
        yield* Deferred.await(acquireStarted);

        // StopTurn executes immediately while acquire() is still blocked!
        const stopTerminal = yield* runtime.submitAndBlock(
          new StopTurnCommand({ commandId: STOP_CMD }),
        );
        expect(stopTerminal.event.type).toBe("CommandCompleted");
        const cmd1Terminal = yield* runtime.blockOnCommand(CMD_1);
        expect(cmd1Terminal.event.type).toBe("CommandCancelled");

        // Now resolve in-flight acquire() with Granted(77): CAS must fail and release(77)
        yield* Deferred.succeed(releaseAcquire, undefined);
        yield* waitUntil(Effect.sync(() => (released.length > 0 ? released[0] : undefined)));

        const snap = yield* runtime.snapshot();
        return Array.from(
          yield* (yield* runtime.eventsAfter(SequenceNumber.make(0))).pipe(
            Stream.take(snap.state.lastSeq),
            Stream.runCollect,
          ),
        );
      }),
    ).pipe(Effect.provide(layer), Effect.runPromise);

    expect(events.some((e) => e.event.type === "RunStarted")).toBe(false);
    expect(released).toEqual([
      {
        sessionId: SESSION_ID,
        leaseToken: 77,
        commandId: CMD_1,
        reason: "cas-aborted",
      },
    ]);
  });

  it("StopTurn and CancelPendingMessage while AwaitingLease call cancelWaiter and reject late grantLease with release", async () => {
    const cancelledWaiters: Array<EDALeaseCancelWaiterInput> = [];
    const released: Array<EDALeaseReleaseInput> = [];

    const leaseMiddleware = EDALeaseMiddleware.make({
      acquire: (ctx) =>
        Effect.succeed({
          _tag: "Wait",
          requestId: ctx.requestId,
          position: 1,
        }),
      release: (input) => {
        released.push(input);
        return Effect.void;
      },
      cancelWaiter: (input) => {
        cancelledWaiters.push(input);
        return Effect.void;
      },
    });

    const layer = EDARuntime.Live({ modelSelection }).pipe(
      Layer.provideMerge(
        makeEdaTestLayer({
          sessionId: SESSION_ID,
          parts: [textStream("never")],
          leaseMiddleware,
        }),
      ),
    );

    await Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;

        // 1. StopTurn while AwaitingLease
        yield* runtime.submit(submitCmd(CMD_1, "stop me"));
        yield* waitUntil(
          runtime
            .snapshot()
            .pipe(Effect.map((s) => (s.state.awaitingLease?.commandId === CMD_1 ? s : undefined))),
        );
        const stopRes = yield* runtime.submitAndBlock(new StopTurnCommand({ commandId: STOP_CMD }));
        expect(stopRes.event.type).toBe("CommandCompleted");
        expect((yield* runtime.blockOnCommand(CMD_1)).event.type).toBe("CommandCancelled");
        yield* waitUntil(Effect.sync(() => (cancelledWaiters.length >= 1 ? true : undefined)));
        expect(cancelledWaiters).toContainEqual({
          sessionId: SESSION_ID,
          requestId: 1,
          commandId: CMD_1,
        });

        // Late grantLease for cancelled CMD_1 must be rejected and release token 88
        const lateGrant1 = yield* runtime.grantLease({
          sessionId: SESSION_ID,
          commandId: CMD_1,
          requestId: LeaseRequestId.make(1),
          leaseToken: LeaseToken.make(88),
        });
        expect(lateGrant1).toEqual({ _tag: "Rejected", reason: "cancelled" });
        expect(released).toContainEqual({
          sessionId: SESSION_ID,
          leaseToken: 88,
          commandId: CMD_1,
          reason: "stale-unblock",
        });

        // 2. CancelPendingMessage while AwaitingLease
        yield* runtime.submit(submitCmd(CMD_2, "cancel my message"));
        const awaiting2 = yield* waitUntil(
          runtime
            .snapshot()
            .pipe(Effect.map((s) => (s.state.awaitingLease?.commandId === CMD_2 ? s : undefined))),
        );
        const msg2 = Array.from(awaiting2.state.messages.values()).find(
          (m) => m._tag === "User" && m.commandId === CMD_2,
        );
        if (msg2 === undefined) throw new Error("expected msg2");
        const cancelRes = yield* runtime.submitAndBlock(
          new CancelPendingMessageCommand({
            commandId: CANCEL_CMD,
            messageId: msg2.messageId,
            reason: "user-cancel",
          }),
        );
        expect(cancelRes.event.type).toBe("CommandCompleted");
        expect((yield* runtime.blockOnCommand(CMD_2)).event.type).toBe("CommandCancelled");
        yield* waitUntil(Effect.sync(() => (cancelledWaiters.length >= 2 ? true : undefined)));
        expect(cancelledWaiters).toContainEqual({
          sessionId: SESSION_ID,
          requestId: 2,
          commandId: CMD_2,
        });

        const lateGrant2 = yield* runtime.grantLease({
          sessionId: SESSION_ID,
          commandId: CMD_2,
          requestId: LeaseRequestId.make(2),
          leaseToken: LeaseToken.make(89),
        });
        expect(lateGrant2).toEqual({ _tag: "Rejected", reason: "cancelled" });
        expect(released).toContainEqual({
          sessionId: SESSION_ID,
          leaseToken: 89,
          commandId: CMD_2,
          reason: "stale-unblock",
        });
      }),
    ).pipe(Effect.provide(layer), Effect.runPromise);
  });

  it("handles grantLease racing ahead of acquire() returning Wait and idempotent duplicate grantLease", async () => {
    const acquireStarted = Effect.runSync(Deferred.make<void>());
    const releaseAcquireWait = Effect.runSync(Deferred.make<void>());
    const streamGate = Effect.runSync(Deferred.make<void>());
    const released: Array<EDALeaseReleaseInput> = [];
    const cancelledWaiters: Array<EDALeaseCancelWaiterInput> = [];

    const leaseMiddleware = EDALeaseMiddleware.make({
      acquire: (ctx) =>
        Effect.gen(function* () {
          yield* Deferred.succeed(acquireStarted, undefined);
          yield* Deferred.await(releaseAcquireWait);
          return { _tag: "Wait" as const, requestId: ctx.requestId };
        }),
      release: (input) => {
        released.push(input);
        return Effect.void;
      },
      cancelWaiter: (input) => {
        cancelledWaiters.push(input);
        return Effect.void;
      },
    });

    const gatedStream = Stream.unwrap(
      Deferred.await(streamGate).pipe(Effect.as(textStream("raced ok"))),
    );

    const layer = EDARuntime.Live({ modelSelection }).pipe(
      Layer.provideMerge(
        makeEdaTestLayer({
          sessionId: SESSION_ID,
          parts: [gatedStream],
          leaseMiddleware,
        }),
      ),
    );

    const { terminal, events } = await Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        yield* runtime.submit(submitCmd(CMD_1, "race me"));
        yield* Deferred.await(acquireStarted);

        // Unblock arrives BEFORE acquire() returns Wait!
        const firstGrant = yield* runtime.grantLease({
          sessionId: SESSION_ID,
          commandId: CMD_1,
          requestId: LeaseRequestId.make(1),
          leaseToken: LeaseToken.make(55),
        });
        expect(firstGrant).toEqual({ _tag: "Accepted" });

        // Idempotent duplicate grantLease with same leaseToken while run is active
        const duplicateGrant = yield* runtime.grantLease({
          sessionId: SESSION_ID,
          commandId: CMD_1,
          requestId: LeaseRequestId.make(1),
          leaseToken: LeaseToken.make(55),
        });
        expect(duplicateGrant).toEqual({ _tag: "Accepted" });
        expect(released).toEqual([]);

        // Now let acquire() return Wait -> must NOT emit RunLeaseAwaited or cancelWaiter!
        yield* Deferred.succeed(releaseAcquireWait, undefined);
        yield* Effect.yieldNow;
        yield* Effect.yieldNow;
        expect(cancelledWaiters).toEqual([]);

        // Release model stream to complete the run
        yield* Deferred.succeed(streamGate, undefined);
        const terminal = yield* runtime.blockOnCommand(CMD_1);
        yield* waitUntil(Effect.sync(() => (released.length >= 1 ? true : undefined)));
        const snap = yield* runtime.snapshot();
        const events = Array.from(
          yield* (yield* runtime.eventsAfter(SequenceNumber.make(0))).pipe(
            Stream.take(snap.state.lastSeq),
            Stream.runCollect,
          ),
        );
        return { terminal, events };
      }),
    ).pipe(Effect.provide(layer), Effect.runPromise);

    expect(terminal.event.type).toBe("CommandCompleted");
    expect(events.filter((e) => e.event.type === "RunStarted")).toHaveLength(1);
    expect(events.some((e) => e.event.type === "RunLeaseAwaited")).toBe(false);
    expect(released).toHaveLength(1);
    expect(released[0]?.leaseToken).toBe(55);
  });

  it("crash recovery while AwaitingLease(req1) emits RunLeaseCancelled, re-acquires with req2 > req1 without incrementing consecutiveRecoveries, and rejects stale grantLease(req1)", async () => {
    const acquired1: Array<number> = [];
    const firstLease = EDALeaseMiddleware.make({
      acquire: (ctx) => {
        acquired1.push(ctx.requestId);
        return Effect.succeed({ _tag: "Wait", requestId: ctx.requestId });
      },
      release: () => Effect.void,
      cancelWaiter: () => Effect.void,
    });

    const firstLayer = EDARuntime.Live({ modelSelection }).pipe(
      Layer.provideMerge(
        makeEdaTestLayer({
          sessionId: SESSION_ID,
          parts: [textStream("unused")],
          leaseMiddleware: firstLease,
        }),
      ),
    );

    const crashedEvents = await Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        yield* runtime.submit(submitCmd(CMD_1, "recover my lease wait"));
        const snap = yield* waitUntil(
          runtime
            .snapshot()
            .pipe(Effect.map((s) => (s.state.awaitingLease?.requestId === 1 ? s : undefined))),
        );
        return Array.from(
          yield* (yield* runtime.eventsAfter(SequenceNumber.make(0))).pipe(
            Stream.take(snap.state.lastSeq),
            Stream.runCollect,
          ),
        ).map((e) => e.event);
      }),
    ).pipe(Effect.provide(firstLayer), Effect.runPromise);

    expect(acquired1).toEqual([1]);

    // Restart over persisted events (simulating DO crash + cold start)
    const acquired2: Array<number> = [];
    const released2: Array<EDALeaseReleaseInput> = [];
    const secondLease = EDALeaseMiddleware.make({
      acquire: (ctx) => {
        acquired2.push(ctx.requestId);
        return Effect.succeed({ _tag: "Wait", requestId: ctx.requestId });
      },
      release: (input) => {
        released2.push(input);
        return Effect.void;
      },
      cancelWaiter: () => Effect.void,
    });

    const secondLayer = EDARuntime.Live({ modelSelection }).pipe(
      Layer.provideMerge(
        makeEdaTestLayer({
          sessionId: SESSION_ID,
          seedEvents: crashedEvents,
          ids: Array.from(
            { length: 200 },
            (_, i) => `018f6bd5-2f2a-7b1e-8f20-${String(i + 1).padStart(12, "0")}`,
          ),
          parts: [textStream("recovered after restart")],
          leaseMiddleware: secondLease,
        }),
      ),
    );

    const { events, terminal, consecutiveRecoveries } = await Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        const afterRestart = yield* waitUntil(
          runtime
            .snapshot()
            .pipe(Effect.map((s) => (s.state.awaitingLease?.requestId === 2 ? s : undefined))),
        );
        const consecutiveRecoveries = afterRestart.state.commands.get(CMD_1)?.consecutiveRecoveries;

        // Stale pre-crash unblock for req1 MUST be rejected and release tok1
        const staleGrant = yield* runtime.grantLease({
          sessionId: SESSION_ID,
          commandId: CMD_1,
          requestId: LeaseRequestId.make(1),
          leaseToken: LeaseToken.make(101),
        });
        expect(staleGrant).toEqual({ _tag: "Rejected", reason: "stale" });
        expect(released2).toContainEqual({
          sessionId: SESSION_ID,
          leaseToken: 101,
          commandId: CMD_1,
          reason: "stale-unblock",
        });

        // Fresh grant for req2 succeeds
        const freshGrant = yield* runtime.grantLease({
          sessionId: SESSION_ID,
          commandId: CMD_1,
          requestId: LeaseRequestId.make(2),
          leaseToken: LeaseToken.make(102),
        });
        expect(freshGrant).toEqual({ _tag: "Accepted" });

        const terminal = yield* runtime.blockOnCommand(CMD_1);
        yield* waitUntil(Effect.sync(() => (released2.length >= 2 ? true : undefined)));
        const snap = yield* runtime.snapshot();
        const events = Array.from(
          yield* (yield* runtime.eventsAfter(SequenceNumber.make(0))).pipe(
            Stream.take(snap.state.lastSeq),
            Stream.runCollect,
          ),
        );
        return { events, terminal, consecutiveRecoveries };
      }),
    ).pipe(Effect.provide(secondLayer), Effect.runPromise);

    expect(acquired2).toEqual([2]);
    expect(consecutiveRecoveries).toBeUndefined();
    expect(terminal.event.type).toBe("CommandCompleted");
    expect(
      events.some(
        (e) =>
          e.event.type === "RunLeaseCancelled" &&
          e.event.payload.requestId === 1 &&
          e.event.payload.reason === "runtime-restart",
      ),
    ).toBe(true);
    expect(released2.map((r) => r.leaseToken)).toEqual([101, 102]);
  });

  it("recovers from transient EDALeaseError via retry and one-shot wakeup alarm without stranding", async () => {
    let attempts = 0;
    const wakeupCalls: Array<boolean> = [];
    const released: Array<EDALeaseReleaseInput> = [];

    const leaseMiddleware = EDALeaseMiddleware.make({
      acquire: (ctx) => {
        attempts += 1;
        // Fail all 3 inline attempts for requestId 1, succeed on requestId 2 after alarm wakeup!
        if (ctx.requestId === 1) {
          return Effect.fail(new EDALeaseError({ message: "coordinator temporarily unreachable" }));
        }
        return Effect.succeed({
          _tag: "Granted",
          requestId: ctx.requestId,
          leaseToken: LeaseToken.make(300),
        });
      },
      release: (input) => {
        released.push(input);
        return Effect.void;
      },
      cancelWaiter: () => Effect.void,
    });

    const layer = EDARuntime.Live({ modelSelection }).pipe(
      Layer.provideMerge(
        makeEdaTestLayer({
          sessionId: SESSION_ID,
          parts: [textStream("recovered after transient error")],
          leaseMiddleware,
          runSchedulingWakeupLayer: Layer.succeed(RunSchedulingWakeup, {
            setPending: (pending) =>
              Effect.sync(() => {
                wakeupCalls.push(pending);
              }),
          }),
        }),
      ),
    );

    const terminal = await Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        wakeupCalls.length = 0;

        yield* runtime.submit(submitCmd(CMD_1, "transient failure"));
        const awaiting = yield* waitUntil(
          runtime
            .snapshot()
            .pipe(
              Effect.map((s) =>
                s.state.awaitingLease?.reason === "lease-acquire-retry" ? s : undefined,
              ),
            ),
        );
        expect(awaiting.state.awaitingLease?.requestId).toBe(1);
        expect(attempts).toBe(3); // 1 initial + 2 retries
        expect(wakeupCalls).toContain(true);

        // Simulate host one-shot alarm firing -> clears AwaitingLease and re-acquires with requestId 2!
        const waiter = yield* Effect.forkChild(runtime.blockOnCommand(CMD_1));
        yield* runtime.retryRunSchedulingDelivery();
        const result = yield* Fiber.join(waiter);
        yield* waitUntil(Effect.sync(() => (released.length >= 1 ? true : undefined)));
        return result;
      }),
    ).pipe(Effect.provide(layer), Effect.runPromise);

    expect(terminal.event.type).toBe("CommandCompleted");
    expect(attempts).toBe(4);
    expect(wakeupCalls.at(-1)).toBe(false);
    expect(released.map((r) => r.leaseToken)).toEqual([300]);
  });

  it("CancelPendingMessage while Acquiring executes immediately and calls cancelWaiter on late Wait", async () => {
    const acquireStarted = Effect.runSync(Deferred.make<void>());
    const releaseAcquire = Effect.runSync(Deferred.make<void>());
    const cancelledWaiters: Array<EDALeaseCancelWaiterInput> = [];

    const leaseMiddleware = EDALeaseMiddleware.make({
      acquire: (ctx) =>
        Effect.gen(function* () {
          yield* Deferred.succeed(acquireStarted, undefined);
          yield* Deferred.await(releaseAcquire);
          return { _tag: "Wait" as const, requestId: ctx.requestId };
        }),
      release: () => Effect.void,
      cancelWaiter: (input) => {
        cancelledWaiters.push(input);
        return Effect.void;
      },
    });

    const layer = EDARuntime.Live({ modelSelection }).pipe(
      Layer.provideMerge(
        makeEdaTestLayer({
          sessionId: SESSION_ID,
          parts: [textStream("never")],
          leaseMiddleware,
        }),
      ),
    );

    const snapshot = await Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        yield* runtime.submit(submitCmd(CMD_1, "cancel while acquiring"));
        yield* Deferred.await(acquireStarted);

        const snap = yield* runtime.snapshot();
        const msg = Array.from(snap.state.messages.values()).find(
          (m) => m._tag === "User" && m.commandId === CMD_1,
        );
        if (msg === undefined) throw new Error("expected submitted message");

        const cancelRes = yield* runtime.submitAndBlock(
          new CancelPendingMessageCommand({
            commandId: CANCEL_CMD,
            messageId: msg.messageId,
            reason: "user-cancel",
          }),
        );
        expect(cancelRes.event.type).toBe("CommandCompleted");
        expect((yield* runtime.blockOnCommand(CMD_1)).event.type).toBe("CommandCancelled");

        yield* Deferred.succeed(releaseAcquire, undefined);
        yield* waitUntil(Effect.sync(() => (cancelledWaiters.length >= 1 ? true : undefined)));
        return yield* runtime.snapshot();
      }),
    ).pipe(Effect.provide(layer), Effect.runPromise);

    expect(snapshot.state.awaitingLease).toBeUndefined();
    expect(cancelledWaiters).toEqual([
      {
        sessionId: SESSION_ID,
        requestId: 1,
        commandId: CMD_1,
      },
    ]);
  });
});
