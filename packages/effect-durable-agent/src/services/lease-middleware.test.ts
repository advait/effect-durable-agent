import * as Clock from "effect/Clock";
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
  EDAPolicyMiddleware,
  type EDALeaseAcquireContext,
  type EDALeaseCancelWaiterInput,
  type EDALeaseReleaseInput,
} from "./middleware";
import { EDARuntime } from "./runtime";
import { EDASessionStore } from "./session-store";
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

  it("restart while AwaitingLease(req1) keeps req1 on Wait (FIFO preserved), and bumps to req2 on Stale (TTL expiry) rejecting stale req1 grant (Opus B1)", async () => {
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

    // 1. Restart where coordinator still holds req1 -> idempotent acquire(1) returns Wait(1),
    //    ZERO RunLeaseCancelled events, and grantLease(1, tok) is accepted!
    const acquiredKeep: Array<number> = [];
    const releasedKeep: Array<EDALeaseReleaseInput> = [];
    const keepLayer = EDARuntime.Live({ modelSelection }).pipe(
      Layer.provideMerge(
        makeEdaTestLayer({
          sessionId: SESSION_ID,
          seedEvents: crashedEvents,
          ids: Array.from(
            { length: 200 },
            (_, i) => `018f6bd5-2f2a-7b1e-8f1f-${String(i + 1).padStart(12, "0")}`,
          ),
          parts: [textStream("preserved fifo ok")],
          leaseMiddleware: EDALeaseMiddleware.make({
            acquire: (ctx) => {
              acquiredKeep.push(ctx.requestId);
              return Effect.succeed({ _tag: "Wait", requestId: ctx.requestId });
            },
            release: (input) => {
              releasedKeep.push(input);
              return Effect.void;
            },
            cancelWaiter: () => Effect.void,
          }),
        }),
      ),
    );

    const preserved = await Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        yield* waitUntil(Effect.sync(() => (acquiredKeep.length >= 1 ? true : undefined)));
        const snap = yield* runtime.snapshot();
        expect(snap.state.awaitingLease?.requestId).toBe(1);
        const granted = yield* runtime.grantLease({
          sessionId: SESSION_ID,
          commandId: CMD_1,
          requestId: LeaseRequestId.make(1),
          leaseToken: LeaseToken.make(100),
        });
        expect(granted).toEqual({ _tag: "Accepted" });
        const terminal = yield* runtime.blockOnCommand(CMD_1);
        yield* waitUntil(Effect.sync(() => (releasedKeep.length >= 1 ? true : undefined)));
        const after = yield* runtime.snapshot();
        const events = Array.from(
          yield* (yield* runtime.eventsAfter(SequenceNumber.make(0))).pipe(
            Stream.take(after.state.lastSeq),
            Stream.runCollect,
          ),
        );
        return { terminal, events };
      }),
    ).pipe(Effect.provide(keepLayer), Effect.runPromise);

    expect(acquiredKeep).toEqual([1]);
    expect(preserved.terminal.event.type).toBe("CommandCompleted");
    expect(preserved.events.some((e) => e.event.type === "RunLeaseCancelled")).toBe(false);
    expect(releasedKeep.map((r) => r.leaseToken)).toEqual([100]);

    // 2. Restart after coordinator TTL expiry -> acquire(1) returns Stale -> commits
    //    [RunLeaseCancelled(1, "stale"), RunLeaseAwaited(2)] without burning consecutiveRecoveries!
    const acquired2: Array<number> = [];
    const released2: Array<EDALeaseReleaseInput> = [];
    const secondLease = EDALeaseMiddleware.make({
      acquire: (ctx) => {
        acquired2.push(ctx.requestId);
        if (ctx.requestId === 1) {
          return Effect.succeed({ _tag: "Stale", requestId: ctx.requestId });
        }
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
          parts: [textStream("recovered after ttl expiry")],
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
            .pipe(
              Effect.map((s) =>
                s.state.awaitingLease?.requestId === 2 && acquired2.length >= 2 ? s : undefined,
              ),
            ),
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

    expect(acquired2).toEqual([1, 2]);
    expect(consecutiveRecoveries).toBeUndefined();
    expect(terminal.event.type).toBe("CommandCompleted");
    expect(
      events.some(
        (e) =>
          e.event.type === "RunLeaseCancelled" &&
          e.event.payload.requestId === 1 &&
          e.event.payload.reason === "stale",
      ),
    ).toBe(true);
    expect(released2.map((r) => r.leaseToken)).toEqual([101, 102]);
  });

  it("recovers from transient EDALeaseError via retry and one-shot wakeup alarm without stranding", async () => {
    let attempts = 0;
    const requestIds: Array<number> = [];
    const wakeupCalls: Array<boolean> = [];
    const released: Array<EDALeaseReleaseInput> = [];

    const leaseMiddleware = EDALeaseMiddleware.make({
      acquire: (ctx) => {
        attempts += 1;
        requestIds.push(ctx.requestId);
        // Fail all 3 inline attempts, then succeed on alarm wakeup reusing the SAME requestId 1!
        if (attempts <= 3) {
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

        // Simulate host one-shot alarm firing -> reconciles AwaitingLease reusing requestId 1!
        const waiter = yield* Effect.forkChild(runtime.blockOnCommand(CMD_1));
        yield* runtime.retryRunSchedulingDelivery();
        const result = yield* Fiber.join(waiter);
        yield* waitUntil(Effect.sync(() => (released.length >= 1 ? true : undefined)));
        return result;
      }),
    ).pipe(Effect.provide(layer), Effect.runPromise);

    expect(terminal.event.type).toBe("CommandCompleted");
    expect(attempts).toBe(4);
    expect(requestIds).toEqual([1, 1, 1, 1]);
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

  it("Sol #1: does NOT release an active lease when late acquire() returns the SAME leaseToken already started by grantLease()", async () => {
    const acquireStarted = Effect.runSync(Deferred.make<void>());
    const resolveAcquire = Effect.runSync(Deferred.make<void>());
    const streamGate = Effect.runSync(Deferred.make<void>());
    const released: Array<EDALeaseReleaseInput> = [];
    const tok1 = LeaseToken.make(901);

    const leaseMiddleware = EDALeaseMiddleware.make({
      acquire: (ctx) =>
        Effect.gen(function* () {
          yield* Deferred.succeed(acquireStarted, undefined);
          yield* Deferred.await(resolveAcquire);
          return { _tag: "Granted" as const, requestId: ctx.requestId, leaseToken: tok1 };
        }),
      release: (input) => {
        released.push(input);
        return Effect.void;
      },
      cancelWaiter: () => Effect.void,
    });

    const gatedStream = Stream.unwrap(
      Deferred.await(streamGate).pipe(Effect.as(textStream("sol1 ok"))),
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

    const terminal = await Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        yield* runtime.submit(submitCmd(CMD_1, "race granted"));
        yield* Deferred.await(acquireStarted);

        // Start run via grantLease(req1, tok1) while acquire(req1) is still suspended
        const grantRes = yield* runtime.grantLease({
          sessionId: SESSION_ID,
          commandId: CMD_1,
          requestId: LeaseRequestId.make(1),
          leaseToken: tok1,
        });
        expect(grantRes).toEqual({ _tag: "Accepted" });

        // Now resolve acquire(req1) with Granted(req1, tok1) while run is STILL running
        yield* Deferred.succeed(resolveAcquire, undefined);
        for (let i = 0; i < 10; i++) yield* Effect.yieldNow;

        // CRITICAL: release MUST NOT be called while the active run holds tok1!
        expect(released).toEqual([]);

        // Complete the run and assert tok1 is released ONCE on RunCompleted
        yield* Deferred.succeed(streamGate, undefined);
        const terminal = yield* runtime.blockOnCommand(CMD_1);
        yield* waitUntil(Effect.sync(() => (released.length >= 1 ? true : undefined)));
        return terminal;
      }),
    ).pipe(Effect.provide(layer), Effect.runPromise);

    expect(terminal.event.type).toBe("CommandCompleted");
    expect(released).toHaveLength(1);
    expect(released[0]?.leaseToken).toBe(tok1);
    expect(released[0]?.reason).toBe("run-completed");
  });

  it("Sol #2: durable monotonic requestId allocator never reuses req1 after crash during suspended Acquiring", async () => {
    const sharedStore = await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          return yield* EDASessionStore;
        }).pipe(Effect.provide(EDASessionStore.InMemory(SESSION_ID))),
      ),
    );
    const sharedStoreLayer = Layer.succeed(EDASessionStore, sharedStore);

    const acquire1Started = Effect.runSync(Deferred.make<void>());
    const acquired1: Array<number> = [];
    const firstLayer = EDARuntime.Live({ modelSelection }).pipe(
      Layer.provideMerge(
        makeEdaTestLayer({
          sessionId: SESSION_ID,
          sessionStoreLayer: sharedStoreLayer,
          parts: [textStream("unused")],
          leaseMiddleware: EDALeaseMiddleware.make({
            acquire: (ctx) =>
              Effect.gen(function* () {
                acquired1.push(ctx.requestId);
                yield* Deferred.succeed(acquire1Started, undefined);
                return yield* Effect.never;
              }),
            release: () => Effect.void,
            cancelWaiter: () => Effect.void,
          }),
        }),
      ),
    );

    // Crash #1: scope closes while acquire(req1) is suspended BEFORE any lease event commits
    await Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        yield* runtime.submit(submitCmd(CMD_1, "crash before any lease event"));
        yield* Deferred.await(acquire1Started);
      }),
    ).pipe(Effect.provide(firstLayer), Effect.runPromise);
    expect(acquired1).toEqual([1]);

    // Restart against the SAME persistent store -> MUST allocate req2 = 2 > 1!
    const acquired2: Array<number> = [];
    const released2: Array<EDALeaseReleaseInput> = [];
    const secondLayer = EDARuntime.Live({ modelSelection }).pipe(
      Layer.provideMerge(
        makeEdaTestLayer({
          sessionId: SESSION_ID,
          sessionStoreLayer: sharedStoreLayer,
          ids: Array.from(
            { length: 200 },
            (_, i) => `018f6bd5-2f2a-7b1e-8f21-${String(i + 1).padStart(12, "0")}`,
          ),
          parts: [textStream("sol2 ok")],
          leaseMiddleware: EDALeaseMiddleware.make({
            acquire: (ctx) => {
              acquired2.push(ctx.requestId);
              return Effect.succeed({ _tag: "Wait", requestId: ctx.requestId });
            },
            release: (input) => {
              released2.push(input);
              return Effect.void;
            },
            cancelWaiter: () => Effect.void,
          }),
        }),
      ),
    );

    const terminal = await Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        const snap = yield* waitUntil(
          runtime
            .snapshot()
            .pipe(Effect.map((s) => (s.state.awaitingLease !== undefined ? s : undefined))),
        );
        expect(snap.state.awaitingLease?.requestId).toBe(2);

        // Delayed pre-crash grantLease(1, 111) MUST be rejected and release 111!
        const staleGrant = yield* runtime.grantLease({
          sessionId: SESSION_ID,
          commandId: CMD_1,
          requestId: LeaseRequestId.make(1),
          leaseToken: LeaseToken.make(111),
        });
        expect(staleGrant).toEqual({ _tag: "Rejected", reason: "stale" });
        expect(released2.map((r) => r.leaseToken)).toEqual([111]);

        const freshGrant = yield* runtime.grantLease({
          sessionId: SESSION_ID,
          commandId: CMD_1,
          requestId: LeaseRequestId.make(2),
          leaseToken: LeaseToken.make(112),
        });
        expect(freshGrant).toEqual({ _tag: "Accepted" });
        const terminal = yield* runtime.blockOnCommand(CMD_1);
        yield* waitUntil(Effect.sync(() => (released2.length >= 2 ? true : undefined)));
        return terminal;
      }),
    ).pipe(Effect.provide(secondLayer), Effect.runPromise);

    expect(acquired2).toEqual([2]);
    expect(terminal.event.type).toBe("CommandCompleted");
    expect(released2.map((r) => r.leaseToken)).toEqual([111, 112]);
  });

  it("Opus B2 + Sol #3: double crash during recovery keeps durable Recovery AwaitingLease intact without cancelling the command", async () => {
    const inferenceStarted = Effect.runSync(Deferred.make<void>());
    const hangingStream = Stream.unwrap(
      Deferred.succeed(inferenceStarted, undefined).pipe(Effect.as(Stream.never)),
    );

    // Run 1: start inference with tok1, then crash #1 mid-inference
    const layer1 = EDARuntime.Live({ modelSelection }).pipe(
      Layer.provideMerge(
        makeEdaTestLayer({
          sessionId: SESSION_ID,
          parts: [hangingStream],
          leaseMiddleware: EDALeaseMiddleware.make({
            acquire: (ctx) =>
              Effect.succeed({
                _tag: "Granted",
                requestId: ctx.requestId,
                leaseToken: LeaseToken.make(10),
              }),
            release: () => Effect.void,
            cancelWaiter: () => Effect.void,
          }),
        }),
      ),
    );

    const eventsAfterCrash1 = await Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        yield* runtime.submit(submitCmd(CMD_1, "double crash recovery"));
        yield* Deferred.await(inferenceStarted);
        const snap = yield* waitUntil(
          runtime.snapshot().pipe(Effect.map((s) => (s.state.inferences.size > 0 ? s : undefined))),
        );
        return Array.from(
          yield* (yield* runtime.eventsAfter(SequenceNumber.make(0))).pipe(
            Stream.take(snap.state.lastSeq),
            Stream.runCollect,
          ),
        ).map((e) => e.event);
      }),
    ).pipe(Effect.provide(layer1), Effect.runPromise);

    // Restart #1: recoverSession atomically commits [InferenceFailed, TurnFailed, RunFailed,
    // RunLeaseAwaited(req2, work: Recovery), RecoveryCompleted(no continuation)];
    // then crash #2 while recovery acquire(req2) is suspended!
    const recoveryAcquireStarted = Effect.runSync(Deferred.make<void>());
    const layer2 = EDARuntime.Live({ modelSelection }).pipe(
      Layer.provideMerge(
        makeEdaTestLayer({
          sessionId: SESSION_ID,
          seedEvents: eventsAfterCrash1,
          ids: Array.from(
            { length: 200 },
            (_, i) => `018f6bd5-2f2a-7b1e-8f22-${String(i + 1).padStart(12, "0")}`,
          ),
          parts: [textStream("unused")],
          leaseMiddleware: EDALeaseMiddleware.make({
            acquire: () =>
              Deferred.succeed(recoveryAcquireStarted, undefined).pipe(
                Effect.andThen(Effect.never),
              ),
            release: () => Effect.void,
            cancelWaiter: () => Effect.void,
          }),
        }),
      ),
    );

    const eventsAfterCrash2 = await Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        yield* Deferred.await(recoveryAcquireStarted);
        const snap = yield* runtime.snapshot();
        expect(snap.state.awaitingLease?.work._tag).toBe("Recovery");
        expect(snap.state.awaitingLease?.requestId).toBe(2);
        // consecutiveRecoveries is NOT incremented until the replacement run actually starts
        expect(snap.state.commands.get(CMD_1)?.consecutiveRecoveries).toBeUndefined();
        return Array.from(
          yield* (yield* runtime.eventsAfter(SequenceNumber.make(0))).pipe(
            Stream.take(snap.state.lastSeq),
            Stream.runCollect,
          ),
        ).map((e) => e.event);
      }),
    ).pipe(Effect.provide(layer2), Effect.runPromise);

    // Restart #2: hydrated state ALREADY has Recovery AwaitingLease(req2); must NOT cancel CMD_1!
    const acquired3: Array<number> = [];
    const released3: Array<EDALeaseReleaseInput> = [];
    const layer3 = EDARuntime.Live({ modelSelection }).pipe(
      Layer.provideMerge(
        makeEdaTestLayer({
          sessionId: SESSION_ID,
          seedEvents: eventsAfterCrash2,
          ids: Array.from(
            { length: 200 },
            (_, i) => `018f6bd5-2f2a-7b1e-8f23-${String(i + 1).padStart(12, "0")}`,
          ),
          parts: [textStream("survived double crash")],
          leaseMiddleware: EDALeaseMiddleware.make({
            acquire: (ctx) => {
              acquired3.push(ctx.requestId);
              return Effect.succeed({
                _tag: "Granted",
                requestId: ctx.requestId,
                leaseToken: LeaseToken.make(11),
              });
            },
            release: (input) => {
              released3.push(input);
              return Effect.void;
            },
            cancelWaiter: () => Effect.void,
          }),
        }),
      ),
    );

    const { terminal, events } = await Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        const terminal = yield* runtime.blockOnCommand(CMD_1);
        yield* waitUntil(Effect.sync(() => (released3.length >= 1 ? true : undefined)));
        const snap = yield* runtime.snapshot();
        const events = Array.from(
          yield* (yield* runtime.eventsAfter(SequenceNumber.make(0))).pipe(
            Stream.take(snap.state.lastSeq),
            Stream.runCollect,
          ),
        );
        return { terminal, events };
      }),
    ).pipe(Effect.provide(layer3), Effect.runPromise);

    expect(acquired3).toEqual([2]);
    expect(terminal.event.type).toBe("CommandCompleted");
    expect(events.some((e) => e.event.type === "CommandCancelled")).toBe(false);
    // Exactly ONE RecoveryCompleted with continuation (incremented consecutiveRecoveries ONCE)
    const continuations = events.filter(
      (e) => e.event.type === "RecoveryCompleted" && e.event.payload.continuation !== undefined,
    );
    expect(continuations).toHaveLength(1);
    expect(released3.map((r) => r.leaseToken)).toEqual([11]);
  });

  it("Sol #4: unread pending steer during interrupted inference reaches recovery fixed point and is consumed by replacement run", async () => {
    const inferenceStarted = Effect.runSync(Deferred.make<void>());
    const hangingStream = Stream.unwrap(
      Deferred.succeed(inferenceStarted, undefined).pipe(Effect.as(Stream.never)),
    );
    const STEER_CMD = CommandId.make("018f6bd5-2f2a-7b1e-8f1b-000000000009");

    const layer1 = EDARuntime.Live({ modelSelection }).pipe(
      Layer.provideMerge(
        makeEdaTestLayer({
          sessionId: SESSION_ID,
          parts: [hangingStream],
          leaseMiddleware: EDALeaseMiddleware.make({
            acquire: (ctx) =>
              Effect.succeed({
                _tag: "Granted",
                requestId: ctx.requestId,
                leaseToken: LeaseToken.make(20),
              }),
            release: () => Effect.void,
            cancelWaiter: () => Effect.void,
          }),
        }),
      ),
    );

    const crashedWithSteer = await Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        yield* runtime.submit(submitCmd(CMD_1, "initial prompt"));
        yield* Deferred.await(inferenceStarted);
        yield* waitUntil(
          runtime.snapshot().pipe(Effect.map((s) => (s.state.inferences.size > 0 ? s : undefined))),
        );
        // Submit steer while inference is open -> steer command completes leaving unread pendingSteer
        const steerTerminal = yield* runtime.submitAndBlock(
          new SubmitMessageCommand({
            commandId: STEER_CMD,
            disposition: "steer",
            content: [Prompt.textPart({ text: "unread steer" })],
          }),
        );
        expect(steerTerminal.event.type).toBe("CommandCompleted");
        const snap = yield* runtime.snapshot();
        expect(snap.state.commandQueues.pendingSteers).toHaveLength(1);
        return Array.from(
          yield* (yield* runtime.eventsAfter(SequenceNumber.make(0))).pipe(
            Stream.take(snap.state.lastSeq),
            Stream.runCollect,
          ),
        ).map((e) => e.event);
      }),
    ).pipe(Effect.provide(layer1), Effect.runPromise);

    // Restart with leaseMiddleware -> MUST reach recovery fixed point cleanly (no die!)
    const released2: Array<EDALeaseReleaseInput> = [];
    const layer2 = EDARuntime.Live({ modelSelection }).pipe(
      Layer.provideMerge(
        makeEdaTestLayer({
          sessionId: SESSION_ID,
          seedEvents: crashedWithSteer,
          ids: Array.from(
            { length: 200 },
            (_, i) => `018f6bd5-2f2a-7b1e-8f24-${String(i + 1).padStart(12, "0")}`,
          ),
          parts: [textStream("answered with steer")],
          leaseMiddleware: EDALeaseMiddleware.make({
            acquire: (ctx) =>
              Effect.succeed({
                _tag: "Granted",
                requestId: ctx.requestId,
                leaseToken: LeaseToken.make(21),
              }),
            release: (input) => {
              released2.push(input);
              return Effect.void;
            },
            cancelWaiter: () => Effect.void,
          }),
        }),
      ),
    );

    const { terminal, snap } = await Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        const terminal = yield* runtime.blockOnCommand(CMD_1);
        yield* waitUntil(Effect.sync(() => (released2.length >= 2 ? true : undefined)));
        const snap = yield* runtime.snapshot();
        return { terminal, snap };
      }),
    ).pipe(Effect.provide(layer2), Effect.runPromise);

    expect(terminal.event.type).toBe("CommandCompleted");
    expect(snap.state.commandQueues.pendingSteers).toEqual([]);
    expect(released2.map((r) => r.leaseToken)).toEqual([20, 21]);
  });

  it("Sol #5: Stale during Recovery continuation commits [RunLeaseCancelled(stale), RunLeaseAwaited(req+1)] and completes cleanly", async () => {
    const inferenceStarted = Effect.runSync(Deferred.make<void>());
    const hangingStream = Stream.unwrap(
      Deferred.succeed(inferenceStarted, undefined).pipe(Effect.as(Stream.never)),
    );

    const layer1 = EDARuntime.Live({ modelSelection }).pipe(
      Layer.provideMerge(
        makeEdaTestLayer({
          sessionId: SESSION_ID,
          parts: [hangingStream],
          leaseMiddleware: EDALeaseMiddleware.make({
            acquire: (ctx) =>
              Effect.succeed({
                _tag: "Granted",
                requestId: ctx.requestId,
                leaseToken: LeaseToken.make(30),
              }),
            release: () => Effect.void,
            cancelWaiter: () => Effect.void,
          }),
        }),
      ),
    );

    const crashedEvents = await Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        yield* runtime.submit(submitCmd(CMD_1, "stale on recovery"));
        yield* Deferred.await(inferenceStarted);
        const snap = yield* waitUntil(
          runtime.snapshot().pipe(Effect.map((s) => (s.state.inferences.size > 0 ? s : undefined))),
        );
        return Array.from(
          yield* (yield* runtime.eventsAfter(SequenceNumber.make(0))).pipe(
            Stream.take(snap.state.lastSeq),
            Stream.runCollect,
          ),
        ).map((e) => e.event);
      }),
    ).pipe(Effect.provide(layer1), Effect.runPromise);

    const acquired: Array<number> = [];
    const released: Array<EDALeaseReleaseInput> = [];
    const layer2 = EDARuntime.Live({ modelSelection }).pipe(
      Layer.provideMerge(
        makeEdaTestLayer({
          sessionId: SESSION_ID,
          seedEvents: crashedEvents,
          ids: Array.from(
            { length: 200 },
            (_, i) => `018f6bd5-2f2a-7b1e-8f25-${String(i + 1).padStart(12, "0")}`,
          ),
          parts: [textStream("recovered after stale")],
          leaseMiddleware: EDALeaseMiddleware.make({
            acquire: (ctx) => {
              acquired.push(ctx.requestId);
              if (ctx.requestId === 2) {
                return Effect.succeed({ _tag: "Stale", requestId: ctx.requestId });
              }
              return Effect.succeed({
                _tag: "Granted",
                requestId: ctx.requestId,
                leaseToken: LeaseToken.make(31),
              });
            },
            release: (input) => {
              released.push(input);
              return Effect.void;
            },
            cancelWaiter: () => Effect.void,
          }),
        }),
      ),
    );

    const { terminal, events } = await Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        const terminal = yield* runtime.blockOnCommand(CMD_1);
        yield* waitUntil(Effect.sync(() => (released.length >= 2 ? true : undefined)));
        const snap = yield* runtime.snapshot();
        const events = Array.from(
          yield* (yield* runtime.eventsAfter(SequenceNumber.make(0))).pipe(
            Stream.take(snap.state.lastSeq),
            Stream.runCollect,
          ),
        );
        return { terminal, events };
      }),
    ).pipe(Effect.provide(layer2), Effect.runPromise);

    expect(acquired).toEqual([2, 3]);
    expect(terminal.event.type).toBe("CommandCompleted");
    expect(
      events.some(
        (e) =>
          e.event.type === "RunLeaseCancelled" &&
          e.event.payload.requestId === 2 &&
          e.event.payload.reason === "stale",
      ),
    ).toBe(true);
    expect(
      events.some(
        (e) =>
          e.event.type === "RunLeaseAwaited" &&
          e.event.payload.requestId === 3 &&
          e.event.payload.work._tag === "Recovery",
      ),
    ).toBe(true);
    expect(released.map((r) => r.leaseToken)).toEqual([30, 31]);
  });

  it("N1: falls back to scoped in-process retry timer on EDALeaseError when RunSchedulingWakeup is Unsupported", async () => {
    let attempts = 0;
    const requestIds: Array<number> = [];
    const released: Array<EDALeaseReleaseInput> = [];
    const layer = EDARuntime.Live({ modelSelection }).pipe(
      Layer.provideMerge(
        makeEdaTestLayer({
          sessionId: SESSION_ID,
          clock: "live",
          // Intentionally omit runSchedulingWakeupLayer -> uses RunSchedulingWakeup.Unsupported!
          parts: [textStream("in-process fallback ok")],
          leaseMiddleware: EDALeaseMiddleware.make({
            retryDelayMs: 25,
            acquire: (ctx) => {
              attempts += 1;
              requestIds.push(ctx.requestId);
              if (attempts <= 3) {
                return Effect.fail(new EDALeaseError({ message: "transient coordinator error" }));
              }
              return Effect.succeed({
                _tag: "Granted",
                requestId: ctx.requestId,
                leaseToken: LeaseToken.make(401),
              });
            },
            release: (input) => {
              released.push(input);
              return Effect.void;
            },
            cancelWaiter: () => Effect.void,
          }),
        }),
      ),
    );

    const terminal = await Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        const terminal = yield* runtime.submitAndBlock(submitCmd(CMD_1, "fallback timer"));
        yield* waitUntil(
          Effect.sync(() => (released.length >= 1 ? true : undefined)),
          1_000,
        );
        return terminal;
      }),
    ).pipe(Effect.provide(layer), Effect.runPromise);

    expect(terminal.event.type).toBe("CommandCompleted");
    expect(attempts).toBe(4);
    expect(requestIds).toEqual([1, 1, 1, 1]);
    expect(released.map((r) => r.leaseToken)).toEqual([401]);
  });

  it("N3: evaluates EDAPolicyMiddleware.wrapRunStart before acquire and commits [CommandStarted, CommandCancelled] + releases lease on late flip", async () => {
    let policyDecision: "cancel" | "start" = "cancel";
    const acquired: Array<CommandId> = [];
    const released: Array<EDALeaseReleaseInput> = [];

    const policyMiddleware = EDAPolicyMiddleware.make({
      wrapRunStart: () =>
        policyDecision === "cancel"
          ? { _tag: "CancelCommand", reason: "policy-blocked" }
          : { _tag: "StartRun" },
    });

    const leaseMiddleware = EDALeaseMiddleware.make({
      acquire: (ctx) => {
        acquired.push(ctx.commandId);
        return Effect.succeed({ _tag: "Wait", requestId: ctx.requestId });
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
          parts: [textStream("never")],
          policyMiddleware: [policyMiddleware],
          leaseMiddleware,
        }),
      ),
    );

    const events = await Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;

        // 1. Preflight rejection BEFORE acquire(): never calls acquire() or enters AwaitingLease!
        const preflightTerminal = yield* runtime.submitAndBlock(submitCmd(CMD_1, "blocked early"));
        expect(preflightTerminal.event.type).toBe("CommandCancelled");
        expect(acquired).toEqual([]);

        // 2. Allow preflight -> enters AwaitingLease -> policy flips -> grantLease releases + commits [CommandStarted, CommandCancelled]
        policyDecision = "start";
        yield* runtime.submit(submitCmd(CMD_2, "blocked late"));
        yield* waitUntil(
          runtime
            .snapshot()
            .pipe(Effect.map((s) => (s.state.awaitingLease?.commandId === CMD_2 ? s : undefined))),
        );
        expect(acquired).toEqual([CMD_2]);

        policyDecision = "cancel";
        const lateGrant = yield* runtime.grantLease({
          sessionId: SESSION_ID,
          commandId: CMD_2,
          requestId: LeaseRequestId.make(1),
          leaseToken: LeaseToken.make(505),
        });
        expect(lateGrant).toEqual({ _tag: "Rejected", reason: "cancelled" });
        const cmd2Terminal = yield* runtime.blockOnCommand(CMD_2);
        expect(cmd2Terminal.event.type).toBe("CommandCancelled");

        const snap = yield* runtime.snapshot();
        return Array.from(
          yield* (yield* runtime.eventsAfter(SequenceNumber.make(0))).pipe(
            Stream.take(snap.state.lastSeq),
            Stream.runCollect,
          ),
        );
      }),
    ).pipe(Effect.provide(layer), Effect.runPromise);

    expect(released).toEqual([
      {
        sessionId: SESSION_ID,
        leaseToken: 505,
        commandId: CMD_2,
        reason: "stale-unblock",
      },
    ]);
    // Both CMD_1 (preflight) and CMD_2 (late flip) committed CommandStarted before CommandCancelled!
    for (const cmdId of [CMD_1, CMD_2]) {
      const startedIdx = events.findIndex(
        (e) => e.event.type === "CommandStarted" && e.event.payload.commandId === cmdId,
      );
      const cancelledIdx = events.findIndex(
        (e) => e.event.type === "CommandCancelled" && e.event.payload.commandId === cmdId,
      );
      expect(startedIdx).toBeGreaterThanOrEqual(0);
      expect(cancelledIdx).toBeGreaterThan(startedIdx);
    }
  });

  it("N4: times out hung acquire() into EDALeaseError and bounds repeated Stale with backoff + retry wakeup", async () => {
    // Part A: hung acquire() converts into EDALeaseError after acquireTimeoutMs and reuses req1
    let timeoutAttempts = 0;
    const timeoutReqs: Array<number> = [];
    const timeoutLayer = EDARuntime.Live({ modelSelection }).pipe(
      Layer.provideMerge(
        makeEdaTestLayer({
          sessionId: SESSION_ID,
          clock: "live",
          parts: [textStream("timeout recovered")],
          leaseMiddleware: EDALeaseMiddleware.make({
            acquireTimeoutMs: 20,
            retryDelayMs: 20,
            acquire: (ctx) => {
              timeoutAttempts += 1;
              timeoutReqs.push(ctx.requestId);
              if (timeoutAttempts <= 3) {
                return Effect.never;
              }
              return Effect.succeed({
                _tag: "Granted",
                requestId: ctx.requestId,
                leaseToken: LeaseToken.make(601),
              });
            },
            release: () => Effect.void,
            cancelWaiter: () => Effect.void,
          }),
        }),
      ),
    );

    const timeoutTerminal = await Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        return yield* runtime.submitAndBlock(submitCmd(CMD_1, "hung acquire"));
      }),
    ).pipe(Effect.provide(timeoutLayer), Effect.runPromise);
    expect(timeoutTerminal.event.type).toBe("CommandCompleted");
    expect(timeoutAttempts).toBe(4); // 3 timed-out attempts on req1 + 1 granted on req1
    expect(timeoutReqs).toEqual([1, 1, 1, 1]);

    // Part B: repeated Stale backs off and falls back to retry wakeup after staleBackoffMs cap
    const staleReqs: Array<number> = [];
    const wakeupCalls: Array<boolean> = [];
    const staleLayer = EDARuntime.Live({ modelSelection }).pipe(
      Layer.provideMerge(
        makeEdaTestLayer({
          sessionId: SESSION_ID,
          clock: "live",
          parts: [textStream("stale cap recovered")],
          runSchedulingWakeupLayer: Layer.succeed(RunSchedulingWakeup, {
            setPending: (pending) =>
              Effect.sync(() => {
                wakeupCalls.push(pending);
              }),
          }),
          leaseMiddleware: EDALeaseMiddleware.make({
            staleBackoffMs: [5, 10],
            acquire: (ctx) => {
              staleReqs.push(ctx.requestId);
              // Return Stale for reqs 1, 2, 3 (exhausting 2 inline backoffs -> falls back to alarm
              // on req 4), then grant req 4 when alarm wakeup re-reconciles without skipping!
              if (ctx.requestId <= 3) {
                return Effect.succeed({ _tag: "Stale", requestId: ctx.requestId });
              }
              return Effect.succeed({
                _tag: "Granted",
                requestId: ctx.requestId,
                leaseToken: LeaseToken.make(602),
              });
            },
            release: () => Effect.void,
            cancelWaiter: () => Effect.void,
          }),
        }),
      ),
    );

    const staleTerminal = await Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        wakeupCalls.length = 0;
        yield* runtime.submit(submitCmd(CMD_1, "repeated stale"));
        const awaiting = yield* Effect.gen(function* () {
          for (let i = 0; i < 200; i++) {
            const snap = yield* runtime.snapshot();
            if (snap.state.awaitingLease?.reason === "lease-acquire-retry") return snap;
            yield* Effect.sleep("5 millis");
          }
          return yield* Effect.die(new Error("Timed out waiting for lease-acquire-retry"));
        });
        expect(awaiting.state.awaitingLease?.requestId).toBe(4);
        expect(staleReqs).toEqual([1, 2, 3]);
        expect(wakeupCalls).toContain(true);

        const waiter = yield* Effect.forkChild(runtime.blockOnCommand(CMD_1));
        yield* runtime.retryRunSchedulingDelivery();
        return yield* Fiber.join(waiter);
      }),
    ).pipe(Effect.provide(staleLayer), Effect.runPromise);

    expect(staleTerminal.event.type).toBe("CommandCompleted");
    expect(staleReqs).toEqual([1, 2, 3, 4]);
    expect(wakeupCalls.at(-1)).toBe(false);
  });

  it("Sol Round 2 #1: retry wakeup after EDALeaseError reuses the same requestId [1, 1, 1, 1] without rotating", async () => {
    const acquiredReqIds: Array<number> = [];
    const released: Array<EDALeaseReleaseInput> = [];
    const wakeupCalls: Array<boolean> = [];
    const tok1 = LeaseToken.make(701);

    const leaseMiddleware = EDALeaseMiddleware.make({
      acquire: (ctx) => {
        acquiredReqIds.push(ctx.requestId);
        if (acquiredReqIds.length <= 3) {
          return Effect.fail(new EDALeaseError({ message: "transport failure" }));
        }
        return Effect.succeed({
          _tag: "Granted",
          requestId: ctx.requestId,
          leaseToken: tok1,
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
          parts: [textStream("reused req1 cleanly")],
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

    const { terminal, events } = await Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        wakeupCalls.length = 0;

        yield* runtime.submit(submitCmd(CMD_1, "preserve fifo req1"));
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
        expect(acquiredReqIds).toEqual([1, 1, 1]);
        expect(wakeupCalls).toContain(true);

        const waiter = yield* Effect.forkChild(runtime.blockOnCommand(CMD_1));
        yield* runtime.retryRunSchedulingDelivery();
        const terminal = yield* Fiber.join(waiter);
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

    expect(acquiredReqIds).toEqual([1, 1, 1, 1]);
    expect(terminal.event.type).toBe("CommandCompleted");
    expect(events.some((e) => e.event.type === "RunLeaseCancelled")).toBe(false);
    const runStarted = events.find((e) => e.event.type === "RunStarted");
    expect(runStarted?.event.type === "RunStarted" && runStarted.event.payload.leaseRequestId).toBe(
      1,
    );
    expect(released.map((r) => r.leaseToken)).toEqual([tok1]);
  });

  it("Sol Round 2 #2: evaluates wrapRunStart preflight before creating a Recovery lease wait", async () => {
    const inferenceStarted = Effect.runSync(Deferred.make<void>());
    const hangingStream = Stream.unwrap(
      Deferred.succeed(inferenceStarted, undefined).pipe(Effect.as(Stream.never)),
    );

    const layer1 = EDARuntime.Live({ modelSelection }).pipe(
      Layer.provideMerge(
        makeEdaTestLayer({
          sessionId: SESSION_ID,
          parts: [hangingStream],
          leaseMiddleware: EDALeaseMiddleware.make({
            acquire: (ctx) =>
              Effect.succeed({
                _tag: "Granted",
                requestId: ctx.requestId,
                leaseToken: LeaseToken.make(801),
              }),
            release: () => Effect.void,
            cancelWaiter: () => Effect.void,
          }),
        }),
      ),
    );

    const crashedEvents = await Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        yield* runtime.submit(submitCmd(CMD_1, "crash before recovery preflight"));
        yield* Deferred.await(inferenceStarted);
        const snap = yield* waitUntil(
          runtime.snapshot().pipe(Effect.map((s) => (s.state.inferences.size > 0 ? s : undefined))),
        );
        return Array.from(
          yield* (yield* runtime.eventsAfter(SequenceNumber.make(0))).pipe(
            Stream.take(snap.state.lastSeq),
            Stream.runCollect,
          ),
        ).map((e) => e.event);
      }),
    ).pipe(Effect.provide(layer1), Effect.runPromise);

    let acquireCalls = 0;
    let wrapRunStartCalls = 0;
    const released2: Array<EDALeaseReleaseInput> = [];

    const layer2 = EDARuntime.Live({ modelSelection }).pipe(
      Layer.provideMerge(
        makeEdaTestLayer({
          sessionId: SESSION_ID,
          seedEvents: crashedEvents,
          ids: Array.from(
            { length: 200 },
            (_, i) => `018f6bd5-2f2a-7b1e-8f26-${String(i + 1).padStart(12, "0")}`,
          ),
          parts: [textStream("never")],
          policyMiddleware: [
            EDAPolicyMiddleware.make({
              wrapRunStart: () => {
                wrapRunStartCalls += 1;
                return { _tag: "CancelCommand", reason: "recovery-policy-cancelled" };
              },
            }),
          ],
          leaseMiddleware: EDALeaseMiddleware.make({
            acquire: (ctx) => {
              acquireCalls += 1;
              return Effect.succeed({ _tag: "Wait", requestId: ctx.requestId });
            },
            release: (input) => {
              released2.push(input);
              return Effect.void;
            },
            cancelWaiter: () => Effect.void,
          }),
        }),
      ),
    );

    const { terminal, snap, events } = await Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        const terminal = yield* runtime.blockOnCommand(CMD_1);
        const snap = yield* runtime.snapshot();
        const events = Array.from(
          yield* (yield* runtime.eventsAfter(SequenceNumber.make(0))).pipe(
            Stream.take(snap.state.lastSeq),
            Stream.runCollect,
          ),
        );
        return { terminal, snap, events };
      }),
    ).pipe(Effect.provide(layer2), Effect.runPromise);

    expect(acquireCalls).toBe(0);
    expect(wrapRunStartCalls).toBe(1);
    expect(terminal.event.type).toBe("CommandCancelled");
    expect(snap.state.awaitingLease).toBeUndefined();
    expect(events.some((e) => e.event.type === "RunLeaseAwaited")).toBe(false);
    expect(released2.map((r) => r.leaseToken)).toEqual([801]);
  });

  it("Opus Note #1 / Sol Note: rejects expired grantLease (expiresAtMs <= now), preserves awaitingLease, and releases token", async () => {
    const released: Array<EDALeaseReleaseInput> = [];
    const inferenceStarted = Effect.runSync(Deferred.make<void>());
    const releaseInference = Effect.runSync(Deferred.make<void>());
    const gatedStream = Stream.unwrap(
      Deferred.succeed(inferenceStarted, undefined).pipe(
        Effect.andThen(Deferred.await(releaseInference)),
        Effect.as(textStream("valid grant after expired")),
      ),
    );

    const leaseMiddleware = EDALeaseMiddleware.make({
      acquire: (ctx) => Effect.succeed({ _tag: "Wait", requestId: ctx.requestId }),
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
          clock: "live",
          parts: [gatedStream],
          leaseMiddleware,
        }),
      ),
    );

    const { expiredResult, duplicateWhileActive, terminal, snapAfterExpired } = await Effect.scoped(
      Effect.gen(function* () {
        const runtime = yield* EDARuntime;
        yield* runtime.submit(submitCmd(CMD_1, "wait for grant"));
        yield* waitUntil(
          runtime
            .snapshot()
            .pipe(Effect.map((s) => (s.state.awaitingLease?.requestId === 1 ? s : undefined))),
        );

        const now = yield* Clock.currentTimeMillis;
        const expiredResult = yield* runtime.grantLease({
          sessionId: SESSION_ID,
          commandId: CMD_1,
          requestId: LeaseRequestId.make(1),
          leaseToken: LeaseToken.make(901),
          expiresAtMs: now,
        });
        const snapAfterExpired = yield* runtime.snapshot();

        // Now deliver a non-expired grant and verify idempotent duplicate with expired expiresAtMs
        // still accepts without releasing the active run's lease!
        const accepted = yield* runtime.grantLease({
          sessionId: SESSION_ID,
          commandId: CMD_1,
          requestId: LeaseRequestId.make(1),
          leaseToken: LeaseToken.make(902),
          expiresAtMs: now + 60_000,
        });
        expect(accepted).toEqual({ _tag: "Accepted" });

        yield* Deferred.await(inferenceStarted);
        const duplicateWhileActive = yield* runtime.grantLease({
          sessionId: SESSION_ID,
          commandId: CMD_1,
          requestId: LeaseRequestId.make(1),
          leaseToken: LeaseToken.make(902),
          expiresAtMs: now - 1,
        });

        yield* Deferred.succeed(releaseInference, undefined);
        const terminal = yield* runtime.blockOnCommand(CMD_1);
        yield* waitUntil(Effect.sync(() => (released.length >= 2 ? true : undefined)));
        return { expiredResult, duplicateWhileActive, terminal, snapAfterExpired };
      }),
    ).pipe(Effect.provide(layer), Effect.runPromise);

    expect(expiredResult).toEqual({ _tag: "Rejected", reason: "expired" });
    expect(snapAfterExpired.state.runs.size).toBe(0);
    expect(snapAfterExpired.state.awaitingLease?.requestId).toBe(1);
    expect(snapAfterExpired.state.awaitingLease?.commandId).toBe(CMD_1);
    expect(duplicateWhileActive).toEqual({ _tag: "Accepted" });
    expect(terminal.event.type).toBe("CommandCompleted");
    expect(released.map((r) => r.leaseToken)).toEqual([901, 902]);
    expect(released[0]).toMatchObject({
      sessionId: SESSION_ID,
      leaseToken: 901,
      commandId: CMD_1,
      reason: "expired-grant",
    });
  });
});
