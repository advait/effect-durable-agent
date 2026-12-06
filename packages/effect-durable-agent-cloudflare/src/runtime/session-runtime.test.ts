import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Prompt from "effect/ai/Prompt";
import * as Stream from "effect/Stream";
import { describe, expect, it } from "vite-plus/test";
import { makeLanguageModelLayer } from "effect-durable-agent/testkit/layers";
import { EDASink } from "effect-durable-agent/services/sink-registry";
import { ModelResolver } from "effect-durable-agent/services/model-resolver";
import { SessionEventObserver } from "effect-durable-agent/services/session-event-observer";
import { SubmitMessageCommand } from "effect-durable-agent/types/commands";
import { SessionId, EventId, CommandId } from "effect-durable-agent/types/core";
import {
  durableEventEnvelope,
  DurableEventEnvelope,
  schemaV1,
  UnixEpochMillis,
} from "effect-durable-agent/types/events";
import { sequentialUuidV7 } from "effect-durable-agent/services/id-generator";
import { EDASessionRuntime, type EDASessionRuntimeOptions } from "./session-runtime";
import { SqliteDurableObjectStorage } from "../testing/sqlite-durable-object-storage";
import {
  exportDurableObjectSqliteSnapshot,
  restoreDurableObjectSqliteSnapshot,
} from "../durable-object-storage";

const sessionId = SessionId.make(sequentialUuidV7(1));
const fact = (type: string, n: number) =>
  DurableEventEnvelope.make({
    namespace: "app",
    type,
    sessionId,
    eventId: EventId.make(sequentialUuidV7(n)),
    createdAtMs: UnixEpochMillis.make(1),
    schemaVersion: schemaV1,
    durability: "durable",
    payload: { n },
  });
const runtime = (
  storage: SqliteDurableObjectStorage,
  options: Partial<EDASessionRuntimeOptions> = {},
) =>
  new EDASessionRuntime({
    storage,
    config: { modelSelection: { provider: "test", modelId: "test" } },
    modelResolverLayer: ModelResolver.Fixed.pipe(
      Layer.provide(makeLanguageModelLayer(Stream.empty)),
    ),
    sessionEventObserverLayer: SessionEventObserver.Noop,
    ...options,
  });

describe("warm session runtime", () => {
  it("resets the watchdog on progress, recycles stalled work, and rebuilds from SQLite", async () => {
    const storage = new SqliteDurableObjectStorage();
    const host = runtime(storage, {
      watchdog: { maxConsecutiveNoProgress: 2, minRecycleIntervalMs: 0 },
    });
    try {
      await host.prepare(sessionId);
      const first = host.version;
      await host.alarm(sessionId);
      await host.alarm(sessionId);
      expect(host.version).toBe(first);
      const lease = await host.keepAlive.acquire();
      await host.alarm(sessionId);
      await host.run(sessionId, (r) => r.submit([fact("Progress", 2)]));
      await host.alarm(sessionId);
      await host.alarm(sessionId);
      expect(host.isReady(sessionId)).toBe(true);
      await host.alarm(sessionId);
      expect(host.version).toBeGreaterThan(first);
      expect(host.isReady(sessionId)).toBe(false);
      await lease.release();
      const snapshot = await host.run(sessionId, (r) => r.snapshot());
      expect(snapshot.state.lastSeq).toBeGreaterThan(0);
      await expect(host.run(sessionId, () => Effect.die(new Error("fatal")))).rejects.toThrow(
        "fatal",
      );
      expect(host.isReady(sessionId)).toBe(false);
    } finally {
      await host.destroy();
      storage.db.close();
    }
  });

  it("detects stalled durable work after the active lease is released and honors the recycle cooldown", async () => {
    const storage = new SqliteDurableObjectStorage();
    const host = runtime(storage, {
      watchdog: { maxConsecutiveNoProgress: 1, minRecycleIntervalMs: 60_000 },
      policyMiddleware: [{ wrapDispatch: () => ({ _tag: "DeferDispatch" }) }],
    });
    try {
      await host.run(sessionId, (r) =>
        r.submit([
          new SubmitMessageCommand({
            commandId: CommandId.make(sequentialUuidV7(20)),
            disposition: "queue",
            content: [Prompt.textPart({ text: "pending" })],
          }),
        ]),
      );
      await expect.poll(() => host.keepAlive.activeLeaseCount).toBe(0);
      await host.alarm(sessionId); // observe the admission
      await host.alarm(sessionId); // unchanged, still pending
      expect(host.isReady(sessionId)).toBe(false);
      await host.prepare(sessionId);
      const version = host.version;
      await host.alarm(sessionId);
      expect(host.version).toBe(version);
      expect(host.isReady(sessionId)).toBe(true);
    } finally {
      await host.destroy();
      storage.db.close();
    }
  });

  it("rolls staged writes and cursor state back together and redelivers once after restart", async () => {
    const storage = new SqliteDurableObjectStorage({ nestedTransactions: false });
    let failed = false;
    let deliveries = 0;
    const sink = EDASink.make({
      name: "atomic",
      state: "none",
      durable: {
        process: (batch, ctx) =>
          Effect.gen(function* () {
            if (!batch.events.some((e) => durableEventEnvelope(e.event).type === "Input")) return;
            deliveries++;
            yield* ctx.checkpoint.save(Schema.Number, 7).pipe(Effect.orDie);
            yield* ctx.stageDurable(fact("Output", 3 + deliveries));
          }),
      },
    });
    let host = runtime(storage, { sinks: [sink] });
    try {
      await host.prepare(sessionId);
      storage.faults = (q) => {
        if (q.includes("INSERT INTO _eda_sink_cursors")) {
          expect(storage.depth).toBe(1);
          failed = true;
          throw new Error("injected cursor fault");
        }
      };
      await host.run(sessionId, (r) => r.submit([fact("Input", 2)]));
      await expect.poll(() => failed).toBe(true);
      expect(storage.rows("SELECT type FROM _eda_event_log WHERE type = 'Output'")).toEqual([]);
      expect(storage.rows("SELECT * FROM _eda_sink_cursors")).toEqual([]);
      await host.dispose();
      storage.faults = undefined;
      host = runtime(storage, { sinks: [sink] });
      await host.prepare(sessionId);
      await expect
        .poll(() => storage.rows("SELECT after_seq FROM _eda_sink_cursors")[0])
        .toEqual({ after_seq: 2 });
      expect(storage.rows("SELECT type FROM _eda_event_log ORDER BY seq")).toEqual([
        { type: "Input" },
        { type: "Output" },
      ]);
      expect(deliveries).toBe(2);
    } finally {
      await host.destroy();
      storage.db.close();
    }
  });

  it("commits checkpoint-only saves inside the cursor transaction", async () => {
    const storage = new SqliteDurableObjectStorage();
    const depths: number[] = [];
    const host = runtime(storage, {
      sinks: [
        EDASink.make({
          name: "counter",
          durable: {
            process: (_batch, ctx) => ctx.checkpoint.save(Schema.Number, 9).pipe(Effect.orDie),
          },
        }),
      ],
    });
    try {
      await host.prepare(sessionId);
      storage.faults = (q) => {
        if (q.includes("INSERT INTO _eda_sink_cursors")) depths.push(storage.depth);
      };
      await host.run(sessionId, (r) => r.submit([fact("Saved", 10)]));
      await expect.poll(() => depths).toEqual([1]);
      expect(
        JSON.parse(
          storage.rows<{ payload_json: string }>("SELECT payload_json FROM _eda_sink_cursors")[0]
            ?.payload_json ?? "{}",
        ).state,
      ).toBe(9);
    } finally {
      await host.destroy();
      storage.db.close();
    }
  });

  it("exports a read-only SQL snapshot and restores its EDA rows and indexes offline", async () => {
    const source = new SqliteDurableObjectStorage();
    const target = new SqliteDurableObjectStorage();
    const host = runtime(source);
    try {
      await host.run(sessionId, (r) => r.submit([fact("Saved", 9)]));
      await host.dispose();
      source.sql.exec("CREATE TABLE app_secret(data TEXT)");
      source.sql.exec(
        "CREATE TABLE _eda_offline(a TEXT, b INTEGER, data BLOB, PRIMARY KEY (b, a)) WITHOUT ROWID",
      );
      source.sql.exec("INSERT INTO _eda_offline VALUES ('z', 3, x'00ff'), ('a', 1, x'01')");

      source.faults = (q) => {
        if (!q.trim().startsWith("SELECT")) throw new Error("snapshot attempted a write");
      };
      const snapshot = exportDurableObjectSqliteSnapshot(source);
      expect(snapshot.format).toBe("eda-sqlite-snapshot/v1");
      expect(snapshot.schemaVersion).toBe(4);
      expect(snapshot.tables).not.toContain("app_secret");
      expect(snapshot.totalRows).toBeGreaterThan(0);
      expect(snapshot.rowsByTable._eda_offline).toEqual([
        { a: "a", b: 1, data: { $blob: "AQ==" } },
        { a: "z", b: 3, data: { $blob: "AP8=" } },
      ]);
      expect(snapshot.ddl.some((obj) => obj.type === "index")).toBe(true);
      restoreDurableObjectSqliteSnapshot(target, JSON.parse(JSON.stringify(snapshot)));
      const copy = exportDurableObjectSqliteSnapshot(target);
      expect(copy.ddl).toEqual(snapshot.ddl);
      expect(copy.rowsByTable).toEqual(snapshot.rowsByTable);
      expect(() => restoreDurableObjectSqliteSnapshot(target, snapshot)).toThrow();
      // replace: true wipes and re-restores cleanly
      restoreDurableObjectSqliteSnapshot(target, JSON.parse(JSON.stringify(snapshot)), {
        replace: true,
      });
      expect(exportDurableObjectSqliteSnapshot(target).rowsByTable).toEqual(snapshot.rowsByTable);
    } finally {
      await host.destroy();
      source.db.close();
      target.db.close();
    }
  });

  it("reports watchdog status, fires onRecycle, and supports explicit invalidateRuntime", async () => {
    const storage = new SqliteDurableObjectStorage();
    const recycled: Array<string> = [];
    let currentTime = 10_000;
    const host = runtime(storage, {
      watchdog: {
        maxConsecutiveNoProgress: 1,
        minRecycleIntervalMs: 5_000,
        now: () => currentTime,
        onRecycle: (event) => {
          recycled.push(event.reason);
        },
      },
    });
    try {
      await host.prepare(sessionId);
      const lease = await host.keepAlive.acquire();
      await host.alarm(sessionId);
      expect(recycled).toEqual(["no-progress"]);
      expect(host.watchdog.lastRecycleAtMs).toBe(10_000);
      expect(host.isReady(sessionId)).toBe(false);
      await lease.release();

      // Next alarm rebuilds the runtime cleanly from SQLite.
      await host.alarm(sessionId);
      expect(host.isReady(sessionId)).toBe(true);
      const beforeVersion = host.version;
      await host.invalidateRuntime("operator-reset");
      expect(host.version).toBeGreaterThan(beforeVersion);
      expect(host.isReady(sessionId)).toBe(false);
      expect(recycled).toEqual(["no-progress", "host-invalidated"]);
    } finally {
      await host.destroy();
      storage.db.close();
    }
  });

  it("leaves no-progress recycling disabled by default and completes disposal even if onRecycle throws", async () => {
    const storage = new SqliteDurableObjectStorage();
    const defaultHost = runtime(storage);
    const throwingHost = runtime(storage, {
      watchdog: {
        onRecycle: () => {
          throw new Error("observer boom");
        },
      },
    });
    try {
      await defaultHost.prepare(sessionId);
      const lease = await defaultHost.keepAlive.acquire();
      const initialVersion = defaultHost.version;
      for (let i = 0; i < 6; i++) {
        await defaultHost.alarm(sessionId);
      }
      expect(defaultHost.isReady(sessionId)).toBe(true);
      expect(defaultHost.version).toBe(initialVersion);
      await lease.release();

      await throwingHost.prepare(sessionId);
      await expect(
        throwingHost.run(sessionId, () => Effect.die(new Error("original fatal"))),
      ).rejects.toThrow("original fatal");
      expect(throwingHost.isReady(sessionId)).toBe(false);
    } finally {
      await defaultHost.destroy();
      await throwingHost.destroy();
      storage.db.close();
    }
  });

  it("rejects unsupported snapshot formats and non-_eda_ tables during restore", () => {
    const source = new SqliteDurableObjectStorage();
    const target = new SqliteDurableObjectStorage();
    try {
      const base = exportDurableObjectSqliteSnapshot(source);
      expect(() =>
        restoreDurableObjectSqliteSnapshot(
          target,
          JSON.parse(JSON.stringify({ ...base, format: "eda-sqlite-snapshot/v999" })),
        ),
      ).toThrow("Unsupported EDA SQLite snapshot format");
      expect(() =>
        restoreDurableObjectSqliteSnapshot(target, {
          ...base,
          tables: ["app_secret"],
        }),
      ).toThrow("_eda_ prefix");
    } finally {
      source.db.close();
      target.db.close();
    }
  });
});
