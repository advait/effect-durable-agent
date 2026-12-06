import * as Effect from "effect/Effect";
import {
  frameworkReducedStateReducerName,
  frameworkReducedStateReducerSchemaVersion,
} from "effect-durable-agent/domain/reduced-state";
import {
  reducerSchemaVersion,
  type EDAReducer,
} from "effect-durable-agent/services/reducer-registry";
import {
  buildReducerCheckpointSnapshot,
  hydrateSessionState,
} from "effect-durable-agent/services/session-state";
import {
  registerAppEvents,
  EDASessionStoreError,
  type EDAAppEvents,
} from "effect-durable-agent/services/session-store";
import type { SessionId, SequenceNumber } from "effect-durable-agent/types/core";
import type { EDATraceMetadata } from "effect-durable-agent/types/tracing";
import { toEdaExternalSpan } from "effect-durable-agent/services/tracing";
import type { DurableObjectSessionStorage } from "./durable-object-storage";
import { DurableObjectSessionStore, makeDurableObjectEventLog } from "./durable-object-store";

export interface EDAMigrationCheckpointResult {
  readonly status: "empty" | "up_to_date" | "migrated";
  readonly schemaVersion: number;
  readonly headSeq: SequenceNumber;
  readonly checkpointsWritten: number;
  readonly elapsedMs: number;
}

const maxMigrationCheckpointAttempts = 5;

/** Upgrade and checkpoint one journal using storage alone, including unfinished runs. */
export const migrateAndCheckpointDurableObject = (input: {
  readonly storage: DurableObjectSessionStorage;
  readonly sessionId: SessionId;
  readonly reducers?: ReadonlyArray<EDAReducer> | undefined;
  readonly appEvents?: EDAAppEvents | undefined;
  readonly trace?: EDATraceMetadata | undefined;
}): Effect.Effect<EDAMigrationCheckpointResult, EDASessionStoreError> => {
  const operation = Effect.gen(function* () {
    const start = Date.now();
    const { storage, sessionId } = input;
    const raw = yield* DurableObjectSessionStore.make({ storage, sessionId });
    const store = input.appEvents === undefined ? raw : registerAppEvents(raw, input.appEvents);
    const schemaVersion = yield* raw.schemaVersion();
    const reducers = input.reducers ?? [];
    const log = makeDurableObjectEventLog(storage.sql, sessionId);
    const expected = [
      [frameworkReducedStateReducerName, frameworkReducedStateReducerSchemaVersion] as const,
      ...reducers.map((reducer) => [reducer.name, reducerSchemaVersion(reducer)] as const),
    ];
    for (let attempt = 0; attempt < maxMigrationCheckpointAttempts; attempt += 1) {
      const { headSeq, current } = yield* Effect.try({
        try: () => {
          const headSeq = log.head();
          const rows =
            headSeq === 0
              ? []
              : storage.sql
                  .exec<{ reducer_name: string; schema_version: number }>(
                    "SELECT reducer_name, schema_version FROM _eda_reducer_checkpoints WHERE through_seq = ?",
                    headSeq,
                  )
                  .toArray();
          const versions = new Map(rows.map((row) => [row.reducer_name, row.schema_version]));
          return {
            headSeq,
            current: expected.every(([name, version]) => versions.get(name) === version),
          };
        },
        catch: (cause) =>
          new EDASessionStoreError({ message: `reading checkpoint metadata: ${String(cause)}` }),
      });
      const result = (
        status: EDAMigrationCheckpointResult["status"],
        checkpointsWritten: number,
      ) => ({ status, headSeq, schemaVersion, checkpointsWritten, elapsedMs: Date.now() - start });
      if (headSeq === 0) return result("empty", 0);
      if (current) return result("up_to_date", 0);
      const { state, reducerStates } = yield* hydrateSessionState(store, reducers, headSeq);
      const checkpoints = buildReducerCheckpointSnapshot(reducers, {
        reduced: state,
        reducerStates,
        updatedAtMs: Date.now(),
      });
      // Replay yields between pages. Compare and save in the same synchronous DO callback
      // so a concurrent append can never cause an older operator snapshot to replace a newer one.
      const saved = yield* Effect.try({
        try: () => {
          if (log.head() !== headSeq) return false;
          Effect.runSync(store.saveReducerCheckpoints(checkpoints));
          return true;
        },
        catch: (cause) =>
          new EDASessionStoreError({ message: `saving migration checkpoints: ${String(cause)}` }),
      });
      if (saved) return result("migrated", checkpoints.length);
    }
    return yield* new EDASessionStoreError({
      message: `saving migration checkpoints: concurrent appends prevented checkpointing after ${maxMigrationCheckpointAttempts} attempts`,
    });
  }).pipe(Effect.withSpan("agent.storage.migrate_and_checkpoint"));
  return input.trace?.parent
    ? operation.pipe(Effect.withParentSpan(toEdaExternalSpan(input.trace.parent)))
    : operation;
};
