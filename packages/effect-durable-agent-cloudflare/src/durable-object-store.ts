import { writeSinkCursor } from "./durable-object-sink-checkpoints";
import type { SinkCursorCommit } from "effect-durable-agent/services/session-store";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import {
  SequenceNumber,
  SessionId,
  SummaryId,
  durablePosition,
} from "effect-durable-agent/types/core";
import { CompactionSummaryArtifact } from "effect-durable-agent/domain/context-projection";
import {
  SummaryCreatedPayload,
  ContextRebasedPayload,
  DurableEventEnvelope,
  assistantMessageCommittedEventType,
  assistantMessageImportedEventType,
  assistantPartialCommittedEventType,
  commandAdmittedEventType,
  commandCancelledEventType,
  commandCompletedEventType,
  commandFailedEventType,
  commandStartedEventType,
  contextRebasedEventType,
  decodeDurableEventSync,
  effectDurableAgentNamespace,
  maxAppEventBytes,
  steeringMessageQueuedEventType,
  summaryCreatedEventType,
  systemMessageCommittedEventType,
  userMessageCommittedEventType,
} from "effect-durable-agent/types/events";
import {
  CommittedDurableEvent,
  DurableAppendBatch,
  DurableAppendEntry,
  EDASessionStore,
  EDASessionStoreError,
  commandLifecycleEventTypes,
  commandRecordFromEvents,
  frameworkEventKeys,
  frameworkKeyEventTypes,
  toolCreationFamily,
  validateAppEventKeys,
  queryLimit,
  type EDAEventKeyExtractor,
  type EDAEventKey,
  type QueryEventsByTypeInput,
  type QueryEventsByKeyInput,
  type EDAReducerCheckpoint,
  type FindEventByDedupeKeyInput,
  type EDASessionStoreShape,
  type SaveReducerCheckpointInput,
} from "effect-durable-agent/services/session-store";
import { annotateEdaSpan, committedBatchAttributes } from "effect-durable-agent/services/tracing";
import { stringifyJsonForColumn } from "./durable-object-json";
import {
  emptyTranscriptEffects,
  maintainTranscriptsOnAppend,
  publishTranscriptEffects,
  type DurableObjectTranscriptOptions,
  type TranscriptEventLog,
} from "./durable-object-transcript-maintenance";
import {
  builderFailureColumnStatements,
  transcriptTableStatements,
} from "./durable-object-transcript-tables";
import type {
  DurableObjectSessionStorage,
  DurableObjectSessionStoreOptions,
  DurableObjectSqlCursor,
  DurableObjectSqlStorage,
} from "./durable-object-storage";

export { durableObjectSerializedJsonHardCapBytes } from "./durable-object-json";

const ProjectionPayload = Schema.Record(Schema.String, Schema.Unknown);
const AdmittedCommandProjection = Schema.Struct({
  commandId: Schema.Unknown,
  idempotencyKey: Schema.optionalKey(Schema.Unknown),
});

interface DurableObjectEventRow {
  readonly seq: number;
  readonly event_id: string;
  readonly namespace: string;
  readonly type: string;
  readonly schema_version: number;
  readonly created_at_ms: number;
  readonly trace_json: string;
  readonly fact_json: string;
  readonly body_json?: string | null;
  readonly dedupe_key: string | null;
}

/** Every `_eda_event_log` column a committed event is rebuilt from. */
const eventLogColumns =
  "seq, event_id, namespace, type, schema_version, created_at_ms, trace_json, fact_json, dedupe_key";
const eventLogAliasedColumns =
  "e.seq, e.event_id, e.namespace, e.type, e.schema_version, e.created_at_ms, e.trace_json, e.fact_json, e.dedupe_key";

const contextMessageEventTypes = new Set<string>([
  systemMessageCommittedEventType,
  userMessageCommittedEventType,
  steeringMessageQueuedEventType,
  assistantMessageCommittedEventType,
  assistantMessageImportedEventType,
  assistantPartialCommittedEventType,
]);

// Fetch sidecars for the bounded page in the same statement. CASE only visits
// the sidecar index used by the current framework event's encoding.
const eventLogWithBodies = `SELECT ${eventLogAliasedColumns},
  CASE WHEN e.namespace = '${effectDurableAgentNamespace}' THEN CASE
    WHEN e.type IN (${Array.from(contextMessageEventTypes, (type) => `'${type}'`).join(",")})
      THEN (SELECT payload_json FROM _eda_context_messages WHERE context_seq = e.seq)
    WHEN e.type = '${commandAdmittedEventType}'
      THEN (SELECT payload_json FROM _eda_command_inputs WHERE admitted_seq = e.seq)
    WHEN e.type = '${summaryCreatedEventType}'
      THEN (SELECT payload_json FROM _eda_context_summaries WHERE created_seq = e.seq)
  END END AS body_json
  FROM _eda_event_log e`;

interface DurableObjectEventHeadRow {
  readonly head: number | null;
}

interface DurableObjectEventPageCursor {
  readonly afterSeq: SequenceNumber;
  readonly throughSeq: SequenceNumber | undefined;
}

interface DurableObjectMigrationRow {
  readonly version: number | null;
}

interface DurableObjectMessagePayloadRow {
  readonly context_seq: number;
  readonly payload_json: string;
}

interface DurableObjectSummaryPayloadRow {
  readonly payload_json: string;
}

interface DurableObjectCommandLookupRow {
  readonly admitted_seq: number;
}

interface DurableObjectCommandInputPayloadRow {
  readonly payload_json: string;
}

interface DurableObjectReducerCheckpointRow {
  readonly reducer_name: string;
  readonly schema_version: number;
  readonly through_seq: number;
  readonly payload_json: string;
  readonly updated_at_ms: number;
}

/** Squashed pre-release framework schema. */
const durableObjectSessionStoreSchemaVersion = 1;
/** Forward migration adding the transcript projection, log incarnation and alarm wakeups. */
const durableObjectTranscriptSchemaVersion = 2;
/** Forward migration adding the consecutive-failure counts that bound builder retries. */
const durableObjectBuilderFailuresSchemaVersion = 3;
/** Forward migration adding app dedupe keys, unique per `(namespace, type, dedupe_key)`. */
const durableObjectDedupeKeySchemaVersion = 4;

export const durableObjectEventKeysAndChunksSchemaVersion = 5;
export const durableObjectReducerCheckpointChunksSchemaVersion = 6;
/** Forward migration adding durable monotonic lease request sequence table `_eda_lease_request_seq`. */
export const durableObjectLeaseRequestSeqSchemaVersion = 7;
export const durableObjectEventChunkThresholdBytes = 1_000_000;
export const durableObjectEventLogicalCapBytes = maxAppEventBytes;
// JSON.stringify never emits leading whitespace. Even an app fact shaped exactly
// like this marker stays distinguishable, while SQLite's JSON functions can read every row.
const chunkPrefix = '\n{"$edaChunkedPayload":1,"chunks":';
const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { ignoreBOM: true });

const encodeChunkedJson = (
  value: unknown,
  column: string,
  meta?: { readonly runId?: string; readonly toolName?: string },
): { readonly json: string; readonly chunks?: ReadonlyArray<string> } => {
  const json = JSON.stringify(value);
  if (json === undefined) throw new Error(`${column} is not JSON serializable`);
  if (json.length <= durableObjectEventChunkThresholdBytes / 3) return { json };
  const bytes = encoder.encode(json);
  if (bytes.length <= durableObjectEventChunkThresholdBytes) return { json };
  if (bytes.length > durableObjectEventLogicalCapBytes)
    throw new Error(`${column} exceeds hard cap of ${durableObjectEventLogicalCapBytes} bytes`);
  const chunks: string[] = [];
  for (let start = 0; start < bytes.length;) {
    let end = Math.min(bytes.length, start + durableObjectEventChunkThresholdBytes);
    while (end < bytes.length && ((bytes[end] ?? 0) & 0xc0) === 0x80) end--;
    chunks.push(decoder.decode(bytes.subarray(start, end)));
    start = end;
  }
  const header: Record<string, unknown> = { $edaChunkedPayload: 1, chunks: chunks.length };
  if (meta?.runId !== undefined) header["runId"] = meta.runId;
  if (meta?.toolName !== undefined) header["toolName"] = meta.toolName;
  return { json: `\n${JSON.stringify(header)}`, chunks };
};

const parseChunkCount = (payloadJson: string): number => {
  const header: unknown = JSON.parse(payloadJson);
  return typeof header === "object" &&
    header !== null &&
    "chunks" in header &&
    typeof header.chunks === "number"
    ? header.chunks
    : 0;
};

const reassembleChunks = (
  count: number,
  chunks: ReadonlyArray<{ readonly chunk_index: number; readonly chunk_text: string }>,
  description: string,
): string => {
  if (
    !Number.isInteger(count) ||
    count <= 0 ||
    chunks.length !== count ||
    chunks.some((chunk, i) => chunk.chunk_index !== i)
  ) {
    throw new Error(`Incomplete ${description}`);
  }
  return chunks.map((chunk) => chunk.chunk_text).join("");
};

const encodeFact = (
  value: unknown,
  meta?: { readonly runId?: string; readonly toolName?: string },
) => {
  const encoded = encodeChunkedJson(value, "_eda_event_log.fact_json", meta);
  return encoded.chunks === undefined
    ? { factJson: encoded.json }
    : { factJson: encoded.json, chunks: encoded.chunks };
};

const storedFact = (
  sql: DurableObjectSqlStorage,
  row: Pick<DurableObjectEventRow, "seq" | "fact_json">,
): string => {
  if (!row.fact_json.startsWith(chunkPrefix)) return row.fact_json;
  const count = parseChunkCount(row.fact_json);
  const chunks = sql
    .exec<{ chunk_index: number; chunk_text: string }>(
      "SELECT chunk_index, chunk_text FROM _eda_event_payload_chunks WHERE seq = ? ORDER BY chunk_index",
      row.seq,
    )
    .toArray();
  return reassembleChunks(count, chunks, `event payload at seq ${row.seq}`);
};

const storedReducerCheckpointPayload = (
  sql: DurableObjectSqlStorage,
  row: Pick<DurableObjectReducerCheckpointRow, "reducer_name" | "payload_json">,
): string => {
  if (!row.payload_json.startsWith(chunkPrefix)) return row.payload_json;
  const count = parseChunkCount(row.payload_json);
  const chunks = sql
    .exec<{ chunk_index: number; chunk_text: string }>(
      "SELECT chunk_index, chunk_text FROM _eda_reducer_checkpoint_chunks WHERE reducer_name = ? ORDER BY chunk_index",
      row.reducer_name,
    )
    .toArray();
  return reassembleChunks(count, chunks, `reducer checkpoint payload for ${row.reducer_name}`);
};

const readToolCreation = (sql: DurableObjectSqlStorage, id: string) => {
  const row = sql
    .exec<{
      run_id: string | null;
      tool_name: string | null;
    }>(
      `SELECT json_extract(e.fact_json, '$.runId') AS run_id,
              COALESCE(json_extract(e.fact_json, '$.toolName'), json_extract(e.fact_json, '$.promptPart.name')) AS tool_name
         FROM _eda_event_keys k
         JOIN _eda_event_log e ON k.seq = e.seq
        WHERE k.family = ? AND k.entity_key = ?
          AND e.namespace = ? AND e.type = 'ToolCallCreated'
        ORDER BY k.seq DESC LIMIT 1`,
      toolCreationFamily,
      id,
      effectDurableAgentNamespace,
    )
    .toArray()[0];
  if (row === undefined) return undefined;
  return {
    ...(row.run_id === null ? {} : { runId: row.run_id }),
    ...(row.tool_name === null ? {} : { toolName: row.tool_name }),
  };
};

const writeKeys = (sql: DurableObjectSqlStorage, bindings: ReadonlyArray<string | number>) => {
  // Cloudflare accepts up to 100 bound parameters per statement.
  for (let i = 0; i < bindings.length; i += 99) {
    const page = bindings.slice(i, i + 99);
    sql.exec(
      "INSERT OR IGNORE INTO _eda_event_keys (family, entity_key, seq) VALUES " +
        Array(page.length / 3)
          .fill("(?,?,?)")
          .join(","),
      ...page,
    );
  }
};

const migrateEventKeysAndChunks = (sql: DurableObjectSqlStorage) => {
  sql.exec(`CREATE TABLE IF NOT EXISTS _eda_event_keys (
    family TEXT NOT NULL, entity_key TEXT NOT NULL, seq INTEGER NOT NULL,
    PRIMARY KEY(family, entity_key, seq)) WITHOUT ROWID`);
  sql.exec(`CREATE TABLE IF NOT EXISTS _eda_event_payload_chunks (
    seq INTEGER NOT NULL, chunk_index INTEGER NOT NULL, chunk_text TEXT NOT NULL,
    PRIMARY KEY(seq, chunk_index)) WITHOUT ROWID`);
  let after = 0;
  const placeholders = frameworkKeyEventTypes.map(() => "?").join(",");
  for (;;) {
    // Keep each JS page under 64 * 32 KiB plus one v4 fact. Unusually large
    // facts are fetched and parsed one at a time, only for key-carrying types.
    const rows = sql
      .exec<{ seq: number; type: string; keys_json: string | null }>(
        `SELECT seq, type, CASE WHEN length(CAST(fact_json AS BLOB)) <= 32768 THEN fact_json END AS keys_json
       FROM _eda_event_log NOT INDEXED WHERE seq > ? AND namespace = ? AND type IN (${placeholders})
       ORDER BY seq LIMIT 64`,
        after,
        effectDurableAgentNamespace,
        ...frameworkKeyEventTypes,
      )
      .toArray();
    const bindings: Array<string | number> = [];
    const created = new Map<string, unknown>();
    for (const row of rows) {
      const payload = JSON.parse(
        row.keys_json ??
          sql
            .exec<{ fact_json: string }>(
              "SELECT fact_json FROM _eda_event_log WHERE seq = ?",
              row.seq,
            )
            .one().fact_json,
      );
      for (const key of frameworkEventKeys(
        effectDurableAgentNamespace,
        row.type,
        payload,
        (id) => created.get(id) ?? readToolCreation(sql, id),
      )) {
        bindings.push(key.family, key.entityKey, row.seq);
        if (key.family === toolCreationFamily)
          created.set(key.entityKey, {
            runId: payload.runId,
            toolName: payload.toolName ?? payload.promptPart?.name,
          });
      }
      after = row.seq;
    }
    writeKeys(sql, bindings);
    if (rows.length < 64) break;
  }
  sql.exec(
    "INSERT INTO _eda_schema_migrations (id) VALUES (?)",
    durableObjectEventKeysAndChunksSchemaVersion,
  );
};

/**
 * Bound one synchronous DO SQLite event-log read/decode to a small CPU and memory slice.
 *
 * A single logical event can already approach the per-row JSON hard cap, and logical decode may
 * touch sidecar rows. Sixteen rows keeps worst-case page memory materially below isolate limits
 * while still amortizing SQL cursor setup for normal small framework events. Revisit with page
 * duration/byte telemetry before increasing.
 */
const durableObjectEventReadPageRows = 16;

/**
 * Durable Object SQLite-backed implementation of the semantic `EDASessionStore`.
 *
 * This adapter is the only place EDA framework storage code touches DO SQL. It
 * translates domain append intent into synchronous SQLite writes while keeping
 * `SessionState` and runners SQL-agnostic.
 */
export class DurableObjectSessionStore {
  /** Apply every pending schema migration in one synchronous transaction. */
  static readonly migrate = (storage: DurableObjectSessionStorage) =>
    migrateDurableObjectSessionStore(storage);

  /** Build a session-scoped store after migrations have completed. */
  static readonly make = ({
    sessionId,
    storage,
    transcript,
    eventKeyExtractors,
  }: DurableObjectSessionStoreOptions) =>
    Effect.gen(function* () {
      yield* DurableObjectSessionStore.migrate(storage);
      return makeDurableObjectSessionStore(sessionId, storage, transcript, eventKeyExtractors);
    });

  /** Layer constructor used by the Durable Object host runtime graph. */
  static readonly layer = (options: DurableObjectSessionStoreOptions) =>
    Layer.effect(EDASessionStore, DurableObjectSessionStore.make(options));
}

/** Upgrade existing objects without rewriting their event rows. */
const migrateDurableObjectSessionStore = (storage: DurableObjectSessionStorage) =>
  Effect.try({
    try: () =>
      storage.transactionSync(() => {
        const { sql } = storage;
        sql.exec(`
          CREATE TABLE IF NOT EXISTS _eda_schema_migrations (
            id INTEGER PRIMARY KEY,
            applied_at TEXT NOT NULL DEFAULT (datetime('now'))
          )
        `);

        const currentVersion =
          sql
            .exec<DurableObjectMigrationRow>(
              "SELECT COALESCE(MAX(id), 0) AS version FROM _eda_schema_migrations",
            )
            .one().version ?? 0;

        if (currentVersion < durableObjectSessionStoreSchemaVersion) {
          sql.exec(`
            CREATE TABLE IF NOT EXISTS _eda_event_log (
              seq INTEGER PRIMARY KEY AUTOINCREMENT,
              event_id TEXT NOT NULL UNIQUE,
              namespace TEXT NOT NULL,
              type TEXT NOT NULL,
              schema_version INTEGER NOT NULL,
              created_at_ms INTEGER NOT NULL,
              trace_json TEXT NOT NULL,
              fact_json TEXT NOT NULL
            )
          `);
          sql.exec(`
            CREATE INDEX IF NOT EXISTS _eda_event_log_namespace_type_seq_idx
              ON _eda_event_log(namespace, type, seq)
          `);

          sql.exec(`
            CREATE TABLE IF NOT EXISTS _eda_command_state (
              command_id TEXT PRIMARY KEY,
              admitted_seq INTEGER NOT NULL,
              status TEXT NOT NULL,
              idempotency_key TEXT,
              payload_json TEXT NOT NULL
            )
          `);
          sql.exec(`
            CREATE TABLE IF NOT EXISTS _eda_command_inputs (
              command_id TEXT PRIMARY KEY,
              admitted_seq INTEGER NOT NULL UNIQUE,
              payload_json TEXT NOT NULL
            )
          `);
          sql.exec(`
            CREATE INDEX IF NOT EXISTS _eda_command_state_status_seq_idx
              ON _eda_command_state(status, admitted_seq)
          `);
          sql.exec(`
            CREATE UNIQUE INDEX IF NOT EXISTS _eda_command_state_idempotency_idx
              ON _eda_command_state(idempotency_key) WHERE idempotency_key IS NOT NULL
          `);
          sql.exec(`
            CREATE TABLE IF NOT EXISTS _eda_context_messages (
              message_id TEXT PRIMARY KEY,
              context_seq INTEGER NOT NULL UNIQUE,
              payload_json TEXT NOT NULL
            )
          `);
          sql.exec(`
            CREATE INDEX IF NOT EXISTS _eda_context_messages_context_seq_idx
              ON _eda_context_messages(context_seq)
          `);
          sql.exec(`
            CREATE TABLE IF NOT EXISTS _eda_context_summaries (
              summary_id TEXT PRIMARY KEY,
              created_seq INTEGER NOT NULL UNIQUE,
              payload_json TEXT NOT NULL
            )
          `);
          sql.exec(`
            CREATE INDEX IF NOT EXISTS _eda_context_summaries_created_seq_idx
              ON _eda_context_summaries(created_seq)
          `);
          sql.exec(`
            CREATE TABLE IF NOT EXISTS _eda_reducer_checkpoints (
              reducer_name TEXT PRIMARY KEY,
              schema_version INTEGER NOT NULL,
              through_seq INTEGER NOT NULL,
              payload_json TEXT NOT NULL,
              updated_at_ms INTEGER NOT NULL
            )
          `);
          sql.exec(`
            CREATE TABLE IF NOT EXISTS _eda_sink_cursors (
              sink_name TEXT PRIMARY KEY,
              after_seq INTEGER NOT NULL,
              payload_json TEXT NOT NULL
            )
          `);
          sql.exec(
            "INSERT INTO _eda_schema_migrations (id) VALUES (?)",
            durableObjectSessionStoreSchemaVersion,
          );
        }

        if (currentVersion < durableObjectTranscriptSchemaVersion) {
          for (const statement of transcriptTableStatements) sql.exec(statement);
          sql.exec(
            "INSERT INTO _eda_schema_migrations (id) VALUES (?)",
            durableObjectTranscriptSchemaVersion,
          );
        }

        if (currentVersion < durableObjectBuilderFailuresSchemaVersion) {
          for (const statement of builderFailureColumnStatements) sql.exec(statement);
          sql.exec(
            "INSERT INTO _eda_schema_migrations (id) VALUES (?)",
            durableObjectBuilderFailuresSchemaVersion,
          );
        }

        if (currentVersion < durableObjectDedupeKeySchemaVersion) {
          // Every existing row has a NULL key, so the partial index starts empty.
          sql.exec("ALTER TABLE _eda_event_log ADD COLUMN dedupe_key TEXT");
          sql.exec(`
            CREATE UNIQUE INDEX IF NOT EXISTS _eda_event_log_dedupe_key_idx
              ON _eda_event_log(namespace, type, dedupe_key) WHERE dedupe_key IS NOT NULL
          `);
          sql.exec(
            "INSERT INTO _eda_schema_migrations (id) VALUES (?)",
            durableObjectDedupeKeySchemaVersion,
          );
        }
        if (currentVersion < durableObjectEventKeysAndChunksSchemaVersion)
          migrateEventKeysAndChunks(sql);

        if (currentVersion < durableObjectReducerCheckpointChunksSchemaVersion) {
          sql.exec(`
            CREATE TABLE IF NOT EXISTS _eda_reducer_checkpoint_chunks (
              reducer_name TEXT NOT NULL,
              chunk_index INTEGER NOT NULL,
              chunk_text TEXT NOT NULL,
              PRIMARY KEY(reducer_name, chunk_index)
            ) WITHOUT ROWID
          `);
          sql.exec(
            "INSERT INTO _eda_schema_migrations (id) VALUES (?)",
            durableObjectReducerCheckpointChunksSchemaVersion,
          );
        }

        if (currentVersion < durableObjectLeaseRequestSeqSchemaVersion) {
          sql.exec(`
            CREATE TABLE IF NOT EXISTS _eda_lease_request_seq (
              id INTEGER PRIMARY KEY CHECK (id = 1),
              next_id INTEGER NOT NULL
            )
          `);
          sql.exec(
            "INSERT INTO _eda_schema_migrations (id) VALUES (?)",
            durableObjectLeaseRequestSeqSchemaVersion,
          );
        }
      }),
    catch: (error) => durableStoreError("migrating DurableObjectSessionStore", error),
  });

/**
 * Interpret the semantic store API with native DO SQLite.
 *
 * All writes that affect durable ordering happen inside `transactionSync`; replay
 * and lookup reads stay synchronous SQL wrapped in Effect boundaries.
 */
const makeDurableObjectSessionStore = (
  sessionId: SessionId,
  storage: DurableObjectSessionStorage,
  transcript: DurableObjectTranscriptOptions | undefined,
  extractors: ReadonlyArray<EDAEventKeyExtractor> = [],
): EDASessionStoreShape & Required<Pick<EDASessionStoreShape, "schemaVersion">> => {
  const { sql } = storage;
  const ensureSession = (event: DurableEventEnvelope) => {
    if (event.sessionId !== sessionId) {
      throw new Error(
        `DurableObjectSessionStore is scoped to session ${sessionId}; received ${event.sessionId}`,
      );
    }
  };

  /**
   * Insert one append entry or return the existing event it resolves to: the same `eventId`
   * first, then the same `(namespace, type, dedupeKey)`.
   *
   * The event row is the sequence allocator. Artifact/projection writes happen
   * only for newly inserted events, preventing duplicate appends from advancing
   * body rows or metadata; only those are collected into `inserted`.
   */
  const insertOrRead = (
    entry: DurableAppendEntry,
    inserted: Array<CommittedDurableEvent>,
  ): CommittedDurableEvent => {
    const { event } = entry;
    ensureSession(event);
    const existing =
      readCommittedByEventIdOptional(sql, sessionId, event.eventId) ??
      (event.dedupeKey === undefined
        ? undefined
        : readCommittedByDedupeKeyOptional(sql, sessionId, {
            namespace: event.namespace,
            type: event.type,
            dedupeKey: event.dedupeKey,
          }));
    if (existing !== undefined) {
      return existing;
    }

    const encoded = encodeEventLogRow(event);
    sql.exec(
      `
        INSERT INTO _eda_event_log (
          event_id,
          namespace,
          type,
          schema_version,
          created_at_ms,
          trace_json,
          fact_json,
          dedupe_key
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
      `,
      encoded.eventId,
      encoded.namespace,
      encoded.type,
      encoded.schemaVersion,
      encoded.createdAtMs,
      encoded.traceJson,
      encoded.factJson,
      encoded.dedupeKey,
    );
    const row = readEventLogRowByEventId(sql, event.eventId);
    encoded.chunks?.forEach((chunk, i) =>
      sql.exec(
        "INSERT INTO _eda_event_payload_chunks (seq, chunk_index, chunk_text) VALUES (?, ?, ?)",
        row.seq,
        i,
        chunk,
      ),
    );
    applySynchronousProjections(sql, entry, SequenceNumber.make(row.seq), encoded.factJson);
    const committed = rowToCommittedDurableEvent(sql, row, sessionId);
    const keys: EDAEventKey[] = [
      ...frameworkEventKeys(event.namespace, event.type, event.payload, (id) =>
        readToolCreation(sql, id),
      ),
    ];
    for (const extract of extractors) {
      keys.push(...validateAppEventKeys(extract({ position: committed.position, event })));
    }
    writeKeys(
      sql,
      keys.flatMap((key) => [key.family, key.entityKey, row.seq]),
    );
    inserted.push(committed);
    return committed;
  };

  /**
   * Execute an entire append batch as one synchronous SQLite transaction.
   *
   * Transcript maintenance is one batch-level hook inside the same transaction, after every
   * entry. A projection failure freezes only the failing version and never fails the append;
   * its alert is published only after the transaction commits.
   */
  const append = (batch: DurableAppendBatch, checkpoint?: SinkCursorCommit) =>
    Effect.try({
      try: () => {
        const effects = emptyTranscriptEffects();
        const committed = storage.transactionSync(() => {
          const headBeforeBatch = transcript === undefined ? undefined : readEventLogHead(sql);
          const inserted: Array<CommittedDurableEvent> = [];
          const entries = batch.entries.map((entry) => insertOrRead(entry, inserted));
          if (transcript !== undefined && headBeforeBatch !== undefined) {
            maintainTranscriptsOnAppend(
              storage,
              transcript.definitions,
              headBeforeBatch,
              inserted,
              effects,
            );
          }
          if (checkpoint !== undefined)
            writeSinkCursor(sql, checkpoint.sinkName, checkpoint.afterSeq, checkpoint.payload);
          return entries;
        });
        publishTranscriptEffects(transcript?.observer, effects);
        return committed;
      },
      catch: (error) => durableStoreError("appending DurableObjectSessionStore batch", error),
    }).pipe(Effect.tap((committed) => annotateEdaSpan(committedBatchAttributes(committed))));

  const queryEvents = (input: QueryEventsByKeyInput | QueryEventsByTypeInput) =>
    Effect.try({
      try: () => {
        const keyed = "family" in input;
        const seq = keyed ? "k.seq" : "e.seq";
        const bindings: Array<string | number> = keyed
          ? [input.family, input.entityKey]
          : [input.namespace, input.type];
        let query = keyed
          ? "SELECT e.* FROM _eda_event_keys k JOIN _eda_event_log e ON e.seq = k.seq WHERE k.family = ? AND k.entity_key = ?"
          : "SELECT e.* FROM _eda_event_log e WHERE e.namespace = ? AND e.type = ?";
        if (input.afterSeq !== undefined) {
          query += ` AND ${seq} > ?`;
          bindings.push(input.afterSeq);
        }
        if (input.throughSeq !== undefined) {
          query += ` AND ${seq} <= ?`;
          bindings.push(input.throughSeq);
        }
        query += ` ORDER BY ${seq} ${input.order === "desc" ? "DESC" : "ASC"}`;
        const limit = queryLimit(input.limit);
        if (limit !== undefined) {
          query += " LIMIT ?";
          bindings.push(limit);
        }
        return sql
          .exec<DurableObjectEventRow>(query, ...bindings)
          .toArray()
          .map((row) => rowToCommittedDurableEvent(sql, row, sessionId));
      },
      catch: (error) => durableStoreError("querying indexed events", error),
    });
  return {
    sinkCheckpointDomain: storage,
    allocateLeaseRequestId: (minNext) =>
      Effect.try({
        try: () =>
          storage.transactionSync(() => {
            const normalizedMin = Math.max(1, Math.floor(minNext));
            const row = sql
              .exec<{ readonly next_id: number }>(
                "SELECT next_id FROM _eda_lease_request_seq WHERE id = 1",
              )
              .toArray()[0];
            const allocated = Math.max((row?.next_id ?? 0) + 1, normalizedMin);
            sql.exec(
              `INSERT INTO _eda_lease_request_seq (id, next_id) VALUES (1, ?)
               ON CONFLICT(id) DO UPDATE SET next_id = excluded.next_id`,
              allocated,
            );
            return allocated;
          }),
        catch: (error) => durableStoreError("allocating lease request id", error),
      }),
    schemaVersion: () =>
      Effect.try({
        try: () =>
          sql
            .exec<{ version: number }>(
              "SELECT COALESCE(MAX(id), 0) AS version FROM _eda_schema_migrations",
            )
            .one().version,
        catch: (error) => durableStoreError("reading schema version", error),
      }),
    queryEventsByType: queryEvents,
    queryEventsByKey: queryEvents,
    loadCommandRecord: (id) =>
      Effect.try({
        try: () => {
          const placeholders = commandLifecycleEventTypes.map(() => "?").join(",");
          const rows = sql
            .exec<DurableObjectEventRow>(
              `${eventLogWithBodies}
               JOIN _eda_event_keys k ON k.seq = e.seq
               WHERE k.family = 'command' AND k.entity_key = ?
                 AND e.namespace = ? AND e.type IN (${placeholders})
               ORDER BY k.seq ASC`,
              id,
              effectDurableAgentNamespace,
              ...commandLifecycleEventTypes,
            )
            .toArray();
          return commandRecordFromEvents(
            id,
            rows.map((row) => rowToCommittedDurableEvent(sql, row, sessionId)),
          );
        },
        catch: (error) => durableStoreError("loading command record", error),
      }),
    append,
    eventsAfter: (afterSeq) => makeCommittedEventStream(sql, sessionId, afterSeq),
    loadCommittedEventsBySeq: (seqs) =>
      Effect.try({
        try: () => {
          const requested = uniqueSequenceNumbers(seqs).sort((left, right) => left - right);
          const found: CommittedDurableEvent[] = [];
          for (
            let offset = 0;
            offset < requested.length;
            offset += durableObjectEventReadPageRows
          ) {
            const page = requested.slice(offset, offset + durableObjectEventReadPageRows);
            const rows = sql
              .exec<DurableObjectEventRow>(
                `${eventLogWithBodies} WHERE e.seq IN (${page.map(() => "?").join(",")}) ORDER BY e.seq`,
                ...page,
              )
              .toArray();
            for (const [index, seq] of page.entries()) {
              const row = rows[index];
              if (row?.seq !== seq) throw new Error(`no committed event at seq ${seq}`);
              found.push(rowToCommittedDurableEvent(sql, row, sessionId));
            }
          }
          return found;
        },
        catch: (error) =>
          durableStoreError("loading DurableObjectSessionStore events by seq", error),
      }),
    findCommandAdmission: (input) =>
      Effect.try({
        try: () => {
          const row = findCommandAdmissionRow(sql, input.commandId, input.idempotencyKey);
          return row === undefined
            ? undefined
            : readCommittedBySeq(sql, sessionId, row.admitted_seq);
        },
        catch: (error) => durableStoreError("finding command admission", error),
      }),
    findEventByDedupeKey: (input) =>
      Effect.try({
        try: () => readCommittedByDedupeKeyOptional(sql, sessionId, input),
        catch: (error) => durableStoreError("finding event by dedupe key", error),
      }),
    loadSummaryArtifact: (summaryId) =>
      Effect.try({
        try: () => readSummaryPayloadOptional(sql, summaryId),
        catch: (error) => durableStoreError("loading DurableObjectSessionStore summary", error),
      }),
    loadReducerCheckpoint: (name) =>
      Effect.try({
        try: () => readReducerCheckpoint(sql, name),
        catch: (error) =>
          durableStoreError(`loading DurableObjectSessionStore reducer checkpoint ${name}`, error),
      }),
    saveReducerCheckpoint: (checkpoint) =>
      Effect.try({
        try: () => storage.transactionSync(() => writeReducerCheckpoint(sql, checkpoint)),
        catch: (error) =>
          durableStoreError(
            `saving DurableObjectSessionStore reducer checkpoint ${checkpoint.name}`,
            error,
          ),
      }),
    saveReducerCheckpoints: (checkpoints) =>
      Effect.try({
        try: () =>
          storage.transactionSync(() =>
            checkpoints.forEach((checkpoint) => writeReducerCheckpoint(sql, checkpoint)),
          ),
        catch: (error) =>
          durableStoreError("saving DurableObjectSessionStore reducer checkpoints", error),
      }),
  };
};

/** Synchronous committed-log reads for the transcript builder, decoded like every replay. */
export const makeDurableObjectEventLog = (
  sql: DurableObjectSqlStorage,
  sessionId: SessionId,
): TranscriptEventLog => ({
  head: () => readEventLogHead(sql),
  after: (afterSeq, limit) =>
    sql
      .exec<DurableObjectEventRow>(
        `
          SELECT ${eventLogColumns}
          FROM _eda_event_log
          WHERE seq > ?
          ORDER BY seq ASC
          LIMIT ?
        `,
        afterSeq,
        limit,
      )
      .toArray()
      .map((row) => rowToCommittedDurableEvent(sql, row, sessionId)),
});

const makeCommittedEventStream = (
  sql: DurableObjectSqlStorage,
  sessionId: SessionId,
  afterSeq: SequenceNumber,
): Stream.Stream<CommittedDurableEvent, EDASessionStoreError> =>
  Stream.fromPull(
    Effect.sync(() => {
      let cursor: DurableObjectEventPageCursor = { afterSeq, throughSeq: undefined };
      let done = false;
      return Effect.gen(function* () {
        if (done) {
          return yield* Cause.done();
        }
        // DO SQLite is synchronous; yield between bounded pages so eager consumers do not
        // monopolize the isolate with one long replay/decode loop.
        yield* Effect.yieldNow;
        const page = yield* readCommittedEventPage(sql, sessionId, cursor);
        if (page.events.length === 0) {
          done = true;
          return yield* Cause.done();
        }
        if (Option.isSome(page.next)) {
          cursor = page.next.value;
        } else {
          done = true;
        }
        return page.events as readonly [CommittedDurableEvent, ...Array<CommittedDurableEvent>];
      });
    }),
  );

const durableObjectEventPageByteBudget = 4 * 1024 * 1024;

const utf8ByteLength = (text: string): number => {
  let bytes = 0;
  for (let i = 0; i < text.length; i += 1) {
    const code = text.charCodeAt(i);
    if (code <= 0x7f) {
      bytes += 1;
    } else if (code <= 0x7ff) {
      bytes += 2;
    } else if (code >= 0xd800 && code <= 0xdbff && i + 1 < text.length) {
      const next = text.charCodeAt(i + 1);
      if (next >= 0xdc00 && next <= 0xdfff) {
        bytes += 4;
        i += 1;
      } else {
        bytes += 3;
      }
    } else {
      bytes += 3;
    }
  }
  return bytes;
};

const iterateSqlCursor = <Row>(sqlCursor: DurableObjectSqlCursor<Row>): Iterable<Row> => {
  const iter = sqlCursor[Symbol.iterator];
  if (typeof iter === "function") {
    return { [Symbol.iterator]: () => iter.call(sqlCursor) };
  }
  return sqlCursor.toArray();
};

const readCommittedEventPage = (
  sql: DurableObjectSqlStorage,
  sessionId: SessionId,
  cursor: DurableObjectEventPageCursor,
): Effect.Effect<
  {
    readonly events: ReadonlyArray<CommittedDurableEvent>;
    readonly next: Option.Option<DurableObjectEventPageCursor>;
  },
  EDASessionStoreError
> =>
  Effect.try({
    try: () => {
      const throughSeq = cursor.throughSeq ?? readEventLogHead(sql);
      if (cursor.afterSeq >= throughSeq) {
        return { events: [], next: Option.none() };
      }

      const sqlCursor = sql.exec<DurableObjectEventRow>(
        `
          ${eventLogWithBodies}
          WHERE e.seq > ?1 AND e.seq <= ?2
          ORDER BY e.seq ASC
          LIMIT CASE
            WHEN substr(
              (SELECT fact_json FROM _eda_event_log WHERE seq > ?1 AND seq <= ?2 ORDER BY seq ASC LIMIT 1),
              1,
              1
            ) = char(10)
              THEN 1
            ELSE ?3
          END
        `,
        cursor.afterSeq,
        throughSeq,
        durableObjectEventReadPageRows,
      );
      const events: CommittedDurableEvent[] = [];
      let pageBytes = 0;
      let pendingChunkedRow: DurableObjectEventRow | undefined;
      for (const row of iterateSqlCursor(sqlCursor)) {
        // A logical chunked fact or large inline row may occupy most of a reader's memory budget.
        // Always yield at least one event so large facts never stall, then resume at its sequence.
        const chunked = row.fact_json.startsWith(chunkPrefix);
        if (chunked) {
          if (events.length === 0) {
            pendingChunkedRow = row;
            // LIMIT CASE bounds a leading chunked row to 1 row in SQLite, so letting the loop
            // step to `{ done: true }` exhausts and closes Workerd's SqlStorageCursor (which has
            // no `.return()`) before chunk decoding queries `_eda_event_payload_chunks`.
            continue;
          }
          break;
        }
        if (pendingChunkedRow !== undefined) break;
        const rowBytes =
          utf8ByteLength(row.fact_json) +
          (row.body_json === null || row.body_json === undefined
            ? 0
            : utf8ByteLength(row.body_json));
        if (events.length > 0 && pageBytes + rowBytes > durableObjectEventPageByteBudget) {
          break;
        }
        events.push(rowToCommittedDurableEvent(sql, row, sessionId));
        pageBytes += rowBytes;
      }
      if (pendingChunkedRow !== undefined) {
        events.push(rowToCommittedDurableEvent(sql, pendingChunkedRow, sessionId));
      }
      const lastSeq = events.at(-1)?.position.seq ?? cursor.afterSeq;
      return {
        events,
        next:
          lastSeq < throughSeq
            ? Option.some({ afterSeq: lastSeq, throughSeq } satisfies DurableObjectEventPageCursor)
            : Option.none(),
      };
    },
    catch: (error) => durableStoreError("replaying DurableObjectSessionStore events", error),
  });

const readEventLogHead = (sql: DurableObjectSqlStorage): SequenceNumber =>
  SequenceNumber.make(
    sql
      .exec<DurableObjectEventHeadRow>(
        `
          SELECT COALESCE(MAX(seq), 0) AS head
          FROM _eda_event_log
        `,
      )
      .one().head ?? 0,
  );

const uniqueSequenceNumbers = (seqs: ReadonlyArray<SequenceNumber>): Array<SequenceNumber> =>
  Array.from(new Set(seqs.map((seq) => Number(seq)))).map((seq) => SequenceNumber.make(seq));

const readEventLogRowByEventId = (
  sql: DurableObjectSqlStorage,
  eventId: DurableEventEnvelope["eventId"],
): DurableObjectEventRow =>
  sql
    .exec<DurableObjectEventRow>(
      `
        SELECT ${eventLogColumns}
        FROM _eda_event_log
        WHERE event_id = ?
      `,
      eventId,
    )
    .one();

const readCommittedByEventIdOptional = (
  sql: DurableObjectSqlStorage,
  sessionId: SessionId,
  eventId: DurableEventEnvelope["eventId"],
): CommittedDurableEvent | undefined => {
  const row = sql
    .exec<DurableObjectEventRow>(
      `
        SELECT ${eventLogColumns}
        FROM _eda_event_log
        WHERE event_id = ?
      `,
      eventId,
    )
    .toArray()[0];
  return row === undefined ? undefined : rowToCommittedDurableEvent(sql, row, sessionId);
};

const readCommittedByDedupeKeyOptional = (
  sql: DurableObjectSqlStorage,
  sessionId: SessionId,
  input: FindEventByDedupeKeyInput,
): CommittedDurableEvent | undefined => {
  const row = sql
    .exec<DurableObjectEventRow>(
      `
        SELECT ${eventLogColumns}
        FROM _eda_event_log
        WHERE namespace = ? AND type = ? AND dedupe_key = ?
      `,
      input.namespace,
      input.type,
      input.dedupeKey,
    )
    .toArray()[0];
  return row === undefined ? undefined : rowToCommittedDurableEvent(sql, row, sessionId);
};

const readReducerCheckpoint = (
  sql: DurableObjectSqlStorage,
  name: string,
): EDAReducerCheckpoint | undefined => {
  const row = sql
    .exec<DurableObjectReducerCheckpointRow>(
      `
        SELECT reducer_name, schema_version, through_seq, payload_json, updated_at_ms
        FROM _eda_reducer_checkpoints
        WHERE reducer_name = ?
      `,
      name,
    )
    .toArray()[0];
  return row === undefined
    ? undefined
    : {
        name: row.reducer_name,
        schemaVersion: row.schema_version,
        throughSeq: SequenceNumber.make(row.through_seq),
        payload: JSON.parse(storedReducerCheckpointPayload(sql, row)),
        updatedAtMs: row.updated_at_ms,
      };
};

const writeReducerCheckpoint = (
  sql: DurableObjectSqlStorage,
  checkpoint: SaveReducerCheckpointInput,
): void => {
  const encoded = encodeChunkedJson(checkpoint.payload, "_eda_reducer_checkpoints.payload_json");
  sql.exec(
    `
      INSERT INTO _eda_reducer_checkpoints (
        reducer_name,
        schema_version,
        through_seq,
        payload_json,
        updated_at_ms
      ) VALUES (?, ?, ?, ?, ?)
      ON CONFLICT(reducer_name) DO UPDATE SET
        schema_version = excluded.schema_version,
        through_seq = excluded.through_seq,
        payload_json = excluded.payload_json,
        updated_at_ms = excluded.updated_at_ms
    `,
    checkpoint.name,
    checkpoint.schemaVersion,
    checkpoint.throughSeq,
    encoded.json,
    checkpoint.updatedAtMs,
  );
  sql.exec("DELETE FROM _eda_reducer_checkpoint_chunks WHERE reducer_name = ?", checkpoint.name);
  encoded.chunks?.forEach((chunk, i) =>
    sql.exec(
      "INSERT INTO _eda_reducer_checkpoint_chunks (reducer_name, chunk_index, chunk_text) VALUES (?, ?, ?)",
      checkpoint.name,
      i,
      chunk,
    ),
  );
};

const readMessagePayloadByContextSeq = (
  sql: DurableObjectSqlStorage,
  contextSeq: number,
): DurableObjectMessagePayloadRow => {
  const message = sql
    .exec<DurableObjectMessagePayloadRow>(
      `
        SELECT context_seq, payload_json
        FROM _eda_context_messages
        WHERE context_seq = ?
      `,
      contextSeq,
    )
    .toArray()[0];
  if (message === undefined) {
    throw new Error(`Context message at seq ${contextSeq} missing from _eda_context_messages`);
  }
  return message;
};

/**
 * One committed event by seq, or `undefined` when the log has none there. Storage-only: hosts
 * resolve transcript body references through it without starting the runtime.
 */
export const readDurableObjectCommittedEvent = (
  sql: DurableObjectSqlStorage,
  sessionId: SessionId,
  seq: number,
): CommittedDurableEvent | undefined => {
  const row = sql
    .exec<DurableObjectEventRow>(
      `
        SELECT ${eventLogColumns}
        FROM _eda_event_log
        WHERE seq = ?
      `,
      seq,
    )
    .toArray()[0];
  return row === undefined ? undefined : rowToCommittedDurableEvent(sql, row, sessionId);
};

/** One compaction summary artifact by id, or `undefined`. Storage-only. */
export const readDurableObjectSummary = (
  sql: DurableObjectSqlStorage,
  summaryId: SummaryId,
): CompactionSummaryArtifact | undefined => readSummaryPayloadOptional(sql, summaryId);

const readCommittedBySeq = (
  sql: DurableObjectSqlStorage,
  sessionId: SessionId,
  seq: number,
): CommittedDurableEvent => {
  const committed = readDurableObjectCommittedEvent(sql, sessionId, seq);
  if (committed === undefined) throw new Error(`no committed event at seq ${seq}`);
  return committed;
};

const rowToCommittedDurableEvent = (
  sql: DurableObjectSqlStorage,
  row: DurableObjectEventRow,
  sessionId: SessionId,
): CommittedDurableEvent => ({
  position: durablePosition(SequenceNumber.make(row.seq)),
  event: decodeDurableEventSync({
    namespace: row.namespace,
    type: row.type,
    schemaVersion: row.schema_version,
    durability: "durable",
    eventId: row.event_id,
    sessionId,
    createdAtMs: row.created_at_ms,
    trace: JSON.parse(row.trace_json),
    payload: readLogicalPayload(sql, row),
    ...(row.dedupe_key === null ? {} : { dedupeKey: row.dedupe_key }),
  }),
});

interface EncodedEventLogRow {
  readonly eventId: string;
  readonly namespace: string;
  readonly type: string;
  readonly schemaVersion: number;
  readonly createdAtMs: number;
  readonly traceJson: string;
  readonly factJson: string;
  readonly chunks?: ReadonlyArray<string>;
  readonly dedupeKey: string | null;
}

const toolCreationSentinelMeta = (
  namespace: string,
  type: string,
  payload: unknown,
): { readonly runId?: string; readonly toolName?: string } | undefined => {
  if (
    namespace !== effectDurableAgentNamespace ||
    type !== "ToolCallCreated" ||
    typeof payload !== "object" ||
    payload === null
  ) {
    return undefined;
  }
  const runId = Reflect.get(payload, "runId");
  const promptPart = Reflect.get(payload, "promptPart");
  const toolName =
    Reflect.get(payload, "toolName") ??
    (typeof promptPart === "object" && promptPart !== null
      ? Reflect.get(promptPart, "name")
      : undefined);
  return {
    ...(typeof runId === "string" ? { runId } : {}),
    ...(typeof toolName === "string" ? { toolName } : {}),
  };
};

const encodeEventLogRow = (event: DurableEventEnvelope): EncodedEventLogRow => {
  const encoded = Schema.encodeSync(DurableEventEnvelope)(event);
  return {
    eventId: encoded.eventId,
    namespace: encoded.namespace,
    type: encoded.type,
    schemaVersion: encoded.schemaVersion,
    createdAtMs: encoded.createdAtMs,
    traceJson: stringifyJsonForColumn(encoded.trace, "_eda_event_log.trace_json"),
    ...encodeFact(
      eventLogFactPayload(encoded.namespace, encoded.type, encoded.payload),
      toolCreationSentinelMeta(encoded.namespace, encoded.type, encoded.payload),
    ),
    dedupeKey: encoded.dedupeKey ?? null,
  };
};

const readLogicalPayload = (sql: DurableObjectSqlStorage, row: DurableObjectEventRow): unknown => {
  if (row.namespace !== effectDurableAgentNamespace) {
    return JSON.parse(storedFact(sql, row));
  }
  if (row.type === commandAdmittedEventType) {
    if (row.body_json != null) return { command: JSON.parse(row.body_json) };
    const commandId = readCommandIdFromFact(sql, row);
    const command = readCommandInputPayload(sql, commandId);
    return { command };
  }
  if (contextMessageEventTypes.has(row.type)) {
    return JSON.parse(row.body_json ?? readMessagePayloadByContextSeq(sql, row.seq).payload_json);
  }
  if (row.type === summaryCreatedEventType) {
    return {
      ...(JSON.parse(storedFact(sql, row)) as Record<string, unknown>),
      summary:
        row.body_json == null
          ? readSummaryPayloadFromCreatedSeq(sql, row.seq)
          : JSON.parse(row.body_json),
    };
  }
  return JSON.parse(storedFact(sql, row));
};

const eventLogFactPayload = (namespace: string, type: string, payload: unknown): unknown => {
  if (
    namespace !== effectDurableAgentNamespace ||
    typeof payload !== "object" ||
    payload === null
  ) {
    return payload;
  }

  const record = Schema.decodeUnknownSync(Schema.Record(Schema.String, Schema.Unknown))(payload);
  switch (type) {
    case commandAdmittedEventType:
      return { command: commandFact(record.command) };
    case systemMessageCommittedEventType:
      return pick(record, ["messageId"]);
    case userMessageCommittedEventType:
      return pick(record, ["commandId", "messageId"]);
    case steeringMessageQueuedEventType:
      return pick(record, ["commandId", "messageId", "runId"]);
    case assistantMessageCommittedEventType:
    case assistantMessageImportedEventType:
      return pick(record, ["messageId", "runId", "turnId", "inferenceId"]);
    case assistantPartialCommittedEventType:
      return pick(record, ["messageId", "runId", "turnId", "inferenceId", "reason"]);
    case summaryCreatedEventType:
      return pick(record, ["compactionId", "summaryId", "sourceFromSeq", "sourceToSeq"]);
    default:
      return payload;
  }
};

const commandFact = (command: unknown): unknown => {
  if (typeof command !== "object" || command === null) {
    return command;
  }
  const record = command as Record<string, unknown>;
  return record._tag === "SubmitMessage"
    ? pick(record, ["_tag", "commandId", "disposition", "idempotencyKey"])
    : command;
};

const pick = (
  record: Record<string, unknown>,
  keys: ReadonlyArray<string>,
): Record<string, unknown> => {
  const out: Record<string, unknown> = {};
  for (const key of keys) {
    if (record[key] !== undefined) {
      out[key] = record[key];
    }
  }
  return out;
};

const readCommandIdFromFact = (
  sql: DurableObjectSqlStorage,
  row: DurableObjectEventRow,
): string => {
  const {
    command: { commandId },
  } = Schema.decodeUnknownSync(
    Schema.Struct({
      command: Schema.Struct({ commandId: Schema.String }),
    }),
  )(JSON.parse(storedFact(sql, row)));
  if (typeof commandId !== "string") {
    throw new Error(`CommandAdmitted fact at seq ${row.seq} missing command.commandId`);
  }
  return commandId;
};

const readCommandInputPayload = (sql: DurableObjectSqlStorage, commandId: string): unknown => {
  const row = sql
    .exec<DurableObjectCommandInputPayloadRow>(
      `
        SELECT payload_json
        FROM _eda_command_inputs
        WHERE command_id = ?
      `,
      commandId,
    )
    .toArray()[0];
  if (row === undefined) {
    throw new Error(`Command input ${commandId} missing from _eda_command_inputs`);
  }
  return JSON.parse(row.payload_json);
};

const readSummaryPayloadOptional = (
  sql: DurableObjectSqlStorage,
  summaryId: SummaryId,
): CompactionSummaryArtifact | undefined => {
  const row = sql
    .exec<DurableObjectSummaryPayloadRow>(
      `
        SELECT payload_json
        FROM _eda_context_summaries
        WHERE summary_id = ?
      `,
      summaryId,
    )
    .toArray()[0];
  return row === undefined
    ? undefined
    : Schema.decodeUnknownSync(CompactionSummaryArtifact)(JSON.parse(row.payload_json));
};

const readSummaryPayloadFromCreatedSeq = (
  sql: DurableObjectSqlStorage,
  createdSeq: number,
): unknown => {
  const row = sql
    .exec<DurableObjectSummaryPayloadRow>(
      `
        SELECT payload_json
        FROM _eda_context_summaries
        WHERE created_seq = ?
      `,
      createdSeq,
    )
    .toArray()[0];
  if (row === undefined) {
    throw new Error(`SummaryCreated at seq ${createdSeq} missing from _eda_context_summaries`);
  }
  return JSON.parse(row.payload_json);
};

/**
 * Maintain bounded storage projections in the same transaction as the event.
 *
 * These rows are durability aids, not a second source of lifecycle truth: event
 * order still comes from `_eda_event_log.seq`, while projections make command
 * lookup and body-sidecar hydration bounded.
 */
const applySynchronousProjections = (
  sql: DurableObjectSqlStorage,
  entry: DurableAppendEntry,
  seq: SequenceNumber,
  factJson: string,
): void => {
  const { event } = entry;
  if (event.namespace !== effectDurableAgentNamespace) {
    return;
  }

  writeCommandProjection(sql, event, seq, factJson);
  writeCommandInputProjection(sql, event, seq);
  writeMessageProjection(sql, event, seq);
  writeSummaryProjection(sql, event, seq);
  writeContextRebaseProjection(sql, event, seq);
};

const writeCommandProjection = (
  sql: DurableObjectSqlStorage,
  event: DurableEventEnvelope,
  seq: SequenceNumber,
  factJson: string,
): void => {
  const payload = Schema.decodeUnknownSync(ProjectionPayload)(event.payload);
  switch (event.type) {
    case commandAdmittedEventType: {
      const command = Schema.decodeUnknownSync(AdmittedCommandProjection)(payload.command);
      const commandId = command.commandId;
      if (commandId === undefined) {
        throw new Error("CommandAdmitted missing command.commandId");
      }
      sql.exec(
        `
          INSERT INTO _eda_command_state (
            command_id,
            admitted_seq,
            status,
            idempotency_key,
            payload_json
          ) VALUES (?, ?, ?, ?, ?)
          ON CONFLICT(command_id) DO UPDATE SET
            admitted_seq = excluded.admitted_seq,
            status = excluded.status,
            idempotency_key = excluded.idempotency_key,
            payload_json = excluded.payload_json
        `,
        commandId,
        seq,
        "admitted",
        command.idempotencyKey ?? null,
        factJson,
      );
      return;
    }
    case commandStartedEventType:
      writeCommandStatus(sql, payload.commandId, seq, "started", factJson);
      return;
    case commandCompletedEventType:
      writeCommandStatus(sql, payload.commandId, seq, "completed", factJson);
      return;
    case commandFailedEventType:
      writeCommandStatus(sql, payload.commandId, seq, "failed", factJson);
      return;
    case commandCancelledEventType:
      writeCommandStatus(sql, payload.commandId, seq, "cancelled", factJson);
      return;
    default:
      return;
  }
};

const writeCommandStatus = (
  sql: DurableObjectSqlStorage,
  commandId: unknown,
  seq: SequenceNumber,
  status: string,
  payloadJson: string,
): void => {
  if (commandId === undefined) {
    throw new Error(`${status} command event missing commandId`);
  }
  sql.exec(
    `
      INSERT INTO _eda_command_state (
        command_id,
        admitted_seq,
        status,
        idempotency_key,
        payload_json
      ) VALUES (?, ?, ?, NULL, ?)
      ON CONFLICT(command_id) DO UPDATE SET
        status = excluded.status,
        payload_json = excluded.payload_json
    `,
    commandId,
    seq,
    status,
    payloadJson,
  );
};

const writeCommandInputProjection = (
  sql: DurableObjectSqlStorage,
  event: DurableEventEnvelope,
  seq: SequenceNumber,
): void => {
  if (event.type !== commandAdmittedEventType) {
    return;
  }
  const encoded = Schema.encodeSync(DurableEventEnvelope)(event);
  const { command } = Schema.decodeUnknownSync(
    Schema.Struct({ command: Schema.Record(Schema.String, Schema.Unknown) }),
  )(encoded.payload);
  const commandId = command?.commandId;
  if (commandId === undefined) {
    throw new Error("CommandAdmitted missing command.commandId");
  }
  sql.exec(
    `
      INSERT INTO _eda_command_inputs (
        command_id,
        admitted_seq,
        payload_json
      ) VALUES (?, ?, ?)
      ON CONFLICT(command_id) DO UPDATE SET
        admitted_seq = excluded.admitted_seq,
        payload_json = excluded.payload_json
    `,
    commandId,
    seq,
    stringifyJsonForColumn(command, "_eda_command_inputs.payload_json"),
  );
};

/** Persist model-visible message bodies with the seq that exposed them to context. */
const writeMessageProjection = (
  sql: DurableObjectSqlStorage,
  event: DurableEventEnvelope,
  seq: SequenceNumber,
): void => {
  if (!contextMessageEventTypes.has(event.type)) {
    return;
  }

  const encoded = Schema.encodeSync(DurableEventEnvelope)(event);
  const { messageId } = Schema.decodeUnknownSync(Schema.Struct({ messageId: Schema.Unknown }))(
    encoded.payload,
  );
  if (messageId === undefined) {
    throw new Error(`${event.type} missing messageId`);
  }

  sql.exec(
    `
      INSERT INTO _eda_context_messages (
        message_id,
        context_seq,
        payload_json
      ) VALUES (?, ?, ?)
      ON CONFLICT(message_id) DO UPDATE SET
        context_seq = excluded.context_seq,
        payload_json = excluded.payload_json
    `,
    messageId,
    seq,
    stringifyJsonForColumn(encoded.payload, "_eda_context_messages.payload_json"),
  );
};

/**
 * Persist a cumulative summary artifact without making it the active context.
 *
 * `ContextRebased` selects summaries in the framework reduced-state checkpoint;
 * failed compactions can leave orphaned summaries without changing future context.
 */
const writeSummaryProjection = (
  sql: DurableObjectSqlStorage,
  event: DurableEventEnvelope,
  seq: SequenceNumber,
): void => {
  if (event.type !== summaryCreatedEventType) {
    return;
  }

  const payload = Schema.decodeUnknownSync(SummaryCreatedPayload)(event.payload);
  const summaryId = payload.summaryId;
  if (summaryId === undefined) {
    throw new Error("SummaryCreated missing summaryId");
  }
  if (payload.summary === undefined) {
    throw new Error("SummaryCreated requires summary payload");
  }

  const summary = Schema.decodeUnknownSync(CompactionSummaryArtifact)(payload.summary);
  if (summary.summaryId !== summaryId) {
    throw new Error("SummaryCreated summaryId does not match summary payload");
  }
  if (summary.compactionId !== payload.compactionId) {
    throw new Error("SummaryCreated compactionId does not match summary payload");
  }

  sql.exec(
    `
      INSERT INTO _eda_context_summaries (
        summary_id,
        created_seq,
        payload_json
      ) VALUES (?, ?, ?)
      ON CONFLICT(summary_id) DO UPDATE SET
        created_seq = excluded.created_seq,
        payload_json = excluded.payload_json
    `,
    summaryId,
    seq,
    stringifyJsonForColumn(summary, "_eda_context_summaries.payload_json"),
  );
};

/** Validate that `ContextRebased` points at a committed summary sidecar. */
const writeContextRebaseProjection = (
  sql: DurableObjectSqlStorage,
  event: DurableEventEnvelope,
  _seq: SequenceNumber,
): void => {
  if (event.type !== contextRebasedEventType) {
    return;
  }

  const payload = Schema.decodeUnknownSync(ContextRebasedPayload)(event.payload);
  if (payload.summaryId === undefined) {
    throw new Error("ContextRebased missing summaryId");
  }
  const summary = readSummaryPayloadOptional(sql, SummaryId.make(String(payload.summaryId)));
  if (summary === undefined) {
    throw new Error(`ContextRebased references unknown summaryId ${String(payload.summaryId)}`);
  }
  if (summary.compactionId !== payload.compactionId) {
    throw new Error("ContextRebased summary compactionId does not match event payload");
  }
  if (summary.retainedFromContextSeq !== payload.retainedFromContextSeq) {
    throw new Error("ContextRebased retained cursor does not match summary payload");
  }
};

/**
 * Lookup prior command admission through `_eda_command_state` instead of genesis replay.
 *
 * Idempotency key wins over explicit command id so caller-owned retry keys remain
 * the stable dedupe surface for external ingress.
 */
const findCommandAdmissionRow = (
  sql: DurableObjectSqlStorage,
  commandId: unknown,
  idempotencyKey: unknown,
): DurableObjectCommandLookupRow | undefined => {
  if (idempotencyKey !== undefined) {
    const row = sql
      .exec<DurableObjectCommandLookupRow>(
        `
          SELECT admitted_seq
          FROM _eda_command_state
          WHERE idempotency_key = ?
        `,
        idempotencyKey,
      )
      .toArray()[0];
    if (row !== undefined) {
      return row;
    }
  }

  if (commandId === undefined) {
    return undefined;
  }
  return sql
    .exec<DurableObjectCommandLookupRow>(
      `
        SELECT admitted_seq
        FROM _eda_command_state
        WHERE command_id = ?
      `,
      commandId,
    )
    .toArray()[0];
};

const durableStoreError = (operation: string, cause: unknown) =>
  new EDASessionStoreError({
    message:
      cause instanceof Error ? `${operation}: ${cause.message}` : `${operation}: ${String(cause)}`,
  });
