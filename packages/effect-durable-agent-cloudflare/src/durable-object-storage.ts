import type { SessionId } from "effect-durable-agent/types/core";
import type { DurableObjectTranscriptOptions } from "./durable-object-transcript-maintenance";

/**
 * Minimal synchronous SQL cursor surface used by Cloudflare Durable Object storage.
 *
 * This type is host-only on purpose: framework services should depend on
 * `EDASessionStore`, not Cloudflare's SQL API.
 */
export interface DurableObjectSqlCursor<Row> {
  readonly one: () => Row;
  readonly toArray: () => Array<Row>;
  readonly [Symbol.iterator]?: () => Iterator<Row>;
}

/** Minimal synchronous SQL executor surface used by Cloudflare Durable Object storage. */
export interface DurableObjectSqlStorage {
  readonly exec: <Row = Record<string, unknown>>(
    query: string,
    ...bindings: ReadonlyArray<unknown>
  ) => DurableObjectSqlCursor<Row>;
}

/**
 * Durable Object storage capabilities needed by EDA SQL adapters.
 *
 * The `transactionSync` callback must remain purely synchronous. Adapter code
 * may run SQL here; model calls, live publish, and Effect suspension must stay
 * outside the callback.
 */
export interface DurableObjectSessionStorage {
  readonly sql: DurableObjectSqlStorage;
  readonly transactionSync: <A>(closure: () => A) => A;
}

/**
 * Construction options for one session-scoped Durable Object session store.
 *
 * One Durable Object SQLite database represents one EDA session, so `sessionId`
 * is fixed at layer construction and not a method parameter.
 */
export interface DurableObjectSessionStoreOptions {
  readonly eventKeyExtractors?:
    | ReadonlyArray<import("effect-durable-agent/services/session-store").EDAEventKeyExtractor>
    | undefined;
  readonly sessionId: SessionId;
  readonly storage: DurableObjectSessionStorage;
  /**
   * Transcript definitions to maintain inside every append. Without it the store maintains no
   * transcript; the Durable Object host always supplies one.
   */
  readonly transcript?: DurableObjectTranscriptOptions;
}

/** Format tag for EDA SQLite snapshots exported by `exportDurableObjectSqliteSnapshot`. */
export const durableObjectSqliteSnapshotFormat = "eda-sqlite-snapshot/v1";

type SnapshotBlobValue = { readonly $blob: string } | { readonly bytes: ReadonlyArray<number> };
type SnapshotValue = null | number | string | SnapshotBlobValue;
type SnapshotRow = Readonly<Record<string, SnapshotValue>>;
interface SchemaObject {
  readonly type: "table" | "index";
  readonly name: string;
  readonly sql: string;
}
export interface DurableObjectSqliteSnapshot {
  readonly format: typeof durableObjectSqliteSnapshotFormat;
  readonly schemaVersion: number;
  readonly capturedAtMs: number;
  readonly tables: ReadonlyArray<string>;
  readonly ddl: ReadonlyArray<SchemaObject>;
  readonly rowsByTable: Readonly<Record<string, ReadonlyArray<SnapshotRow>>>;
  readonly totalRows: number;
  readonly approxBytes: number;
}
const quoteIdentifier = (name: string) => '"' + name.replaceAll('"', '""') + '"';

const bytesToBase64 = (bytes: Uint8Array): string => {
  const chunkSize = 0x8000;
  let binary = "";
  for (let offset = 0; offset < bytes.length; offset += chunkSize) {
    const slice = bytes.subarray(offset, offset + chunkSize);
    binary += String.fromCharCode(...slice);
  }
  return btoa(binary);
};

const base64ToBytes = (encoded: string): Uint8Array => {
  const binary = atob(encoded);
  const bytes = new Uint8Array(binary.length);
  for (let index = 0; index < binary.length; index += 1) {
    bytes[index] = binary.charCodeAt(index);
  }
  return bytes;
};

/** Capture a read-only, ordered export of the EDA tables without building a runtime. */
export const exportDurableObjectSqliteSnapshot = (
  storage: Pick<DurableObjectSessionStorage, "sql">,
  options: { readonly now?: () => number } = {},
): DurableObjectSqliteSnapshot => {
  const { sql } = storage;
  const ddl = sql
    .exec<SchemaObject>(`SELECT type, name, sql FROM sqlite_master
    WHERE type IN ('index','table') AND tbl_name GLOB '_eda_*' AND sql IS NOT NULL
    ORDER BY CASE type WHEN 'table' THEN 0 ELSE 1 END, name`)
    .toArray();
  const tables = ddl.filter((obj) => obj.type === "table").map((obj) => obj.name);
  const rowsByTable: Record<string, SnapshotRow[]> = {};
  let totalRows = 0;
  let approxBytes = 0;
  for (const item of ddl) {
    approxBytes += item.name.length + item.sql.length + 32;
  }
  for (const table of tables) {
    const primaryKey = sql
      .exec<{ name: string }>(
        "SELECT name FROM pragma_table_info(?) WHERE pk > 0 ORDER BY pk",
        table,
      )
      .toArray()
      .map(({ name }) => quoteIdentifier(name));
    const order = primaryKey.length === 0 ? "rowid" : primaryKey.join(",");
    const rows = sql
      .exec<Record<string, null | number | string | ArrayBuffer | Uint8Array>>(
        `SELECT * FROM ${quoteIdentifier(table)} ORDER BY ${order}`,
      )
      .toArray();
    rowsByTable[table] = rows.map((row) => {
      const encodedRow: Record<string, SnapshotValue> = {};
      for (const [column, value] of Object.entries(row)) {
        approxBytes += column.length + 6;
        if (value instanceof ArrayBuffer) {
          const encoded = bytesToBase64(new Uint8Array(value));
          approxBytes += encoded.length + 14;
          encodedRow[column] = { $blob: encoded };
        } else if (ArrayBuffer.isView(value)) {
          const encoded = bytesToBase64(
            new Uint8Array(value.buffer, value.byteOffset, value.byteLength),
          );
          approxBytes += encoded.length + 14;
          encodedRow[column] = { $blob: encoded };
        } else if (typeof value === "string") {
          approxBytes += value.length + 2;
          encodedRow[column] = value;
        } else {
          approxBytes += 8;
          encodedRow[column] = value;
        }
      }
      return encodedRow;
    });
    totalRows += rows.length;
  }
  const schemaVersion = tables.includes("_eda_schema_migrations")
    ? sql
        .exec<{ version: number }>(
          "SELECT COALESCE(MAX(id), 0) AS version FROM _eda_schema_migrations",
        )
        .one().version
    : 0;
  return {
    format: durableObjectSqliteSnapshotFormat as typeof durableObjectSqliteSnapshotFormat,
    schemaVersion,
    tables,
    ddl,
    rowsByTable,
    capturedAtMs: (options.now ?? Date.now)(),
    totalRows,
    approxBytes,
  };
};

/** Restore a trusted offline export to a fresh database (or drop `_eda_*` first when `replace: true`) in one transaction. */
export const restoreDurableObjectSqliteSnapshot = (
  storage: DurableObjectSessionStorage,
  snapshot: DurableObjectSqliteSnapshot,
  options: { readonly replace?: boolean } = {},
): void =>
  storage.transactionSync(() => {
    if (snapshot.format !== undefined && snapshot.format !== durableObjectSqliteSnapshotFormat) {
      throw new Error(`Unsupported EDA SQLite snapshot format: ${String(snapshot.format)}`);
    }
    for (const table of snapshot.tables) {
      if (!table.startsWith("_eda_")) {
        throw new Error(`Snapshot table must use the _eda_ prefix: ${table}`);
      }
    }
    for (const item of snapshot.ddl) {
      if (item.type === "table" && !item.name.startsWith("_eda_")) {
        throw new Error(`Snapshot DDL table must use the _eda_ prefix: ${item.name}`);
      }
    }
    const { sql } = storage;
    const existing = sql
      .exec<{ readonly name: string }>(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name GLOB '_eda_*'",
      )
      .toArray();
    if (existing.length > 0) {
      if (options.replace !== true) {
        throw new Error("Snapshot restore requires an empty EDA database");
      }
      for (const table of existing) {
        sql.exec(`DROP TABLE IF EXISTS ${quoteIdentifier(table.name)}`);
      }
    }
    for (const item of snapshot.ddl) if (item.type === "table") sql.exec(item.sql);
    for (const table of snapshot.tables) {
      for (const row of snapshot.rowsByTable[table] ?? []) {
        const columns = Object.keys(row);
        if (columns.length === 0) continue;
        sql.exec(
          `INSERT INTO ${quoteIdentifier(table)} (${columns.map(quoteIdentifier).join(",")}) VALUES (${columns.map(() => "?").join(",")})`,
          ...columns.map((column) => {
            const value = row[column];
            if (value !== null && typeof value === "object") {
              return "$blob" in value
                ? base64ToBytes(value.$blob).buffer
                : Uint8Array.from(value.bytes).buffer;
            }
            return value;
          }),
        );
      }
    }
    for (const item of snapshot.ddl) if (item.type === "index") sql.exec(item.sql);
  });
