import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as SchemaGetter from "effect/SchemaGetter";
import * as Stream from "effect/Stream";

import {
  DecodedDurableEvent,
  decodeDurableEventSync,
  durableEventEnvelope,
} from "../types/events/durable";

import {
  foldFrameworkBatch,
  initialReducedState,
  type CommandRecord,
} from "../domain/reduced-state";
import {
  frameworkEventKeys,
  toolCreationFamily,
  validateAppEventKeys,
  type EDAEventKeyExtractor,
} from "./event-keys";
export {
  commandLifecycleEventTypes,
  frameworkEventKeys,
  frameworkKeyEventTypes,
  isReservedFrameworkKeyFamily,
  toolCreationFamily,
  validateAppEventKeys,
  type EDAEventKey,
  type EDAEventKeyExtractor,
} from "./event-keys";

import { type CommandIdempotencyKey } from "../types/commands";
import { CompactionSummaryArtifact } from "../domain/context-projection";
import {
  CommandId,
  DurablePosition,
  SequenceNumber,
  SessionId,
  SummaryId,
  durablePosition,
} from "../types/core";
import {
  DurableEventEnvelope,
  EventDedupeKey,
  EventNamespace,
  EventType,
  commandAdmittedEventType,
  contextRebasedEventType,
  summaryCreatedEventType,
} from "../types/events";
import { decodeRetainingExcess } from "../types/events/internal";
import { eventSchemaNamespaces } from "./session-admission";
import {
  initialTranscriptState,
  inMemoryTranscriptWindowSource,
  maintainTranscripts,
  type InMemoryTranscriptState,
} from "../transcript/in-memory";
import { emptyTranscriptMappings, makeTranscriptDefinition } from "../transcript/mapping";
import { TranscriptLogIncarnation } from "../transcript/records";
import {
  EDATranscriptStore,
  type EDATranscriptStoreShape,
  type TranscriptMaintenanceConfig,
} from "../transcript/store";
import { inactiveTranscriptWindow, readTranscriptWindowFrom } from "../transcript/window-read";

export type CommittedDurableEvent<E = DecodedDurableEvent> = {
  readonly position: typeof DurablePosition.Type;
  readonly event: E;
};

/** A durable event after the store has assigned its replay position. */
export const CommittedDurableEvent: Schema.Codec<
  CommittedDurableEvent,
  {
    readonly position: typeof DurablePosition.Encoded;
    readonly event: typeof DurableEventEnvelope.Encoded;
  },
  never,
  never
> = Schema.Struct({
  position: DurablePosition,
  event: DurableEventEnvelope.pipe(
    Schema.decodeTo(Schema.declare<DecodedDurableEvent>(Schema.is(DecodedDurableEvent)), {
      decode: SchemaGetter.transform(decodeDurableEventSync),
      encode: SchemaGetter.transform(durableEventEnvelope),
    }),
  ),
});
/**
 * Store-level failure surfaced by durable append, replay, and hydration APIs.
 *
 * The error intentionally stays storage-semantic rather than SQL-specific so
 * framework services can treat SQL-backed hosts, in-memory tests, and future adapters
 * as the same durability boundary.
 */
export class EDASessionStoreError extends Schema.TaggedError<EDASessionStoreError>()(
  "EDASessionStoreError",
  {
    message: Schema.String,
  },
) {}

/** True when a Cause contains an escaped durable-store failure. */
export const hasEDASessionStoreError = (cause: Cause.Cause<unknown>): boolean =>
  cause.reasons.some(
    (reason) => Cause.isFailReason(reason) && reason.error instanceof EDASessionStoreError,
  );

/**
 * One logical event to persist in the durable session log.
 *
 * Store adapters may split large logical payload fields into sidecar rows after
 * the event insert assigns `seq`, but callers still provide one fat event.
 */
export const DurableAppendEntry = Schema.Struct({
  event: DurableEventEnvelope,
});
export type DurableAppendEntry = typeof DurableAppendEntry.Type;

/**
 * Ordered durable append intent. Adapters assign positions in entry order.
 *
 * This is the single write shape exposed to framework services. It avoids raw
 * SQL and public transaction callbacks while still expressing the full atomic
 * transition EDA needs for events, normalized bodies, and metadata.
 */
export const DurableAppendBatch = Schema.Struct({
  entries: Schema.Array(DurableAppendEntry),
});
export type DurableAppendBatch = typeof DurableAppendBatch.Type;

/** Durable reducer checkpoint row used to hydrate framework and app projections cheaply. */
export interface EDAReducerCheckpoint {
  readonly name: string;
  readonly schemaVersion: number;
  readonly throughSeq: SequenceNumber;
  readonly payload: unknown;
  readonly updatedAtMs: number;
}

/** Input for writing one durable reducer checkpoint. */
export interface SaveReducerCheckpointInput {
  readonly name: string;
  readonly schemaVersion: number;
  readonly throughSeq: SequenceNumber;
  readonly payload: unknown;
  readonly updatedAtMs: number;
}

/** Indexed command-admission lookup used for idempotent ingress. */
export const FindCommandAdmissionInput = Schema.Struct({
  commandId: Schema.optionalKey(CommandId),
  idempotencyKey: Schema.optionalKey(Schema.String),
});
/** Typed command-admission lookup accepted by the semantic store port. */
export interface FindCommandAdmissionInput {
  readonly commandId?: CommandId;
  readonly idempotencyKey?: CommandIdempotencyKey;
}

/** Indexed lookup of the one event a session log holds for a dedupe triple. */
export interface FindEventByDedupeKeyInput {
  readonly namespace: EventNamespace;
  readonly type: EventType;
  readonly dedupeKey: EventDedupeKey;
}

export interface EDACommittedEventQueryOptions {
  readonly afterSeq?: SequenceNumber;
  readonly throughSeq?: SequenceNumber;
  readonly limit?: number;
  readonly order?: "asc" | "desc";
}
export interface QueryEventsByTypeInput extends EDACommittedEventQueryOptions {
  readonly namespace: string;
  readonly type: string;
}
export interface QueryEventsByKeyInput extends EDACommittedEventQueryOptions {
  readonly family: string;
  readonly entityKey: string;
}

export const queryLimit = (limit: number | undefined) =>
  limit === undefined || limit >= Number.MAX_SAFE_INTEGER
    ? undefined
    : Math.max(0, Math.floor(limit) || 0);

/** Replay just the events indexed to this command, including its original admission trace. */
export const commandRecordFromEvents = (
  id: CommandId,
  entries: ReadonlyArray<CommittedDurableEvent>,
) =>
  foldFrameworkBatch(initialReducedState, entries, { skipCommandQueues: true }).state.commands.get(
    id,
  );

export interface SinkCursorCommit {
  readonly sinkName: import("./sink-checkpoint-store").EDASinkName;
  readonly afterSeq: SequenceNumber;
  readonly payload: unknown;
}

/** Semantic durable store contract for one EDA session. */
export interface EDASessionStoreShape {
  readonly queryEventsByType: (
    input: QueryEventsByTypeInput,
  ) => Effect.Effect<ReadonlyArray<CommittedDurableEvent>, EDASessionStoreError>;
  readonly queryEventsByKey: (
    input: QueryEventsByKeyInput,
  ) => Effect.Effect<ReadonlyArray<CommittedDurableEvent>, EDASessionStoreError>;
  readonly loadCommandRecord: (
    commandId: CommandId,
  ) => Effect.Effect<CommandRecord | undefined, EDASessionStoreError>;
  readonly schemaVersion?: () => Effect.Effect<number, EDASessionStoreError>;
  /**
   * Durable strictly monotonic allocator for external lease `requestId` values.
   * Persists the counter independently of the event log so crashes during `Acquiring`
   * (before any `RunLeaseAwaited` or `RunStarted` event commits) never reuse a request id.
   */
  readonly allocateLeaseRequestId?: (
    minNext: number,
  ) => Effect.Effect<number, EDASessionStoreError>;
  /** Identity shared with the checkpoint adapter when append can commit its cursor atomically. */
  readonly sinkCheckpointDomain?: object;
  /**
   * Append durable logical events atomically, preserving input order.
   *
   * Each entry, in order and inside the one append transaction, resolves to:
   * 1. the committed event with the same `eventId`, if one exists; else
   * 2. the committed event with the same `(namespace, type, dedupeKey)`, if the entry has a
   *    `dedupeKey` and one exists; else
   * 3. a newly inserted event.
   *
   * An entry that resolves to an existing event (including one earlier in the same batch) returns
   * that event's own id, payload and position, writes nothing and does not advance the durable
   * head. First write wins. Live publish remains outside the store and is owned by
   * `SessionState` after this succeeds.
   */
  readonly append: (
    batch: DurableAppendBatch,
    checkpoint?: SinkCursorCommit,
  ) => Effect.Effect<ReadonlyArray<CommittedDurableEvent>, EDASessionStoreError>;
  /** Replay committed durable events with `seq > afterSeq`. */
  readonly eventsAfter: (
    afterSeq: SequenceNumber,
  ) => Stream.Stream<CommittedDurableEvent, EDASessionStoreError>;
  /** Load committed durable events by exact sequence number for checkpoint pointer hydration. */
  readonly loadCommittedEventsBySeq: (
    seqs: ReadonlyArray<SequenceNumber>,
  ) => Effect.Effect<ReadonlyArray<CommittedDurableEvent>, EDASessionStoreError>;
  /** Lookup an admitted command without replaying the full journal. */
  readonly findCommandAdmission: (
    input: FindCommandAdmissionInput,
  ) => Effect.Effect<CommittedDurableEvent | undefined, EDASessionStoreError>;
  /** Lookup the event committed for a `(namespace, type, dedupeKey)` triple. */
  readonly findEventByDedupeKey: (
    input: FindEventByDedupeKeyInput,
  ) => Effect.Effect<CommittedDurableEvent | undefined, EDASessionStoreError>;
  /** Load one compacted summary artifact body by id, if it has been saved. */
  readonly loadSummaryArtifact: (
    summaryId: SummaryId,
  ) => Effect.Effect<CompactionSummaryArtifact | undefined, EDASessionStoreError>;
  /** Load one framework or app reducer checkpoint, if it has been saved. */
  readonly loadReducerCheckpoint: (
    name: string,
  ) => Effect.Effect<EDAReducerCheckpoint | undefined, EDASessionStoreError>;
  /** Persist one framework or app reducer checkpoint as a derived cache. */
  readonly saveReducerCheckpoint: (
    checkpoint: SaveReducerCheckpointInput,
  ) => Effect.Effect<void, EDASessionStoreError>;
  /** Persist a reducer checkpoint snapshot atomically across framework and app reducers. */
  readonly saveReducerCheckpoints: (
    checkpoints: ReadonlyArray<SaveReducerCheckpointInput>,
  ) => Effect.Effect<void, EDASessionStoreError>;
}

/**
 * SQL-agnostic durable storage port for one EDA session.
 *
 * Framework services depend on this semantic port rather than raw SQL. Host
 * adapters own physical tables and synchronous transaction mechanics; callers
 * only express durable append/replay/lookup intent.
 */
export class EDASessionStore extends Context.Service<EDASessionStore, EDASessionStoreShape>()(
  "@effect-durable-agent/EDASessionStore",
) {
  /**
   * Deterministic in-memory implementation used by runtime and recovery tests.
   *
   * It also provides `EDATranscriptStore`, maintaining the transcript inside the same append
   * critical section. Without `options.transcript` it maintains the definition with no host
   * mappings.
   */
  static readonly InMemory = (sessionId: SessionId, options?: InMemoryStoreOptions) =>
    inMemoryStoreLayer(sessionId, () => [], options);

  /** In-memory store seeded with a durable prefix; its transcript is built from that prefix. */
  static readonly InMemorySeeded = (
    sessionId: SessionId,
    events: ReadonlyArray<DurableEventEnvelope>,
    options?: InMemoryStoreOptions,
  ) => inMemoryStoreLayer(sessionId, () => seedCommittedEvents(sessionId, events), options);
}

/** Construction options for the in-memory store. */
export interface InMemoryStoreOptions {
  readonly eventKeyExtractors?: ReadonlyArray<EDAEventKeyExtractor>;
  /** Transcript definitions to maintain; defaults to the definition with no host mappings. */
  readonly transcript?: TranscriptMaintenanceConfig;
}

const inMemoryStoreLayer = (
  sessionId: SessionId,
  seed: () => ReadonlyArray<CommittedDurableEvent>,
  options: InMemoryStoreOptions | undefined,
) =>
  Layer.effectContext(
    Effect.gen(function* () {
      const committed = seed();
      const config = options?.transcript ?? {
        current: yield* makeTranscriptDefinition(emptyTranscriptMappings).pipe(Effect.orDie),
      };
      const data = yield* Ref.make<InMemoryStoreData>({
        committed,
        summaries: summariesFromCommittedEvents(committed),
        reducerCheckpoints: new Map(),
        transcript: initialTranscriptState(
          TranscriptLogIncarnation.make(`memory:${sessionId}`),
          config,
          committed,
        ),
        lastLeaseRequestId: 0,
      });
      return Context.make(
        EDASessionStore,
        makeInMemoryStore(sessionId, data, committed, options?.eventKeyExtractors),
      ).pipe(Context.add(EDATranscriptStore, makeInMemoryTranscriptStore(data)));
    }),
  );

interface InMemoryStoreData {
  readonly committed: ReadonlyArray<CommittedDurableEvent>;
  readonly summaries: ReadonlyMap<SummaryId, CompactionSummaryArtifact>;
  readonly reducerCheckpoints: ReadonlyMap<string, EDAReducerCheckpoint>;
  readonly transcript: InMemoryTranscriptState;
  readonly lastLeaseRequestId: number;
}

const seedCommittedEvents = (
  sessionId: SessionId,
  events: ReadonlyArray<DurableEventEnvelope>,
): ReadonlyArray<CommittedDurableEvent> => {
  const seen = new Set<string>();
  const seenKeys = new Set<string>();
  return events.map((event, index) => {
    if (event.sessionId !== sessionId) {
      throw new Error(
        `EDASessionStore.InMemorySeeded is scoped to session ${sessionId}; received ${event.sessionId}`,
      );
    }
    if (seen.has(event.eventId)) {
      throw new Error(`Duplicate seed eventId ${event.eventId}`);
    }
    seen.add(event.eventId);
    if (event.dedupeKey !== undefined) {
      const triple = JSON.stringify([event.namespace, event.type, event.dedupeKey]);
      if (seenKeys.has(triple)) {
        throw new Error(`Duplicate seed dedupe key ${triple}`);
      }
      seenKeys.add(triple);
    }
    return {
      position: durablePosition(SequenceNumber.make(index + 1)),
      event: decodeDurableEventSync(DurableEventEnvelope.make(event)),
    };
  });
};

const summariesFromCommittedEvents = (
  events: ReadonlyArray<CommittedDurableEvent>,
): ReadonlyMap<SummaryId, CompactionSummaryArtifact> => {
  const summaries = new Map<SummaryId, CompactionSummaryArtifact>();
  for (const { event } of events) {
    if (event.type !== summaryCreatedEventType) {
      continue;
    }
    const payload = event.payload;
    if (payload.summary !== undefined) {
      const summary = Schema.decodeUnknownSync(CompactionSummaryArtifact)(payload.summary);
      summaries.set(summary.summaryId, summary);
    }
  }
  return summaries;
};

/**
 * Build an in-memory store with one `Ref.modify` append critical section.
 *
 * The fake models the semantic atomicity of the production adapter without
 * exposing SQL, so runtime tests exercise the same store contract.
 */
const makeInMemoryStore = (
  sessionId: SessionId,
  data: Ref.Ref<InMemoryStoreData>,
  seed: ReadonlyArray<CommittedDurableEvent>,
  extractors: ReadonlyArray<EDAEventKeyExtractor> = [],
): EDASessionStoreShape => {
  type Index = Map<string, CommittedDurableEvent[]>;
  const byType: Index = new Map();
  const byKey: Index = new Map();
  const indexEntries = (entries: ReadonlyArray<CommittedDurableEvent>) => {
    // Extractors may throw. Publish index changes only after the entire batch validates.
    const mutations: Array<readonly [Index, string, CommittedDurableEvent]> = [];
    const creations = new Map<string, unknown>();
    for (const entry of entries) {
      const event = durableEventEnvelope(entry.event);
      mutations.push([byType, JSON.stringify([event.namespace, event.type]), entry]);
      const keys = frameworkEventKeys(
        event.namespace,
        event.type,
        event.payload,
        (id) =>
          creations.get(id) ??
          byKey.get(JSON.stringify([toolCreationFamily, id]))?.at(-1)?.event.payload,
      );
      const appKeys = validateAppEventKeys(
        extractors.flatMap((extract) => extract({ position: entry.position, event })),
      );
      for (const { family, entityKey } of [...keys, ...appKeys]) {
        if (family === toolCreationFamily) creations.set(entityKey, event.payload);
        mutations.push([byKey, JSON.stringify([family, entityKey]), entry]);
      }
    }
    for (const [index, key, entry] of mutations) {
      const bucket = index.get(key);
      if (bucket === undefined) index.set(key, [entry]);
      else if (bucket.at(-1) !== entry) bucket.push(entry);
    }
  };
  indexEntries(seed);
  const query = (
    index: Index,
    key: readonly [string, string],
    input: EDACommittedEventQueryOptions,
  ) =>
    Effect.sync(() => {
      const bucket = index.get(JSON.stringify(key)) ?? [];
      const rows: CommittedDurableEvent[] = [];
      const desc = input.order === "desc";
      const limit = queryLimit(input.limit) ?? Infinity;
      for (
        let i = desc ? bucket.length - 1 : 0;
        i >= 0 && i < bucket.length && rows.length < limit;
        i += desc ? -1 : 1
      ) {
        const entry = bucket[i];
        if (entry === undefined) break;
        if (
          entry.position.seq > (input.afterSeq ?? 0) &&
          entry.position.seq <= (input.throughSeq ?? Infinity)
        )
          rows.push(entry);
      }
      return rows;
    });
  const queryEventsByKey = (input: QueryEventsByKeyInput) =>
    query(byKey, [input.family, input.entityKey], input);
  const ensureSession = (event: DurableEventEnvelope): Effect.Effect<void, EDASessionStoreError> =>
    Effect.gen(function* () {
      if (event.sessionId === sessionId) {
        return;
      }
      return yield* new EDASessionStoreError({
        message: `EDASessionStore.InMemory is scoped to session ${sessionId}; received ${event.sessionId}`,
      });
    });

  const append = (batch: DurableAppendBatch) =>
    Effect.gen(function* () {
      for (const entry of batch.entries) {
        yield* ensureSession(entry.event);
      }

      return yield* Ref.modify(data, (current) => {
        const nextEntries: Array<CommittedDurableEvent> = [...current.committed];
        const nextSummaries = new Map(current.summaries);
        const committedEvents: Array<CommittedDurableEvent> = [];
        const appended: Array<CommittedDurableEvent> = [];

        for (const entry of batch.entries) {
          const { event } = entry;
          const { dedupeKey, namespace, type } = event;
          const existing =
            nextEntries.find((entry) => entry.event.eventId === event.eventId) ??
            (dedupeKey === undefined
              ? undefined
              : nextEntries.find((entry) =>
                  dedupeTripleMatches(entry, { namespace, type, dedupeKey }),
                ));
          if (existing !== undefined) {
            committedEvents.push(existing);
            continue;
          }

          const committed: CommittedDurableEvent = {
            position: durablePosition(SequenceNumber.make(nextEntries.length + 1)),
            event: decodeDurableEventSync(DurableEventEnvelope.make(event)),
          };
          nextEntries.push(committed);
          committedEvents.push(committed);
          appended.push(committed);

          if (committed.event.type === summaryCreatedEventType) {
            const payload = committed.event.payload;
            if (payload.summary === undefined) {
              throw new Error("SummaryCreated requires summary payload");
            }
            const summary = Schema.decodeUnknownSync(CompactionSummaryArtifact)(payload.summary);
            if (payload.summaryId !== undefined && summary.summaryId !== payload.summaryId) {
              throw new Error("SummaryCreated summaryId does not match summary payload");
            }
            nextSummaries.set(summary.summaryId, summary);
          }

          if (committed.event.type === contextRebasedEventType) {
            const payload = committed.event.payload;
            if (payload.summaryId === undefined || !nextSummaries.has(payload.summaryId)) {
              throw new Error(
                `ContextRebased references unknown summaryId ${String(payload.summaryId)}`,
              );
            }
          }
        }

        const transcript =
          appended.length === 0
            ? current.transcript
            : maintainTranscripts(current.transcript, appended);
        indexEntries(appended);
        return [
          committedEvents,
          {
            committed: nextEntries,
            summaries: nextSummaries,
            reducerCheckpoints: current.reducerCheckpoints,
            // Projection staging commits with the events; a projection failure freezes only
            // the failed version and never fails the append.
            transcript,
            lastLeaseRequestId: current.lastLeaseRequestId,
          },
        ];
      });
    });

  return {
    allocateLeaseRequestId: (minNext) =>
      Ref.modify(data, (current) => {
        const next = Math.max(current.lastLeaseRequestId + 1, Math.max(1, Math.floor(minNext)));
        return [next, { ...current, lastLeaseRequestId: next }];
      }),
    append: (batch) =>
      append(batch).pipe(
        Effect.catchDefect((cause) =>
          Effect.fail(
            new EDASessionStoreError({ message: `Appending in-memory batch: ${String(cause)}` }),
          ),
        ),
      ),
    queryEventsByType: (input) => query(byType, [input.namespace, input.type], input),
    queryEventsByKey,
    loadCommandRecord: (id) =>
      queryEventsByKey({ family: "command", entityKey: id }).pipe(
        Effect.map((entries) => commandRecordFromEvents(id, entries)),
      ),
    eventsAfter: (afterSeq) =>
      Stream.fromIterableEffect(
        Ref.get(data).pipe(
          Effect.map(({ committed }) => committed.filter((entry) => entry.position.seq > afterSeq)),
        ),
      ),
    loadCommittedEventsBySeq: (seqs) =>
      Ref.get(data).pipe(
        Effect.map(({ committed }) => {
          const requested = new Set(seqs.map((seq) => Number(seq)));
          return committed.filter((entry) => requested.has(Number(entry.position.seq)));
        }),
      ),
    findCommandAdmission: (input) =>
      Ref.get(data).pipe(
        Effect.map(({ committed }) =>
          committed.find((entry) => commandAdmissionMatches(entry, input)),
        ),
      ),
    findEventByDedupeKey: (input) =>
      Ref.get(data).pipe(
        Effect.map(({ committed }) => committed.find((entry) => dedupeTripleMatches(entry, input))),
      ),
    loadSummaryArtifact: (summaryId) =>
      Ref.get(data).pipe(Effect.map(({ summaries }) => summaries.get(summaryId))),
    loadReducerCheckpoint: (name) =>
      Ref.get(data).pipe(Effect.map(({ reducerCheckpoints }) => reducerCheckpoints.get(name))),
    saveReducerCheckpoint: (checkpoint) =>
      Ref.update(data, (current) => ({
        ...current,
        reducerCheckpoints: new Map(current.reducerCheckpoints).set(checkpoint.name, checkpoint),
      })),
    saveReducerCheckpoints: (checkpoints) =>
      Ref.update(data, (current) => {
        const reducerCheckpoints = new Map(current.reducerCheckpoints);
        for (const checkpoint of checkpoints) {
          reducerCheckpoints.set(checkpoint.name, checkpoint);
        }
        return { ...current, reducerCheckpoints };
      }),
  };
};

/** Transcript reads over the in-memory store's active version, at one `Ref` snapshot. */
const makeInMemoryTranscriptStore = (
  data: Ref.Ref<InMemoryStoreData>,
): EDATranscriptStoreShape => ({
  readTranscriptWindow: (selector, limits) =>
    Effect.gen(function* () {
      const { transcript } = yield* Ref.get(data);
      const source = inMemoryTranscriptWindowSource(transcript);
      if (source === undefined) {
        return inactiveTranscriptWindow(
          transcript.incarnation,
          transcript.config.current.version,
          transcript.versions.find((version) => version.meta.role === "building")?.meta,
        );
      }
      const window = readTranscriptWindowFrom(source, selector, limits);
      return Result.isSuccess(window) ? window.success : yield* window.failure;
    }),
  readTranscriptMeta: Ref.get(data).pipe(
    Effect.map(({ transcript }) => transcript.versions.map((version) => version.meta)),
  ),
});

/** Compare the stored envelope, so a foreign event matches by its own namespace and type. */
const dedupeTripleMatches = (
  entry: CommittedDurableEvent,
  input: FindEventByDedupeKeyInput,
): boolean => {
  const envelope = durableEventEnvelope(entry.event);
  return (
    envelope.dedupeKey === input.dedupeKey &&
    envelope.namespace === input.namespace &&
    envelope.type === input.type
  );
};

const commandAdmissionMatches = (
  entry: CommittedDurableEvent,
  input: FindCommandAdmissionInput,
): boolean => {
  if (entry.event.type !== commandAdmittedEventType) {
    return false;
  }
  const admitted = entry.event.payload.command;
  if (admitted === undefined) {
    return false;
  }
  if (input.idempotencyKey !== undefined && admitted.idempotencyKey === input.idempotencyKey) {
    return true;
  }
  return input.commandId !== undefined && admitted.commandId === input.commandId;
};

/** App schemas are registered once; known namespaces fail at the store boundary when malformed. */
export type EDAAppEvents = Schema.Codec<DurableEventEnvelope, unknown, never, never>;

/** Attach the app decoder to every event-returning store operation without changing storage bytes. */
export const registerAppEvents = (
  store: EDASessionStoreShape,
  schema: EDAAppEvents,
): EDASessionStoreShape => {
  const namespaces = new Set(eventSchemaNamespaces(schema.ast));
  const decode = decodeRetainingExcess(schema);
  const envelopeKey = (event: DurableEventEnvelope): string =>
    JSON.stringify(Schema.encodeSync(DurableEventEnvelope)(event));
  const decodeEntry = (
    entry: CommittedDurableEvent,
    prepared?: ReadonlyMap<string, DurableEventEnvelope>,
  ): CommittedDurableEvent => {
    if (entry.event.namespace !== "__foreign" || !namespaces.has(entry.event.envelope.namespace))
      return entry;
    return {
      ...entry,
      event: {
        ...entry.event,
        decoded: prepared?.get(envelopeKey(entry.event.envelope)) ?? decode(entry.event.envelope),
      },
    };
  };
  const decodeEntryEffect = (entry: CommittedDurableEvent) =>
    Effect.try({
      try: () => decodeEntry(entry),
      catch: (cause) =>
        new EDASessionStoreError({
          message: `Registered app event decode failed: ${String(cause)}`,
        }),
    });
  const decodeEntries = (entries: ReadonlyArray<CommittedDurableEvent>) =>
    Effect.forEach(entries, decodeEntryEffect);
  return {
    ...store,
    queryEventsByType: (input) =>
      store.queryEventsByType(input).pipe(Effect.flatMap(decodeEntries)),
    queryEventsByKey: (input) => store.queryEventsByKey(input).pipe(Effect.flatMap(decodeEntries)),
    append: (batch, checkpoint) =>
      Effect.gen(function* () {
        // Idempotent append can return different retained bytes for the same event id.
        // Reuse a prepared decode only when the complete persisted envelope matches.
        const prepared = yield* Effect.try({
          try: () => {
            const decoded = new Map<string, DurableEventEnvelope>();
            for (const { event } of batch.entries) {
              if (!namespaces.has(event.namespace)) continue;
              const key = envelopeKey(event);
              if (!decoded.has(key)) {
                decoded.set(key, decode(event));
              }
            }
            return decoded;
          },
          catch: (cause) =>
            new EDASessionStoreError({
              message: `Registered app event decode failed: ${String(cause)}`,
            }),
        });
        const committed = yield* store.append(batch, checkpoint);
        return yield* Effect.forEach(committed, (entry) =>
          Effect.try({
            try: () => decodeEntry(entry, prepared),
            catch: (cause) =>
              new EDASessionStoreError({
                message: `Registered app event decode failed: ${String(cause)}`,
              }),
          }),
        );
      }),
    eventsAfter: (seq) => store.eventsAfter(seq).pipe(Stream.mapEffect(decodeEntryEffect)),
    loadCommittedEventsBySeq: (seqs) =>
      store.loadCommittedEventsBySeq(seqs).pipe(Effect.flatMap(decodeEntries)),
    findCommandAdmission: (input) =>
      store
        .findCommandAdmission(input)
        .pipe(
          Effect.flatMap((entry) =>
            entry === undefined ? Effect.succeed(undefined) : decodeEntryEffect(entry),
          ),
        ),
    findEventByDedupeKey: (input) =>
      store
        .findEventByDedupeKey(input)
        .pipe(
          Effect.flatMap((entry) =>
            entry === undefined ? Effect.succeed(undefined) : decodeEntryEffect(entry),
          ),
        ),
  };
};

const selectedEnvelope = (entry: CommittedDurableEvent) =>
  entry.event.namespace === "__foreign"
    ? (entry.event.decoded ?? entry.event.envelope)
    : entry.event;

/** Narrow an already decoded fact from one schema, without decoding its payload again. */
export const selectCommittedEvent = <E extends DurableEventEnvelope>(
  schema: Schema.Codec<E, unknown, never, never>,
  entry: CommittedDurableEvent,
): CommittedDurableEvent<E> | undefined => {
  const event = selectedEnvelope(entry);
  return Schema.is(schema)(event) ? { position: entry.position, event } : undefined;
};

/** Typed journal read available to tools and application services without private SQL access. */
export const queryCommittedEvents = <E extends DurableEventEnvelope>(
  store: EDASessionStoreShape,
  schema: Schema.Codec<E, unknown, never, never>,
  options: EDACommittedEventQueryOptions = {},
): Effect.Effect<ReadonlyArray<CommittedDurableEvent<E>>, EDASessionStoreError> => {
  const isMatch = Schema.is(schema);
  const select = (entry: CommittedDurableEvent): CommittedDurableEvent<E> | undefined => {
    const event = selectedEnvelope(entry);
    return isMatch(event) ? { position: entry.position, event } : undefined;
  };
  const ast = schema.ast;
  const literal = (name: string) => {
    if (ast._tag !== "Objects") return undefined;
    const field = ast.propertySignatures.find((p) => p.name === name)?.type;
    return field?._tag === "Literal" && typeof field.literal === "string"
      ? field.literal
      : undefined;
  };
  const namespace = literal("namespace");
  const type = literal("type");
  const limit = queryLimit(options.limit);
  if (limit === 0) return Effect.succeed([]);
  if (namespace !== undefined && type !== undefined) {
    return Effect.gen(function* () {
      const matches: CommittedDurableEvent<E>[] = [];
      let cursor = options;
      while (true) {
        const remaining = limit === undefined ? undefined : limit - matches.length;
        const page = yield* store.queryEventsByType({
          ...cursor,
          namespace,
          type,
          ...(remaining === undefined ? {} : { limit: remaining }),
        });
        for (const entry of page) {
          const hit = select(entry);
          if (hit !== undefined) matches.push(hit);
        }
        const last = page.at(-1);
        if (
          last === undefined ||
          remaining === undefined ||
          matches.length === limit ||
          page.length < remaining
        )
          return matches;
        cursor =
          options.order === "desc"
            ? { ...options, throughSeq: SequenceNumber.make(last.position.seq - 1) }
            : { ...options, afterSeq: last.position.seq };
      }
    });
  }
  const stream = store.eventsAfter(options.afterSeq ?? SequenceNumber.make(0)).pipe(
    Stream.takeWhile((entry) => entry.position.seq <= (options.throughSeq ?? Infinity)),
    Stream.map(select),
    Stream.filter((entry): entry is CommittedDurableEvent<E> => entry !== undefined),
  );
  return options.order === "desc"
    ? (limit === undefined ? stream : stream.pipe(Stream.takeRight(limit))).pipe(
        Stream.runCollect,
        Effect.map((rows) => Array.from(rows).reverse()),
      )
    : stream.pipe(Stream.take(limit ?? Number.MAX_SAFE_INTEGER), Stream.runCollect);
};
