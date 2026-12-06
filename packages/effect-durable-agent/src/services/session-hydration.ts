import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import { SequenceNumber } from "../types/core";
import {
  decodeReducedStateCheckpoint,
  encodeReducedStateCheckpoint,
  foldFrameworkBatch,
  frameworkReducedStateReducerName,
  frameworkReducedStateReducerSchemaVersion,
  initialReducedState,
  reducedStateCheckpointEventSeqs,
  type ReducedState,
} from "../domain/reduced-state";
import {
  decodeReducerState,
  encodeReducerState,
  reducerSchemaVersion,
  type EDAReducer,
  type EDAReducerStateSnapshot,
} from "./reducer-registry";
import {
  emptyRunBudgets,
  foldRunBudgets,
  oldestOpenRunReplayAfterSeq,
  type RunBudgets,
} from "./session-atoms";
import {
  EDASessionStoreError,
  type EDASessionStoreShape,
  type EDAReducerCheckpoint,
  type SaveReducerCheckpointInput,
} from "./session-store";

interface HydratedSessionState {
  readonly state: ReducedState;
  readonly budgets: RunBudgets;
  readonly frameworkCheckpointSeq: SequenceNumber;
  readonly reducerStates: EDAReducerStateSnapshot;
  readonly appCheckpointSeq?: SequenceNumber;
}

export const buildReducerCheckpointSnapshot = (
  reducers: ReadonlyArray<EDAReducer>,
  snapshot: {
    readonly reduced: ReducedState;
    readonly reducerStates: EDAReducerStateSnapshot;
    readonly updatedAtMs: number;
  },
): ReadonlyArray<SaveReducerCheckpointInput> => [
  {
    name: frameworkReducedStateReducerName,
    schemaVersion: frameworkReducedStateReducerSchemaVersion,
    throughSeq: snapshot.reduced.lastSeq,
    payload: encodeReducedStateCheckpoint(snapshot.reduced),
    updatedAtMs: snapshot.updatedAtMs,
  },
  ...reducers.map((reducer) => ({
    name: reducer.name,
    schemaVersion: reducerSchemaVersion(reducer),
    throughSeq: snapshot.reduced.lastSeq,
    payload: encodeReducerState(
      reducer,
      snapshot.reducerStates.get(reducer.name) ?? reducer.initial,
    ),
    updatedAtMs: snapshot.updatedAtMs,
  })),
];

const hydrateReducedStateCheckpoint = (
  store: EDASessionStoreShape,
  checkpoint: EDAReducerCheckpoint,
): Effect.Effect<ReducedState, EDASessionStoreError> =>
  Effect.gen(function* () {
    const referencedEvents = yield* store.loadCommittedEventsBySeq(
      reducedStateCheckpointEventSeqs(checkpoint.payload),
    );
    const state = yield* Effect.try({
      try: () => decodeReducedStateCheckpoint(checkpoint.payload, referencedEvents),
      catch: (error) =>
        new EDASessionStoreError({
          message: `hydrating framework reducer checkpoint: ${String(error)}`,
        }),
    });
    if (state.lastSeq !== checkpoint.throughSeq) {
      return yield* new EDASessionStoreError({
        message: `hydrating framework reducer checkpoint: payload lastSeq ${state.lastSeq} does not match row throughSeq ${checkpoint.throughSeq}`,
      });
    }
    return state;
  });

export const hydrateSessionState = (
  store: EDASessionStoreShape,
  reducers: ReadonlyArray<EDAReducer>,
  throughSeq?: SequenceNumber,
): Effect.Effect<HydratedSessionState, EDASessionStoreError> =>
  Effect.gen(function* () {
    const saved = yield* store.loadReducerCheckpoint(frameworkReducedStateReducerName);
    const frameworkCheckpoint =
      saved !== undefined && saved.throughSeq <= (throughSeq ?? Infinity) ? saved : undefined;
    let frameworkState =
      frameworkCheckpoint === undefined ||
      frameworkCheckpoint.schemaVersion !== frameworkReducedStateReducerSchemaVersion
        ? initialReducedState
        : yield* hydrateReducedStateCheckpoint(store, frameworkCheckpoint);
    const frameworkCheckpointSeq =
      frameworkCheckpoint === undefined ||
      frameworkCheckpoint.schemaVersion !== frameworkReducedStateReducerSchemaVersion
        ? SequenceNumber.make(0)
        : frameworkCheckpoint.throughSeq;

    const appEntries = yield* Effect.forEach(reducers, (reducer) =>
      Effect.gen(function* () {
        const checkpoint = yield* store.loadReducerCheckpoint(reducer.name);
        if (
          checkpoint?.schemaVersion === reducerSchemaVersion(reducer) &&
          checkpoint.throughSeq <= (throughSeq ?? Infinity)
        ) {
          return {
            reducer,
            state: decodeReducerState(reducer, checkpoint.payload),
            throughSeq: checkpoint.throughSeq,
          };
        }
        return { reducer, state: reducer.initial, throughSeq: SequenceNumber.make(0) };
      }),
    );
    const appCheckpointSeq =
      appEntries.length === 0
        ? undefined
        : appEntries.reduce(
            (min, entry) => (entry.throughSeq < min ? entry.throughSeq : min),
            appEntries[0]?.throughSeq ?? frameworkCheckpointSeq,
          );

    // Reconstruct budgets strictly for runs still open at the framework checkpoint over the
    // bounded range [oldestOpenRun.startedSeq, frameworkCheckpointSeq] (works whether rebased or not).
    let budgets = emptyRunBudgets;
    if (throughSeq === undefined && frameworkCheckpointSeq > 0) {
      const openRuns = oldestOpenRunReplayAfterSeq(frameworkState);
      if (openRuns !== undefined && openRuns.afterSeq < frameworkCheckpointSeq) {
        yield* store.eventsAfter(openRuns.afterSeq).pipe(
          Stream.takeWhile((entry) => entry.position.seq <= frameworkCheckpointSeq),
          Stream.runForEachArray((page) =>
            Effect.sync(() => {
              budgets = foldRunBudgets(budgets, page, openRuns.openRunIds);
            }),
          ),
        );
      }
    }

    // Single shared streaming pass for BOTH framework state + budgets AND all app reducers,
    // starting from the earliest uncheckpointed cursor so each SQLite page decodes at most once.
    const minReplayAfterSeq =
      appCheckpointSeq === undefined
        ? frameworkCheckpointSeq
        : SequenceNumber.make(Math.min(frameworkCheckpointSeq, appCheckpointSeq));
    const tail = store.eventsAfter(minReplayAfterSeq);
    yield* (
      throughSeq === undefined
        ? tail
        : tail.pipe(Stream.takeWhile((entry) => entry.position.seq <= throughSeq))
    ).pipe(
      Stream.chunks,
      Stream.runFold(
        () => undefined,
        (_, page) => {
          const firstSeq = page[0]?.position.seq;
          const lastSeq = page[page.length - 1]?.position.seq;
          if (firstSeq === undefined || lastSeq === undefined) return undefined;
          if (lastSeq > frameworkCheckpointSeq) {
            const fwPage =
              firstSeq > frameworkCheckpointSeq
                ? page
                : page.filter((entry) => entry.position.seq > frameworkCheckpointSeq);
            if (fwPage.length > 0) {
              frameworkState = foldFrameworkBatch(frameworkState, fwPage, {
                skipCommandQueues: true,
              }).state;
              if (throughSeq === undefined) budgets = foldRunBudgets(budgets, fwPage);
            }
          }
          for (const entry of appEntries) {
            if (lastSeq <= entry.throughSeq) continue;
            if (firstSeq > entry.throughSeq) {
              for (const event of page) {
                entry.state = entry.reducer.reduce(entry.state, event);
              }
            } else {
              for (const event of page) {
                if (event.position.seq > entry.throughSeq) {
                  entry.state = entry.reducer.reduce(entry.state, event);
                }
              }
            }
          }
          return undefined;
        },
      ),
    );

    return {
      state: frameworkState,
      budgets,
      frameworkCheckpointSeq,
      reducerStates: new Map(appEntries.map(({ reducer, state }) => [reducer.name, state])),
      ...(appCheckpointSeq === undefined ? {} : { appCheckpointSeq }),
    };
  });
