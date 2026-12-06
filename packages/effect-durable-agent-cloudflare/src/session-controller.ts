import * as Effect from "effect/Effect";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import type * as Tracer from "effect/Tracer";

import {
  EDADeciderError,
  encodeDeciderJson,
  makeEDADeciderRegistry,
  type EDADecider,
} from "effect-durable-agent/services/decider";

import type { EDALeaseGrantInput, EDALeaseGrantResult } from "effect-durable-agent";
import type {
  CommittedCommandTerminalEvent,
  EDARuntimeShape,
} from "effect-durable-agent/services/runtime";
import type { EDASessionSnapshot } from "effect-durable-agent/services/session-query";
import type { CommittedDurableEvent } from "effect-durable-agent/services/session-store";
import type { EDASubmittable } from "effect-durable-agent/services/session-state";
import { compactSpanAttributes, toEdaExternalSpan } from "effect-durable-agent/services/tracing";
import type { EDACommand, GrantRunCommand } from "effect-durable-agent/types/commands";
import type { RunGrantResult, RunRequestOutcome } from "effect-durable-agent/domain/run-scheduling";
import {
  CommandId,
  SequenceNumber,
  SessionId,
  type RunRequestId,
} from "effect-durable-agent/types/core";
import {
  makeRootEDATraceMetadata,
  type EDATraceMetadata,
} from "effect-durable-agent/types/tracing";
import { migrateAndCheckpointDurableObject } from "./migrate-and-checkpoint";
import { EDASessionRuntime, type EDASessionRuntimeOptions } from "./runtime/session-runtime";
import type { EDASessionDurableObjectStorage } from "./runtime/runtime-layer";
import { EDAWebSocketConnectionManager } from "./websocket/connection-manager";
import type { EDAWebSocketServerFrameEncoder } from "effect-durable-agent/websocket";
import type { EDAWebSocketProjection } from "./websocket/projection";
import type { EDATranscriptSocketOptions } from "./websocket/transcript-sockets";

/** Composition options for the session use cases and Cloudflare adapters. */
export interface EDASessionControllerOptions<ProjectionState extends object = never> extends Omit<
  EDASessionRuntimeOptions,
  "sessionEventObserverLayer"
> {
  readonly getWebSockets?: () => ReadonlyArray<WebSocket>;
  readonly webSocketProjection?: EDAWebSocketProjection<ProjectionState>;
  readonly webSocketProtocol?: EDAWebSocketServerFrameEncoder;
  /**
   * Serves transcript-window sockets (`?stream=transcript`) from this transcript store. Without
   * it, only raw event sockets are accepted.
   */
  readonly transcriptSockets?: EDATranscriptSocketOptions;
}

export interface EDASessionSubmitInput {
  readonly command: EDACommand;
  readonly sessionId: SessionId;
  readonly trace?: EDATraceMetadata;
}

export interface EDASessionSubmitBatchInput {
  readonly items: ReadonlyArray<EDASubmittable>;
  readonly sessionId: SessionId;
  readonly trace?: EDATraceMetadata;
}

export interface EDASessionDecideInput {
  /** A registered decider's name. */
  readonly decider: string;
  /** The decider's input, encoded with its `input` schema. */
  readonly input: unknown;
  readonly sessionId: SessionId;
  readonly trace?: EDATraceMetadata;
}

/** A decider outcome with its result or rejection encoded by the decider's schemas. */
export type EDASessionDecideResult =
  | {
      readonly _tag: "Accepted";
      readonly result: Schema.Json;
      readonly acceptedSeq: SequenceNumber;
      readonly replayed: boolean;
    }
  | { readonly _tag: "Rejected"; readonly rejection: Schema.Json };

export interface EDASessionBlockOnCommandInput {
  readonly afterSeq?: SequenceNumber;
  readonly commandId: CommandId;
  readonly sessionId: SessionId;
  readonly trace?: EDATraceMetadata;
}

export interface EDASessionScopedInput {
  readonly sessionId: SessionId;
  readonly trace?: EDATraceMetadata;
}

export interface EDASessionEventsInput {
  readonly afterSeq?: SequenceNumber;
  readonly sessionId: SessionId;
  readonly trace?: EDATraceMetadata;
}

/** Prepared acceptance state created before a Cloudflare socket is registered. */
export interface EDAPreparedEventWebSocket<ProjectionState extends object = never> {
  readonly afterSeq: SequenceNumber;
  readonly sessionId: SessionId;
  readonly trace: EDATraceMetadata;
  readonly projectionState?: ProjectionState;
}

/**
 * Public application-facing use cases for one EDA session.
 *
 * Runtime lifecycle belongs to EDASessionRuntime; WebSocket transport belongs
 * to EDAWebSocketConnectionManager. This class only coordinates them.
 */
export class EDASessionController<ProjectionState extends object = never> {
  private readonly runtime: EDASessionRuntime;
  private readonly webSockets: EDAWebSocketConnectionManager<ProjectionState>;
  private readonly deciders: ReadonlyMap<string, EDADecider>;

  constructor(private readonly options: EDASessionControllerOptions<ProjectionState>) {
    // The runtime builds the same registry; building it here fails the host at construction.
    this.deciders = makeEDADeciderRegistry(options.deciders ?? [], options.appEvents);
    this.webSockets = new EDAWebSocketConnectionManager({
      getWebSockets: options.getWebSockets,
      isSessionReady: (sessionId) => this.runtime.isReady(sessionId),
      prepareSession: (sessionId) => this.prepareSession(sessionId),
      readEventPage: async ({ afterSeq, limit, sessionId, subscriberId, trace }) =>
        await this.runtime.run(sessionId, (eda) =>
          Effect.gen(function* () {
            const page = yield* eda.readEventPage(afterSeq, limit);
            const snapshot = yield* eda.snapshot();
            return { ...page, reduced: snapshot.state };
          }).pipe(
            Effect.withSpan(
              "agent.events.page",
              hostSpanOptions(trace, {
                "eda.session.id": sessionId,
                "eda.subscriber.id": subscriberId,
                "eda.seq.after": afterSeq,
              }),
            ),
          ),
        ),
      webSocketProjection: options.webSocketProjection,
      webSocketProtocol: options.webSocketProtocol,
      ...(options.transcriptSockets === undefined ? {} : { transcript: options.transcriptSockets }),
    });
    this.runtime = new EDASessionRuntime({
      ...options,
      sessionEventObserverLayer: this.webSockets.observerLayer,
    });
  }

  migrateAndCheckpoint(input: EDASessionScopedInput) {
    return Effect.runPromise(
      migrateAndCheckpointDurableObject({
        ...input,
        storage: this.options.storage,
        reducers: this.options.reducers,
        appEvents: this.options.appEvents,
      }),
    );
  }

  static readonly migrate = EDASessionRuntime.migrate;

  /** Trusted reconciliation read; never submits or grants replacement work. */
  runRequestOutcome(
    input: EDASessionScopedInput & { readonly requestId: RunRequestId },
  ): Promise<RunRequestOutcome> {
    return this.run(input.sessionId, (eda) => eda.runRequestOutcome(input.requestId));
  }

  /** Trusted scheduler ingress. Hosts must authorize callers before invoking this method. */
  grantRun(
    input: EDASessionScopedInput & { readonly command: GrantRunCommand },
  ): Promise<RunGrantResult> {
    const parent = input.trace?.parent;
    return this.run(input.sessionId, (eda) => {
      const operation = eda.grantRun(input.command);
      return parent === undefined || parent === null
        ? operation
        : operation.pipe(Effect.withParentSpan(toEdaExternalSpan(parent)));
    });
  }

  /** Trusted coordinator lease-grant (`unblock`) ingress. */
  async grantLease(
    grant: EDALeaseGrantInput & { readonly trace?: EDATraceMetadata },
  ): Promise<EDALeaseGrantResult> {
    const parent = grant.trace?.parent;
    const result = await this.runtime.runGrantLease(grant.sessionId, (eda) => {
      const operation = eda.grantLease(grant);
      return parent === undefined || parent === null
        ? operation
        : operation.pipe(Effect.withParentSpan(toEdaExternalSpan(parent)));
    });
    await this.webSockets.flushDeferredCatchUp(grant.sessionId);
    return result;
  }

  submit(input: EDASessionSubmitInput): Promise<CommittedDurableEvent> {
    const trace = input.trace ?? makeRootEDATraceMetadata();
    return this.run(input.sessionId, (eda) =>
      eda.submit(input.command).pipe(
        Effect.withSpan(
          "agent.command.submit",
          hostSpanOptions(trace, {
            "eda.session.id": input.sessionId,
            "eda.command.kind": input.command._tag,
            "eda.command.id": input.command.commandId,
          }),
        ),
      ),
    );
  }

  submitBatch(input: EDASessionSubmitBatchInput): Promise<ReadonlyArray<CommittedDurableEvent>> {
    const trace = input.trace ?? makeRootEDATraceMetadata();
    return this.run(input.sessionId, (eda) =>
      eda.submit(input.items).pipe(
        Effect.withSpan(
          "agent.command.submit",
          hostSpanOptions(trace, {
            "eda.session.id": input.sessionId,
            "eda.command.submittable_count": input.items.length,
          }),
        ),
      ),
    );
  }

  /**
   * Trusted ingress, like `submitBatch`: run a registered decider by name. Decodes `input` with
   * the decider's `input` schema and encodes the outcome with its `result` or `rejection` schema.
   */
  decide(input: EDASessionDecideInput): Promise<EDASessionDecideResult> {
    const trace = input.trace ?? makeRootEDATraceMetadata();
    const decider = this.deciders.get(input.decider);
    return this.run(input.sessionId, (eda) =>
      Effect.gen(function* () {
        if (decider === undefined) {
          return yield* new EDADeciderError({
            decider: input.decider,
            reason: "unknown_decider",
            message: `EDA decider ${input.decider} is not registered`,
          });
        }
        const decoded = yield* Schema.decodeUnknownEffect(decider.input)(input.input).pipe(
          Effect.mapError(
            (cause) =>
              new EDADeciderError({
                decider: decider.name,
                reason: "invalid_input",
                message: `input does not decode: ${cause.message}`,
              }),
          ),
        );
        const outcome = yield* eda.decide(decider, decoded);
        return outcome._tag === "Accepted"
          ? {
              _tag: "Accepted" as const,
              result: yield* encodeJson(decider, decider.result, outcome.result),
              acceptedSeq: outcome.acceptedSeq,
              replayed: outcome.replayed,
            }
          : {
              _tag: "Rejected" as const,
              rejection: yield* encodeJson(decider, decider.rejection, outcome.rejection),
            };
      }).pipe(
        Effect.withSpan(
          "agent.decide",
          hostSpanOptions(trace, {
            "eda.session.id": input.sessionId,
            "eda.decider.name": input.decider,
          }),
        ),
      ),
    );
  }

  submitAndBlock(input: EDASessionSubmitInput): Promise<CommittedCommandTerminalEvent> {
    const trace = input.trace ?? makeRootEDATraceMetadata();
    return this.run(input.sessionId, (eda) =>
      eda.submitAndBlock(input.command).pipe(
        Effect.withSpan(
          "agent.command.submit.wait",
          hostSpanOptions(trace, {
            "eda.session.id": input.sessionId,
            "eda.command.kind": input.command._tag,
            "eda.command.id": input.command.commandId,
          }),
        ),
      ),
    );
  }

  blockOnCommand(input: EDASessionBlockOnCommandInput): Promise<CommittedCommandTerminalEvent> {
    const trace = input.trace ?? makeRootEDATraceMetadata();
    return this.run(input.sessionId, (eda) =>
      eda.blockOnCommand(input.commandId, input.afterSeq ?? SequenceNumber.make(0)).pipe(
        Effect.withSpan(
          "agent.command.wait",
          hostSpanOptions(trace, {
            "eda.session.id": input.sessionId,
            "eda.command.id": input.commandId,
            "eda.seq.after": input.afterSeq,
          }),
        ),
      ),
    );
  }

  snapshot(input: EDASessionScopedInput): Promise<EDASessionSnapshot> {
    return this.query(input, (eda) => eda.snapshot(), "agent.session.snapshot");
  }

  acceptEventWebSocket(
    input: EDASessionEventsInput & {
      readonly projectionId?: string;
      readonly webSocket: WebSocket;
    },
  ): Promise<void> {
    return this.acceptEventWebSocketUnhosted(input);
  }

  private async acceptEventWebSocketUnhosted(
    input: EDASessionEventsInput & {
      readonly projectionId?: string;
      readonly webSocket: WebSocket;
    },
  ): Promise<void> {
    const prepared = await this.prepareEventWebSocket(input);
    await this.acceptPreparedEventWebSocket({ ...prepared, webSocket: input.webSocket });
  }

  async prepareEventWebSocket(
    input: EDASessionEventsInput & { readonly projectionId?: string },
  ): Promise<EDAPreparedEventWebSocket<ProjectionState>> {
    const projection = this.webSockets.resolveProjection(input.projectionId);
    if (input.projectionId !== undefined && projection === undefined) {
      throw new Error(`Unsupported EDA WebSocket projection: ${input.projectionId}`);
    }
    const initialized =
      projection === undefined
        ? undefined
        : projection.initialize({
            ...(input.afterSeq === undefined ? {} : { requestedAfterSeq: input.afterSeq }),
            snapshot: await this.snapshot({ sessionId: input.sessionId, trace: input.trace }),
          });
    return {
      afterSeq: initialized?.afterSeq ?? input.afterSeq ?? SequenceNumber.make(0),
      sessionId: input.sessionId,
      trace: input.trace ?? makeRootEDATraceMetadata(),
      ...(initialized === undefined ? {} : { projectionState: initialized.state }),
    };
  }

  acceptPreparedEventWebSocket(
    input: EDAPreparedEventWebSocket<ProjectionState> & { readonly webSocket: WebSocket },
  ): Promise<void> {
    return this.webSockets.accept(input);
  }

  /** The served transcript version changed: give every transcript socket a replacement. */
  refreshTranscriptWebSockets(): Promise<void> {
    return this.webSockets.refreshTranscript();
  }

  /** Whether transcript-window sockets are served. */
  get supportsTranscriptWebSocket(): boolean {
    return this.webSockets.supportsTranscript;
  }

  /**
   * Register a transcript-window socket right after the host accepted it. Never prepares the
   * model runtime: windows are storage-level reads.
   */
  acceptTranscriptWebSocket(input: {
    readonly sessionId: SessionId;
    readonly trace?: EDATraceMetadata;
    readonly webSocket: WebSocket;
  }): void {
    this.webSockets.acceptTranscript({
      sessionId: input.sessionId,
      trace: input.trace ?? makeRootEDATraceMetadata(),
      webSocket: input.webSocket,
    });
  }

  webSocketMessage(webSocket: WebSocket, message: string | ArrayBuffer): Promise<void> {
    return this.webSockets.message(webSocket, message);
  }

  webSocketClose(webSocket: WebSocket): void {
    this.webSockets.closed(webSocket);
  }

  webSocketError(webSocket: WebSocket): void {
    this.webSockets.closed(webSocket);
  }

  async destroy(_input: EDASessionScopedInput): Promise<void> {
    await this.runtime.destroy();
    await this.webSockets.sessionDestroyed();
  }

  async alarm(input?: EDASessionScopedInput): Promise<void> {
    if (input !== undefined) await this.prepareSession(input.sessionId);
    await this.runtime.alarm(input?.sessionId);
  }

  dispose(): Promise<void> {
    return this.runtime.dispose();
  }

  private query<A>(
    input: EDASessionScopedInput,
    operation: (runtime: EDARuntimeShape) => Effect.Effect<A, unknown>,
    spanName: string,
  ): Promise<A> {
    const trace = input.trace ?? makeRootEDATraceMetadata();
    return this.run(input.sessionId, (eda) =>
      operation(eda).pipe(
        Effect.withSpan(spanName, hostSpanOptions(trace, { "eda.session.id": input.sessionId })),
      ),
    );
  }

  private async prepareSession(sessionId: SessionId): Promise<void> {
    await this.runtime.prepare(sessionId);
    await this.webSockets.flushDeferredCatchUp(sessionId);
  }

  private async run<A>(
    sessionId: SessionId,
    operation: (runtime: EDARuntimeShape) => Effect.Effect<A, unknown>,
  ): Promise<A> {
    await this.prepareSession(sessionId);
    return await this.runtime.run(sessionId, operation);
  }
}

/**
 * Encode a decider value for the wire with the policy the marker's stored result uses, so a
 * committed result always encodes; a rejection its own schema cannot encode is `invalid_output`.
 */
const encodeJson = <A>(
  decider: EDADecider,
  schema: Schema.Codec<A, unknown, never, never>,
  value: A,
): Effect.Effect<Schema.Json, EDADeciderError> => {
  const encoded = encodeDeciderJson(schema, value);
  return Result.isSuccess(encoded)
    ? Effect.succeed(encoded.success)
    : Effect.fail(
        new EDADeciderError({
          decider: decider.name,
          reason: "invalid_output",
          message: `outcome ${encoded.failure}`,
        }),
      );
};

const hostSpanOptions = (
  trace: EDATraceMetadata,
  attributes: Record<string, string | number | boolean | undefined>,
): Tracer.SpanOptionsNoTrace => ({
  kind: "server",
  attributes: compactSpanAttributes({ ...trace.attributes, ...attributes }),
  links: trace.links.map((link) => ({
    span: toEdaExternalSpan(link.context),
    attributes: link.attributes,
  })),
  ...(trace.parent === null ? {} : { parent: toEdaExternalSpan(trace.parent) }),
});

export type { EDASessionDurableObjectStorage };
