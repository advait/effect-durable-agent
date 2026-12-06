import * as Schema from "effect/Schema";
import * as Effect from "effect/Effect";

import type { ReducedState } from "effect-durable-agent/domain/reduced-state";
import { SessionEventObserver } from "effect-durable-agent/services/session-event-observer";
import type { EDASessionEventPage } from "effect-durable-agent/services/session-query";
import { SequenceNumber, type SessionId } from "effect-durable-agent/types/core";
import type { PositionedEvent } from "effect-durable-agent/types/events";
import type { EDATraceMetadata } from "effect-durable-agent/types/tracing";
import {
  EDA_WEB_SOCKET_PING_MESSAGE,
  EDA_WEB_SOCKET_PONG_MESSAGE,
  EDA_WS_CLOSE_PROTOCOL_ERROR,
  EDA_WS_CLOSE_SEND_FAILED,
  SubscriberId,
  checkpointWebSocketDeliveryState,
  decodeEDAWebSocketClientMessage,
  defaultEDAWebSocketFlowControl,
  deliveryHelloFrame,
  encodeEDAWebSocketServerFrame,
  makeWebSocketDeliveryState,
  onClientAck,
  onDurableEvents,
  onEphemeralEvent,
  onHostSuppressedFrame,
  restoreWebSocketDeliveryState,
  type EDAWebSocketDeliveryResult,
  type EDAWebSocketDeliveryAction,
  type EDAWebSocketDeliveryState,
  type EDAWebSocketClientFrame,
  type EDAWebSocketServerFrame,
  type EDAWebSocketServerFrameEncoder,
} from "effect-durable-agent/websocket";
import {
  EDAWebSocketAttachment,
  decodeWebSocketAttachment,
  encodeWebSocketAttachment,
} from "./attachment";
import type { EDAWebSocketProjection } from "./projection";
import { EDATranscriptSockets, type EDATranscriptSocketOptions } from "./transcript-sockets";

export interface EDAWebSocketConnectionManagerOptions<ProjectionState extends object = never> {
  readonly getWebSockets?: () => ReadonlyArray<WebSocket>;
  readonly isSessionReady: (sessionId: SessionId) => boolean;
  readonly prepareSession: (sessionId: SessionId) => Promise<void>;
  /** Read one page, then the reduced state, so `reduced.lastSeq` is at or after the page head. */
  readonly readEventPage: (input: {
    readonly afterSeq: SequenceNumber;
    readonly limit: number;
    readonly sessionId: SessionId;
    readonly subscriberId: SubscriberId;
    readonly trace: EDATraceMetadata;
  }) => Promise<EDASessionEventPage & { readonly reduced: ReducedState }>;
  readonly webSocketProjection?: EDAWebSocketProjection<ProjectionState>;
  readonly webSocketProtocol?: EDAWebSocketServerFrameEncoder;
  /** Enables transcript-window sockets beside raw event sockets. */
  readonly transcript?: EDATranscriptSocketOptions;
}

interface EventWebSocketState<ProjectionState extends object> {
  readonly sessionId: SessionId;
  readonly subscriberId: SubscriberId;
  readonly trace: EDATraceMetadata;
  delivery: EDAWebSocketDeliveryState;
  catchUpDeferred: boolean;
  head: SequenceNumber;
  queue: Promise<void>;
  projectionState?: ProjectionState;
}

/**
 * Owns Cloudflare WebSockets, hibernation attachments, and interpretation of
 * the platform-neutral delivery state machine.
 */
export class EDAWebSocketConnectionManager<ProjectionState extends object = never> {
  readonly observerLayer = SessionEventObserver.FromHandler((event, state) =>
    Effect.tryPromise(() => this.fanoutPublishedEvent(event, state)).pipe(
      Effect.catchCause((cause) =>
        Effect.logError("EDA WebSocket event observer recovered from a host failure", { cause }),
      ),
    ),
  );

  private readonly sockets = new Map<WebSocket, EventWebSocketState<ProjectionState>>();
  /**
   * The newest reduced state seen from a publication or a page read. One object serves one
   * session, and every events frame starts from one of those two, so it is set before any
   * events frame is encoded.
   */
  private reduced: ReducedState | undefined;
  private readonly transcript: EDATranscriptSockets | undefined;

  constructor(private readonly options: EDAWebSocketConnectionManagerOptions<ProjectionState>) {
    this.transcript =
      options.transcript === undefined ? undefined : new EDATranscriptSockets(options.transcript);
  }

  /** Whether this host serves transcript-window sockets. */
  get supportsTranscript(): boolean {
    return this.transcript !== undefined;
  }

  /**
   * Accept a transcript-window socket. Reads are storage-level, so this never prepares the
   * session runtime. Call immediately after `ctx.acceptWebSocket()`.
   */
  acceptTranscript(input: {
    readonly sessionId: SessionId;
    readonly trace: EDATraceMetadata;
    readonly webSocket: WebSocket;
  }): void {
    if (this.transcript === undefined) {
      this.close(input.webSocket, EDA_WS_CLOSE_PROTOCOL_ERROR, "unsupported");
      return;
    }
    this.transcript.accept(input);
  }

  /**
   * Re-read every transcript socket, held or hibernated, at the current cut. The served version
   * changed without a publication (a rebuilt version activated), so each subscriber receives a
   * complete replacement (design §7 step 4, §9.4).
   */
  async refreshTranscript(): Promise<void> {
    if (this.transcript === undefined) return;
    const sockets = [...this.transcript.webSockets()];
    for (const webSocket of this.options.getWebSockets?.() ?? []) {
      if (this.sockets.has(webSocket) || this.transcript.has(webSocket)) continue;
      const decoded = await decodeWebSocketAttachment(webSocket.deserializeAttachment());
      if (decoded._tag !== "Decoded" || decoded.attachment.kind !== "eda-transcript-v1") continue;
      if (
        this.transcript.has(webSocket) ||
        this.transcript.restore(webSocket, decoded.attachment)
      ) {
        sockets.push(webSocket);
      }
    }
    this.transcript.serveRestored(sockets);
  }

  /**
   * The session's log was destroyed. Forget its reduced state, since the new log restarts at
   * seq 0, then drop live content and close every transcript socket, including those still
   * hibernated, which a just-woken object has not restored yet. They are recognised by their
   * attachment kind without being restored.
   */
  async sessionDestroyed(): Promise<void> {
    this.reduced = undefined;
    if (this.transcript === undefined) return;
    const hibernated: WebSocket[] = [];
    for (const webSocket of this.options.getWebSockets?.() ?? []) {
      if (this.sockets.has(webSocket) || this.transcript.has(webSocket)) continue;
      const decoded = await decodeWebSocketAttachment(webSocket.deserializeAttachment());
      if (decoded._tag === "Decoded" && decoded.attachment.kind === "eda-transcript-v1") {
        hibernated.push(webSocket);
      }
    }
    this.transcript.reset(hibernated);
  }

  /** Wait for scheduled transcript flushes; for orderly shutdown and tests. */
  async settled(): Promise<void> {
    await this.transcript?.settled();
  }

  resolveProjection(id: string | undefined): EDAWebSocketProjection<ProjectionState> | undefined {
    if (id === undefined) return undefined;
    if (this.options.webSocketProjection?.id === id) return this.options.webSocketProjection;
    return undefined;
  }

  async accept(input: {
    readonly afterSeq: SequenceNumber;
    readonly sessionId: SessionId;
    readonly trace: EDATraceMetadata;
    readonly webSocket: WebSocket;
    readonly projectionState?: ProjectionState;
  }): Promise<void> {
    const subscriberId = SubscriberId.make(crypto.randomUUID());
    const delivery = makeWebSocketDeliveryState({
      subscriberId,
      resumeSeq: input.afterSeq,
      policy: defaultEDAWebSocketFlowControl,
    });
    const state: EventWebSocketState<ProjectionState> = {
      sessionId: input.sessionId,
      subscriberId,
      trace: input.trace,
      delivery,
      catchUpDeferred: false,
      head: input.afterSeq,
      queue: Promise.resolve(),
      ...(input.projectionState === undefined ? {} : { projectionState: input.projectionState }),
    };
    this.sockets.set(input.webSocket, state);
    // The Durable Object calls this immediately after ctx.acceptWebSocket().
    // Register and attach synchronously before the first await so no platform
    // callback can observe an accepted socket without recovery state.
    if (!this.persist(input.webSocket, state)) return;
    if (!(await this.send(input.webSocket, state, [deliveryHelloFrame(delivery)]))) return;
    if (!(await this.prepare(input.webSocket, state))) return;
    await this.enqueue(input.webSocket, state, async () => {
      await this.readAndDeliver(input.webSocket, state, input.afterSeq);
    });
  }

  async message(webSocket: WebSocket, message: string | ArrayBuffer): Promise<void> {
    if (typeof message !== "string") {
      this.close(webSocket, EDA_WS_CLOSE_PROTOCOL_ERROR, "binary");
      return;
    }
    if (message === EDA_WEB_SOCKET_PING_MESSAGE) {
      // Cloudflare auto-response normally intercepts this without waking the
      // object. Keep the fallback independent of attachment recovery for
      // direct controller hosts and unit tests.
      try {
        webSocket.send(EDA_WEB_SOCKET_PONG_MESSAGE);
      } catch {
        this.close(webSocket, EDA_WS_CLOSE_SEND_FAILED, "send-failed");
      }
      return;
    }

    const restored = await this.restore(webSocket);
    if (restored === "transcript") {
      await this.transcript?.message(webSocket, message);
      return;
    }
    if (restored === "closed") return;
    const state = restored;
    if (state === undefined) {
      this.close(webSocket, EDA_WS_CLOSE_PROTOCOL_ERROR, "protocol");
      return;
    }
    const frame = await Effect.runPromise(
      this.decodeClientMessage(message, state).pipe(
        Effect.tapError((error) =>
          Effect.logWarning("EDA WebSocket client frame decode failed", {
            subscriberId: state.subscriberId,
            issue: Schema.isSchemaError(error) ? error.issue._tag : "InvalidFrame",
          }),
        ),
        Effect.option,
      ),
    );
    if (frame._tag === "None") {
      this.close(webSocket, EDA_WS_CLOSE_PROTOCOL_ERROR, "protocol");
      return;
    }
    const clientFrame = frame.value;
    if (clientFrame._tag === "ping") return;

    if (!(await this.prepare(webSocket, state))) return;
    await this.enqueue(webSocket, state, async () => {
      await this.interpret(webSocket, state, onClientAck(state.delivery, clientFrame, Date.now()));
    });
  }

  closed(webSocket: WebSocket): void {
    this.sockets.delete(webSocket);
    this.transcript?.closed(webSocket);
  }

  async flushDeferredCatchUp(sessionId: SessionId): Promise<void> {
    const deliveries: Promise<void>[] = [];
    for (const [webSocket, state] of this.sockets) {
      if (state.sessionId !== sessionId || !state.catchUpDeferred) continue;
      deliveries.push(
        this.enqueue(webSocket, state, async () => {
          if (!state.catchUpDeferred) return;
          state.catchUpDeferred = false;
          await this.readAndDeliver(webSocket, state, state.delivery.sentDurableThroughSeq);
        }),
      );
    }
    await Promise.all(deliveries);
  }

  private async fanoutPublishedEvent(event: PositionedEvent, reduced: ReducedState): Promise<void> {
    this.observeReduced(reduced);
    // Fold into the transcript fence first and synchronously, even with no transcript socket
    // open, so no failure while restoring or serving raw sockets can make the live-content
    // accumulator miss a publication. Transcript sockets already held are served now.
    const heldTranscriptSockets = new Set(this.transcript?.webSockets() ?? []);
    this.transcript?.onPublished(event, [...heldTranscriptSockets]);
    const webSockets = new Set([
      ...(this.options.getWebSockets?.() ?? []),
      ...this.sockets.keys(),
      ...(this.transcript?.webSockets() ?? []),
    ]);
    const deliveries: Promise<void>[] = [];
    const transcriptSockets: WebSocket[] = [];
    for (const webSocket of webSockets) {
      const state = await this.restore(webSocket);
      if (state === "transcript") {
        transcriptSockets.push(webSocket);
        continue;
      }
      if (state === undefined || state === "closed") continue;
      deliveries.push(
        this.enqueue(webSocket, state, async () => {
          if (event.event.durability !== "durable") {
            await this.interpret(
              webSocket,
              state,
              onEphemeralEvent(state.delivery, event, Date.now()),
            );
            return;
          }
          state.head = SequenceNumber.make(Math.max(state.head, event.position.seq));
          if (event.position.seq <= state.delivery.sentDurableThroughSeq) return;
          if (event.position.seq === state.delivery.sentDurableThroughSeq + 1) {
            await this.interpret(
              webSocket,
              state,
              onDurableEvents(state.delivery, [event], state.head, Date.now()),
            );
            return;
          }
          await this.readAndDeliver(webSocket, state, state.delivery.sentDurableThroughSeq);
        }),
      );
    }
    // Transcript sockets restored from hibernation by this fan-out read at the new boundary.
    this.transcript?.serveRestored(
      transcriptSockets.filter((webSocket) => !heldTranscriptSockets.has(webSocket)),
    );
    await Promise.all(deliveries);
  }

  private async restore(
    webSocket: WebSocket,
  ): Promise<EventWebSocketState<ProjectionState> | "transcript" | "closed" | undefined> {
    const existing = this.sockets.get(webSocket);
    if (existing !== undefined) return existing;
    if (this.transcript?.has(webSocket) === true) return "transcript";
    const decoded = await decodeWebSocketAttachment(webSocket.deserializeAttachment());
    if (decoded._tag !== "Decoded") {
      this.close(webSocket, EDA_WS_CLOSE_PROTOCOL_ERROR, "protocol");
      return undefined;
    }
    // Another caller may have restored this socket while the attachment was decoding.
    const restoredMeanwhile = this.sockets.get(webSocket);
    if (restoredMeanwhile !== undefined) return restoredMeanwhile;
    if (this.transcript?.has(webSocket) === true) return "transcript";
    if (decoded.attachment.kind === "eda-transcript-v1") {
      if (this.transcript === undefined) {
        this.close(webSocket, EDA_WS_CLOSE_PROTOCOL_ERROR, "protocol");
        return undefined;
      }
      // A transcript socket that cannot resume is closed by the transcript owner with its own code.
      return this.transcript.restore(webSocket, decoded.attachment) ? "transcript" : "closed";
    }
    const attachment = decoded.attachment;
    const projectionState =
      attachment.projection === undefined
        ? undefined
        : await this.decodeProjectionState(attachment.projection.id, attachment.projection.state);
    if (attachment.projection !== undefined && projectionState === undefined) {
      this.close(webSocket, EDA_WS_CLOSE_PROTOCOL_ERROR, "protocol");
      return undefined;
    }
    const state: EventWebSocketState<ProjectionState> = {
      sessionId: attachment.sessionId,
      subscriberId: attachment.subscriberId,
      trace: attachment.trace,
      delivery: restoreWebSocketDeliveryState({
        subscriberId: attachment.subscriberId,
        policy: defaultEDAWebSocketFlowControl,
        checkpoint: attachment.delivery,
      }),
      catchUpDeferred: false,
      head: attachment.delivery.sentDurableThroughSeq,
      queue: Promise.resolve(),
      ...(projectionState === undefined ? {} : { projectionState }),
    };
    this.sockets.set(webSocket, state);
    return state;
  }

  private async prepare(
    webSocket: WebSocket,
    state: EventWebSocketState<ProjectionState>,
  ): Promise<boolean> {
    try {
      await this.options.prepareSession(state.sessionId);
      return this.sockets.get(webSocket) === state;
    } catch (error) {
      await Effect.runPromise(
        Effect.logError("EDA WebSocket session preparation failed", {
          error,
          subscriberId: state.subscriberId,
        }),
      );
      this.close(webSocket, EDA_WS_CLOSE_SEND_FAILED, "subscriber-failed");
      return false;
    }
  }

  private async interpret(
    webSocket: WebSocket,
    state: EventWebSocketState<ProjectionState>,
    result: EDAWebSocketDeliveryResult,
  ): Promise<boolean> {
    state.delivery = result.state;
    for (const action of result.actions) {
      switch (action._tag) {
        case "Persist":
          if (!this.persist(webSocket, state)) return false;
          break;
        case "Send":
          if (!(await this.send(webSocket, state, action.frames))) return false;
          break;
        case "ReadEventPage":
          if (!(await this.readAndDeliver(webSocket, state, action.afterSeq))) return false;
          break;
        case "Close":
          this.close(webSocket, action.code, action.reason);
          return false;
      }
    }
    return true;
  }

  private async readAndDeliver(
    webSocket: WebSocket,
    state: EventWebSocketState<ProjectionState>,
    afterSeq: SequenceNumber,
  ): Promise<boolean> {
    // A read waits for the runtime, and startup recovery publishes while the runtime is built, so
    // a read from a publication (a gap, or a suppressed frame reopening the window) waits for the
    // build it is part of. Defer it; preparing the session flushes it once the runtime is ready.
    if (!this.options.isSessionReady(state.sessionId)) {
      state.catchUpDeferred = true;
      return true;
    }
    const page = await this.options.readEventPage({
      afterSeq,
      limit: state.delivery.policy.maxInFlightFrames * state.delivery.policy.maxFrameEvents,
      sessionId: state.sessionId,
      subscriberId: state.subscriberId,
      trace: state.trace,
    });
    this.observeReduced(page.reduced);
    state.head = SequenceNumber.make(Math.max(state.head, page.head));
    if (page.events.length === 0) return true;
    return await this.interpret(
      webSocket,
      state,
      onDurableEvents(state.delivery, page.events, state.head, Date.now()),
    );
  }

  private observeReduced(reduced: ReducedState): void {
    if (this.reduced === undefined || reduced.lastSeq >= this.reduced.lastSeq) {
      this.reduced = reduced;
    }
  }

  private persist(webSocket: WebSocket, state: EventWebSocketState<ProjectionState>): boolean {
    try {
      const projection =
        state.projectionState === undefined ? undefined : this.options.webSocketProjection;
      if (state.projectionState !== undefined && projection === undefined) {
        this.close(webSocket, EDA_WS_CLOSE_PROTOCOL_ERROR, "protocol");
        return false;
      }
      const attachment = EDAWebSocketAttachment.make({
        kind: "eda-events-v2",
        sessionId: state.sessionId,
        subscriberId: state.subscriberId,
        trace: state.trace,
        delivery: checkpointWebSocketDeliveryState(state.delivery),
        ...(state.projectionState === undefined || projection === undefined
          ? {}
          : {
              projection: {
                id: projection.id,
                state: projection.encodeState(state.projectionState),
              },
            }),
      });
      webSocket.serializeAttachment(encodeWebSocketAttachment(attachment));
      return true;
    } catch {
      this.close(webSocket, EDA_WS_CLOSE_SEND_FAILED, "attachment-failed");
      return false;
    }
  }

  private send(
    webSocket: WebSocket,
    state: EventWebSocketState<ProjectionState>,
    frames: ReadonlyArray<EDAWebSocketServerFrame>,
  ): Promise<boolean> {
    return this.sendPrepared(webSocket, state, frames);
  }

  private async sendPrepared(
    webSocket: WebSocket,
    state: EventWebSocketState<ProjectionState>,
    frames: ReadonlyArray<EDAWebSocketServerFrame>,
  ): Promise<boolean> {
    try {
      const encodedFrames: string[] = [];
      const followUpActions: EDAWebSocketDeliveryAction[] = [];
      for (const frame of frames) {
        const projected =
          state.projectionState === undefined
            ? undefined
            : this.options.webSocketProjection?.encodeServerFrame(frame, state.projectionState, {
                reduced: this.reduced,
              });
        if (state.projectionState !== undefined && projected === undefined) {
          this.close(webSocket, EDA_WS_CLOSE_PROTOCOL_ERROR, "protocol");
          return false;
        }
        if (projected?._tag === "SuppressAndAck") {
          if (frame._tag !== "events") {
            this.close(webSocket, EDA_WS_CLOSE_PROTOCOL_ERROR, "protocol");
            return false;
          }
          state.projectionState = projected.state;
          const acknowledged = onHostSuppressedFrame(
            state.delivery,
            {
              durableThroughSeq: frame.durableThroughSeq,
              frameId: frame.frameId,
            },
            Date.now(),
          );
          state.delivery = acknowledged.state;
          followUpActions.push(
            ...acknowledged.actions.filter((action) => action._tag !== "Persist"),
          );
          continue;
        }
        if (projected !== undefined) state.projectionState = projected.state;
        const encoded =
          projected?._tag === "Send"
            ? projected.frame
            : encodeEDAWebSocketServerFrame(frame, this.options.webSocketProtocol);
        if (new TextEncoder().encode(encoded).byteLength > state.delivery.policy.maxFrameBytes) {
          this.close(webSocket, EDA_WS_CLOSE_PROTOCOL_ERROR, "frame-too-large");
          return false;
        }
        encodedFrames.push(encoded);
      }
      // Projection encoders may update app-owned state. Persist that state
      // before publishing any frame so eviction cannot roll the projection
      // back behind the client-visible stream.
      if (state.projectionState !== undefined && !this.persist(webSocket, state)) return false;
      for (const encoded of encodedFrames) webSocket.send(encoded);
      if (followUpActions.length > 0) {
        return await this.interpret(webSocket, state, {
          state: state.delivery,
          actions: coalesceFollowUpActions(followUpActions),
        });
      }
      return true;
    } catch {
      this.close(webSocket, EDA_WS_CLOSE_SEND_FAILED, "send-failed");
      return false;
    }
  }

  private enqueue(
    webSocket: WebSocket,
    state: EventWebSocketState<ProjectionState>,
    operation: () => Promise<void>,
  ): Promise<void> {
    const run = async (): Promise<void> => {
      try {
        await operation();
      } catch (error) {
        await Effect.runPromise(
          Effect.logError("EDA WebSocket operation failed", {
            error,
            subscriberId: state.subscriberId,
          }),
        );
        this.close(webSocket, EDA_WS_CLOSE_SEND_FAILED, "subscriber-failed");
      }
    };
    const next = state.queue.then(run);
    state.queue = next;
    return next;
  }

  private close(webSocket: WebSocket, code: number, reason: string): void {
    this.sockets.delete(webSocket);
    try {
      webSocket.close(code, reason);
    } catch {
      // Closing and already-closed sockets can still be returned by getWebSockets().
    }
  }

  private decodeClientMessage(
    message: string,
    state: EventWebSocketState<ProjectionState>,
  ): Effect.Effect<EDAWebSocketClientFrame, unknown> {
    return state.projectionState === undefined
      ? decodeEDAWebSocketClientMessage(message)
      : (this.options.webSocketProjection?.decodeClientMessage(message) ?? Effect.fail("protocol"));
  }

  private async decodeProjectionState(
    id: string,
    encoded: unknown,
  ): Promise<ProjectionState | undefined> {
    const projection = this.resolveProjection(id);
    if (projection === undefined) return undefined;
    const decoded = await Effect.runPromise(
      projection.decodeState(encoded).pipe(
        Effect.tapError((error) =>
          Effect.logWarning("EDA WebSocket projection state decode failed", {
            issue: Schema.isSchemaError(error) ? error.issue._tag : "InvalidState",
          }),
        ),
        Effect.option,
      ),
    );
    return decoded._tag === "Some" ? decoded.value : undefined;
  }
}

const coalesceFollowUpActions = (
  actions: ReadonlyArray<EDAWebSocketDeliveryAction>,
): ReadonlyArray<EDAWebSocketDeliveryAction> => {
  let readAfterSeq: SequenceNumber | undefined;
  const retained: EDAWebSocketDeliveryAction[] = [];
  for (const action of actions) {
    if (action._tag !== "ReadEventPage") {
      retained.push(action);
      continue;
    }
    readAfterSeq = SequenceNumber.make(Math.max(readAfterSeq ?? 0, action.afterSeq));
  }
  return readAfterSeq === undefined
    ? retained
    : [...retained, { _tag: "ReadEventPage", afterSeq: readAfterSeq }];
};
