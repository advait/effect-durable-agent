import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as Response from "effect/ai/Response";
import { describe, expect, it } from "vite-plus/test";

import { InferenceId, RunId, SessionId, TurnId } from "../types/core";
import {
  InferenceResilienceConfig,
  classifyProviderFailure,
  defaultInferenceResiliencePolicy,
  isRetryableProviderFailure,
} from "./inference-resilience";
import { InferenceRunner } from "./inference-runner";
import { SessionState } from "./session-state";
import { makeEdaTestLayer } from "../testkit/layers";

const SESSION_ID = SessionId.make("018f6bd5-2f2a-7b1e-8f1a-1f2e3d4c5b6a");
const inferenceInput = {
  runId: RunId.make("018f6bd5-2f2a-7b1e-9f1a-1f2e3d4c5b6a"),
  turnId: TurnId.make("018f6bd5-2f2a-7b1e-af1a-1f2e3d4c5b6a"),
  inferenceId: InferenceId.make("018f6bd5-2f2a-7b1e-bf1a-1f2e3d4c5b6a"),
};

const usage = () =>
  new Response.Usage({
    inputTokens: { uncached: undefined, total: 10, cacheRead: undefined, cacheWrite: undefined },
    outputTokens: { total: 5, text: undefined, reasoning: undefined },
  });

describe("inference-resilience", () => {
  it("classifies OpenAI generic SSE server errors with code: null as retryable ServerError", () => {
    const cases = [
      "Sorry, something went wrong.",
      "An internal error occurred.",
      "Unexpected server error",
      "Service temporarily unavailable",
      "Request failed, please try again shortly.",
    ];
    for (const message of cases) {
      const error = {
        type: "error",
        code: null,
        message,
        param: null,
        sequence_number: 2,
      };
      const classified = classifyProviderFailure(error);
      expect(classified).toMatchObject({
        _tag: "ServerError",
        message,
        retryable: true,
      });
      expect(isRetryableProviderFailure(classified, Duration.seconds(30))).toBe(true);
    }
  });

  it("keeps non-transient type: error SSE frames with code: null as NonRetryable", () => {
    const error = {
      type: "error",
      code: null,
      message: "Invalid prompt parameter.",
      param: "input",
      sequence_number: 2,
    };
    const classified = classifyProviderFailure(error);
    expect(classified).toMatchObject({
      _tag: "NonRetryable",
      message: "Invalid prompt parameter.",
      code: "error",
    });
    expect(isRetryableProviderFailure(classified, Duration.seconds(30))).toBe(false);
  });

  it("retries OpenAI generic SSE server error pre-first-output and succeeds on attempt 2", async () => {
    let calls = 0;
    const layer = makeEdaTestLayer({
      sessionId: SESSION_ID,
      parts: [
        Stream.make(
          Response.makePart("error", {
            error: {
              type: "error",
              code: null,
              message: "Sorry, something went wrong.",
              param: null,
              sequence_number: 2,
            },
          }),
        ),
        Stream.make(
          Response.makePart("text-delta", { id: "t1", delta: "recovered" }),
          Response.makePart("finish", { reason: "stop", usage: usage(), response: undefined }),
        ),
      ],
      onStreamText: () => {
        calls += 1;
      },
    });
    const result = await Effect.gen(function* () {
      const runner = yield* InferenceRunner;
      return yield* runner.runInference({
        ...inferenceInput,
        prompt: "hi",
        eventSink: yield* SessionState,
      });
    }).pipe(
      Effect.provide(
        Layer.merge(
          layer,
          Layer.succeed(InferenceResilienceConfig, {
            ...defaultInferenceResiliencePolicy,
            initialRetryDelay: Duration.millis(1),
            jitter: false,
            idleTimeout: Duration.infinity,
          }),
        ),
      ),
      Effect.runPromise,
    );

    expect(calls).toBe(2);
    expect(result.terminal).toMatchObject({
      _tag: "InferenceRunFinished",
      assistantText: "recovered",
    });
  });

  it("does not retry OpenAI generic SSE server error after output has been emitted", async () => {
    let calls = 0;
    const layer = makeEdaTestLayer({
      sessionId: SESSION_ID,
      parts: [
        Stream.make(
          Response.makePart("text-delta", { id: "t1", delta: "partial " }),
          Response.makePart("error", {
            error: {
              type: "error",
              code: null,
              message: "Sorry, something went wrong.",
              param: null,
              sequence_number: 4,
            },
          }),
        ),
      ],
      onStreamText: () => {
        calls += 1;
      },
    });
    const result = await Effect.gen(function* () {
      const runner = yield* InferenceRunner;
      return yield* runner.runInference({
        ...inferenceInput,
        prompt: "hi",
        eventSink: yield* SessionState,
      });
    }).pipe(Effect.provide(layer), Effect.runPromise);

    expect(calls).toBe(1);
    expect(result.terminal._tag).toBe("InferenceRunFailed");
    const failed = result.terminal.committed.find((c) => c.event.type === "InferenceFailed");
    expect(failed?.event.type === "InferenceFailed" && failed.event.payload.error).toMatchObject({
      message: "Sorry, something went wrong.",
      code: "provider.server_error",
    });
  });
});
