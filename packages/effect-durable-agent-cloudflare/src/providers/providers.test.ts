import {
  CompactionExecutor,
  CompactionPlan,
  type CompactionExecutorInput,
} from "effect-durable-agent/services/compaction";
import { ModelResolver } from "effect-durable-agent/services/model-resolver";
import {
  getNativeCompaction,
  nativeCompactionSummaryMessage,
} from "effect-durable-agent/services/prompt-projector";
import {
  CompactionPolicyId,
  emptyContextProjection,
} from "effect-durable-agent/domain/context-projection";
import { initialReducedState } from "effect-durable-agent/domain/reduced-state";
import { FixedClock, testNowMs } from "effect-durable-agent/testkit/layers";
import { SequenceNumber } from "effect-durable-agent/types/core";
import * as Cause from "effect/Cause";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as Tracer from "effect/Tracer";
import * as Prompt from "effect/ai/Prompt";
import * as HttpBody from "effect/http/HttpBody";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as TestClock from "effect/testing/TestClock";
import { afterEach, describe, expect, it, vi } from "vite-plus/test";

import { prepareEDAAnthropicPrompt } from "./anthropic";
import {
  makeEDAMultiProviderModelResolverLayer,
  makeEDANativeCompactionExecutorLayer,
} from "./providers";
import {
  EDAProviderRequestOverride,
  gatewayEndpoint,
  makeEDAProviderHttpClient,
  prepareNativeCompaction,
  rehydrateNativeCompaction,
} from "./transport";

const anthropicBlock = { type: "compaction", content: "summary text", signature: "sig-1" };

const sentinelText = (provider: "anthropic" | "openai", items: ReadonlyArray<unknown>) => {
  const prepared = prepareNativeCompaction(
    provider,
    Prompt.fromMessages([
      nativeCompactionSummaryMessage("readable", {
        provider,
        modelId: "m",
        items: items.map((item) => JSON.parse(JSON.stringify(item))),
      }),
    ]),
  );
  const [message] = prepared.content;
  const part = message?.role === "user" ? message.content[0] : undefined;
  return part?.type === "text" ? part.text : "";
};

describe("native compaction transport", () => {
  it("replays an Anthropic block as its own assistant message, keeping the cache breakpoint", () => {
    const text = sentinelText("anthropic", [anthropicBlock]);
    const request = rehydrateNativeCompaction("anthropic", {
      url: new URL("https://api.anthropic.com/v1/messages"),
      headers: { "anthropic-beta": "existing-beta" },
      body: {
        messages: [
          { role: "user", content: [{ type: "text", text, cache_control: { type: "ephemeral" } }] },
          { role: "assistant", content: [{ type: "text", text: "kept" }] },
        ],
      },
    });
    expect(request.headers["anthropic-beta"]).toBe("existing-beta,compact-2026-09-04");
    expect(request.body).toEqual({
      messages: [
        {
          role: "assistant",
          content: [{ ...anthropicBlock, cache_control: { type: "ephemeral" } }],
        },
        { role: "assistant", content: [{ type: "text", text: "kept" }] },
      ],
    });
  });

  it("keeps the block first in a merged user message", () => {
    const text = sentinelText("anthropic", [anthropicBlock]);
    const request = rehydrateNativeCompaction("anthropic", {
      url: new URL("https://api.anthropic.com/v1/messages"),
      headers: {},
      body: {
        messages: [
          {
            role: "user",
            content: [
              { type: "text", text },
              { type: "text", text: "next question" },
            ],
          },
        ],
      },
    });
    expect(request.body).toEqual({
      messages: [
        { role: "user", content: [anthropicBlock, { type: "text", text: "next question" }] },
      ],
    });
  });

  it("splices an OpenAI compacted window in place of the summary message", () => {
    const window = [
      { type: "message", role: "user", content: [{ type: "input_text", text: "kept user" }] },
      { type: "compaction", encrypted_content: "enc" },
    ];
    const text = sentinelText("openai", window);
    const request = rehydrateNativeCompaction("openai", {
      url: new URL("https://api.openai.com/v1/responses"),
      headers: {},
      body: {
        input: [
          { role: "developer", content: "instructions" },
          { role: "user", content: [{ type: "input_text", text }] },
          { role: "user", content: [{ type: "input_text", text: "next" }] },
        ],
      },
    });
    expect(request.body).toEqual({
      input: [
        { role: "developer", content: "instructions" },
        ...window,
        { role: "user", content: [{ type: "input_text", text: "next" }] },
      ],
    });
  });

  it("keeps other providers' native summaries readable", () => {
    const prompt = Prompt.fromMessages([
      nativeCompactionSummaryMessage("readable summary", {
        provider: "openai",
        modelId: "gpt",
        items: [{ type: "compaction" }],
      }),
    ]);
    const [message] = prepareNativeCompaction("anthropic", prompt).content;
    expect(message?.role === "user" ? message.content : []).toMatchObject([
      { type: "text", text: "readable summary" },
    ]);
  });

  it("routes gateway endpoints per provider", () => {
    expect(gatewayEndpoint("openai", new URL("https://api.openai.com/v1/responses"))).toBe(
      "responses",
    );
    expect(gatewayEndpoint("anthropic", new URL("https://api.anthropic.com/v1/messages"))).toBe(
      "v1/messages",
    );
    expect(
      gatewayEndpoint(
        "google",
        new URL(
          "https://generativelanguage.googleapis.com/v1beta/models/gemini-4-neon:streamGenerateContent?alt=sse",
        ),
      ),
    ).toBe("v1beta/models/gemini-4-neon:streamGenerateContent?alt=sse");
  });

  it("sends Google traffic to the gateway's google-ai-studio provider with the key header", async () => {
    const runs: Array<AIGatewayUniversalRequest | AIGatewayUniversalRequest[]> = [];
    const aiGateway = {
      getLog: async () => ({}),
      getUrl: async () => "https://gateway.example.com/google-ai-studio",
      patchLog: async () => undefined,
      run: async (request: AIGatewayUniversalRequest | AIGatewayUniversalRequest[]) => {
        runs.push(request);
        return new Response(
          JSON.stringify({
            candidates: [{ content: { parts: [{ text: "ok" }] }, finishReason: "STOP" }],
          }),
          { status: 200, headers: { "content-type": "application/json" } },
        );
      },
    };
    await Effect.gen(function* () {
      const resolver = yield* ModelResolver;
      const model = yield* resolver.resolve({ provider: "google", modelId: "gemini-4-neon" });
      return yield* model.generateText({ prompt: "hi" });
    }).pipe(
      Effect.provide(
        makeEDAMultiProviderModelResolverLayer({
          google: { aiGateway, apiKey: "test-key" },
          resolve: (selection) => ({
            provider: "google",
            modelId: selection?.modelId ?? "gemini-4-neon",
            config: {},
          }),
        }),
      ),
      Effect.runPromise,
    );
    expect(runs).toHaveLength(1);
    expect(runs[0]).toMatchObject({
      provider: "google-ai-studio",
      endpoint: "v1beta/models/gemini-4-neon:generateContent",
      headers: { "x-goog-api-key": "test-key" },
      query: { contents: [{ role: "user", parts: [{ text: "hi" }] }] },
    });
  });
});

describe("Anthropic prompt preparation", () => {
  it("turns EDA cache hints into cache_control and leaves other messages alone", () => {
    const hint = { "effect-durable-agent": { cacheBreakpoint: true } };
    const prompt = Prompt.fromMessages([
      Prompt.makeMessage("system", { content: "instructions", options: hint }),
      Prompt.makeMessage("user", {
        content: [Prompt.textPart({ text: "history" })],
        options: hint,
      }),
      Prompt.makeMessage("user", { content: [Prompt.textPart({ text: "per-request data" })] }),
    ]);
    const prepared = prepareEDAAnthropicPrompt(prompt).content;
    expect(prepared.map((message) => message.options.anthropic)).toEqual([
      { cacheControl: { type: "ephemeral" } },
      { cacheControl: { type: "ephemeral" } },
      undefined,
    ]);
  });
});

interface Recorded {
  readonly url: string;
  readonly headers: Record<string, string>;
  readonly body: Record<string, unknown>;
}

/** Serialize a Messages response the way the API streams a compaction result. */
const anthropicStream = (message: Record<string, unknown>) => {
  const { content, stop_reason, usage, ...rest } = message;
  const blocks = Array.isArray(content) ? content : [];
  const events = [
    {
      type: "message_start",
      message: {
        ...rest,
        content: [],
        stop_reason: null,
        usage: { input_tokens: 0, output_tokens: 0 },
      },
    },
    { type: "ping" },
    ...blocks.flatMap((block, index) => [
      { type: "content_block_start", index, content_block: block },
      { type: "content_block_stop", index },
    ]),
    { type: "message_delta", delta: { stop_reason, stop_sequence: null }, usage },
    { type: "message_stop" },
  ];
  return new RawBody(
    events.map((event) => `event: ${event.type}\ndata: ${JSON.stringify(event)}\n\n`).join(""),
  );
};

class RawBody {
  constructor(readonly text: string) {}
}

const stubFetch = (respond: (request: Recorded) => unknown) => {
  const recorded: Array<Recorded> = [];
  vi.stubGlobal("fetch", async (input: URL | string, init: RequestInit) => {
    const request: Recorded = {
      url: String(input),
      headers: Object.fromEntries(new Headers(init.headers).entries()),
      body: JSON.parse(String(init.body)),
    };
    recorded.push(request);
    const response = respond(request);
    return new Response(response instanceof RawBody ? response.text : JSON.stringify(response), {
      status: 200,
      headers: { "content-type": "application/json" },
    });
  });
  return recorded;
};

const compactionInput = (provider: string, modelId: string) =>
  Effect.gen(function* () {
    const resolver = yield* ModelResolver;
    const selection = { provider, modelId };
    const prompt = resolver.preparePrompt?.(
      selection,
      Prompt.make([
        { role: "system", content: "instructions" },
        { role: "user", content: [{ type: "text", text: "earlier question" }] },
      ]),
    );
    return {
      plan: CompactionPlan.make({
        policyId: CompactionPolicyId.make("test"),
        sourceFromSeq: SequenceNumber.make(1),
        sourceToSeq: SequenceNumber.make(1),
        retainedFromContextSeq: SequenceNumber.make(2),
      }),
      state: { ...initialReducedState, modelSelection: selection },
      context: emptyContextProjection,
      model: yield* resolver.resolve(selection),
      prompt: prompt ?? Prompt.empty,
      toolkit: undefined,
    } satisfies CompactionExecutorInput;
  });

const runCompaction = (provider: string, modelId: string) =>
  Effect.gen(function* () {
    const executor = yield* CompactionExecutor;
    return yield* executor.execute(yield* compactionInput(provider, modelId));
  }).pipe(
    Effect.provide(makeEDANativeCompactionExecutorLayer()),
    Effect.provide(
      makeEDAMultiProviderModelResolverLayer({
        openai: { apiKey: "sk-test" },
        anthropic: { apiKey: "sk-ant-test" },
        google: { apiKey: "gemini-test" },
        resolve: (selection) =>
          selection?.provider === "anthropic" || selection?.provider === "google"
            ? { provider: selection.provider, modelId: selection.modelId, config: {} }
            : { provider: "openai", modelId: selection?.modelId ?? "gpt", config: {} },
      }),
    ),
    Effect.runPromise,
  );

describe("native compaction executors", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it("compacts Anthropic sessions with on-demand compaction and sums iteration usage", async () => {
    const recorded = stubFetch(() =>
      anthropicStream({
        id: "msg_1",
        type: "message",
        role: "assistant",
        model: "claude-opus-5-5",
        content: [anthropicBlock],
        stop_reason: "compaction",
        stop_sequence: null,
        usage: {
          input_tokens: 0,
          output_tokens: 0,
          iterations: [
            {
              type: "compaction",
              input_tokens: 60,
              cache_read_input_tokens: 45_000,
              cache_creation_input_tokens: 0,
              output_tokens: 900,
            },
          ],
        },
      }),
    );

    const output = await runCompaction("anthropic", "claude-opus-5-5");

    expect(recorded).toHaveLength(1);
    expect(recorded[0]?.headers["anthropic-beta"]).toContain("compact-2026-09-04");
    // The rewritten body is framed by fetch, never by the adapter's original length.
    expect(recorded[0]?.headers["content-length"]).toBeUndefined();
    expect(recorded[0]?.body).toMatchObject({
      compaction: { type: "summarize" },
      max_tokens: 16_000,
      model: "claude-opus-5-5",
      stream: true,
    });
    expect(output.text).toBe("summary text");
    expect(output.usage).toEqual({
      inputTokens: 45_060,
      cachedInputTokens: 45_000,
      cacheWriteInputTokens: 0,
      outputTokens: 900,
    });
    expect(getNativeCompaction(output.promptMessage)).toEqual({
      provider: "anthropic",
      modelId: "claude-opus-5-5",
      items: [anthropicBlock],
    });
  });

  it("compacts OpenAI sessions with /responses/compact and drops instruction items", async () => {
    const window = [
      { type: "message", role: "developer", content: [{ type: "input_text", text: "dup" }] },
      {
        type: "message",
        role: "user",
        content: [{ type: "input_text", text: "earlier question" }],
      },
      { type: "compaction", id: "cmp_1", encrypted_content: "enc" },
    ];
    const recorded = stubFetch(() => ({
      id: "resp_1",
      object: "response.compaction",
      output: window,
      usage: {
        input_tokens: 36_547,
        input_tokens_details: { cached_tokens: 36_346, cache_write_tokens: 0 },
        output_tokens: 1_026,
      },
    }));

    const output = await runCompaction("openai", "gpt-6.1-sol");

    expect(recorded).toHaveLength(1);
    expect(recorded[0]?.url).toBe("https://api.openai.com/v1/responses/compact");
    expect(Object.keys(recorded[0]?.body ?? {}).sort()).toEqual(["input", "model"]);
    expect(output.usage).toEqual({
      inputTokens: 36_547,
      cachedInputTokens: 36_346,
      cacheWriteInputTokens: 0,
      outputTokens: 1_026,
    });
    expect(getNativeCompaction(output.promptMessage)?.items).toEqual(window.slice(1));
  });

  it("summarizes Google sessions with the prompt-prefix fallback, as an earlier request plus the summary request", async () => {
    const recorded = stubFetch(() => ({
      candidates: [
        {
          content: {
            parts: [
              { text: "**Summarizing**", thought: true },
              { text: "The user asked an earlier question." },
            ],
          },
          finishReason: "STOP",
        },
      ],
      usageMetadata: {
        promptTokenCount: 6_000,
        cachedContentTokenCount: 5_000,
        candidatesTokenCount: 40,
        thoughtsTokenCount: 60,
      },
    }));

    const output = await runCompaction("google", "gemini-4-hydrogen");

    expect(recorded).toHaveLength(1);
    expect(recorded[0]?.url).toBe(
      "https://generativelanguage.googleapis.com/v1beta/models/gemini-4-hydrogen:generateContent",
    );
    // The earlier request's contents, unchanged, then the summary request as a turn of its own.
    expect(recorded[0]?.body.contents).toEqual([
      { role: "user", parts: [{ text: "earlier question" }] },
      { role: "user", parts: [{ text: expect.stringContaining("Do not call any tools.") }] },
    ]);
    expect(output.executorId).toBe("prompt-prefix-summary");
    expect(output.text).toBe("The user asked an earlier question.");
    expect(output.usage).toEqual({
      inputTokens: 6_000,
      cachedInputTokens: 5_000,
      cacheWriteInputTokens: 0,
      outputTokens: 100,
      textTokens: 40,
      reasoningTokens: 60,
    });
  });
});

describe("multi-provider resolution", () => {
  it("rejects a host that resolves a selection to another provider", async () => {
    const layer = makeEDAMultiProviderModelResolverLayer({
      openai: { apiKey: "test-key" },
      anthropic: { apiKey: "test-key" },
      resolve: () => ({ provider: "anthropic", modelId: "claude-model", config: {} }),
    });
    const exit = await Effect.gen(function* () {
      const resolver = yield* ModelResolver;
      return yield* resolver.resolve({ provider: "openai", modelId: "alias" });
    }).pipe(Effect.provide(layer), Effect.exit, Effect.runPromise);
    expect(Exit.isFailure(exit) && Cause.hasDies(exit.cause)).toBe(true);
  });
});

describe("provider transport HTTP retries", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  const makeTrackedResponse = (
    status: number,
    bodyText: string,
    headers: Readonly<Record<string, string>> = {},
  ) => {
    let cancelled = false;
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new TextEncoder().encode(bodyText));
        controller.close();
      },
      cancel() {
        cancelled = true;
      },
    });
    return {
      response: new Response(stream, { status, headers }),
      wasCancelled: () => cancelled,
    };
  };

  it("retries transient HTTP statuses with 500ms/1000ms backoff, cancels discarded bodies, and emits one span per attempt", async () => {
    const first = makeTrackedResponse(524, "error code: 524\n");
    const second = makeTrackedResponse(503, "overloaded");
    const third = makeTrackedResponse(200, '{"ok":true}', { "content-type": "application/json" });
    const responses = [first.response, second.response, third.response];
    let calls = 0;
    vi.stubGlobal("fetch", async () => {
      const next = responses[calls++];
      if (next === undefined) throw new Error(`unexpected attempt ${calls}`);
      return next;
    });

    const spans: Array<{ readonly name: string; readonly attributes: Map<string, unknown> }> = [];
    const recordingTracer = Tracer.make({
      span: (options) => {
        const span = new Tracer.NativeSpan(options);
        const end = span.end.bind(span);
        span.end = (endTime, exit) => {
          end(endTime, exit);
          spans.push({ name: span.name, attributes: new Map(span.attributes) });
        };
        return span;
      },
    });
    const client = makeEDAProviderHttpClient({ provider: "google" });
    const request = HttpClientRequest.post(
      "https://generativelanguage.googleapis.com/v1beta/models/gemini-4-neon:streamGenerateContent",
      { body: HttpBody.jsonUnsafe({ contents: [] }) },
    );

    const result = await Effect.gen(function* () {
      const fiber = yield* Effect.forkChild(
        client.execute(request).pipe(Effect.flatMap((response) => response.text)),
      );
      yield* Effect.yieldNow;
      yield* TestClock.adjust(Duration.millis(499));
      expect(calls).toBe(1);
      expect(first.wasCancelled()).toBe(true);

      yield* TestClock.adjust(Duration.millis(1));
      yield* TestClock.adjust(Duration.millis(999));
      expect(calls).toBe(2);
      expect(second.wasCancelled()).toBe(true);

      yield* TestClock.adjust(Duration.millis(1));
      expect(calls).toBe(3);

      return yield* Fiber.join(fiber);
    }).pipe(
      Effect.provide(Layer.merge(TestClock.layer(), Layer.succeed(Tracer.Tracer, recordingTracer))),
      Effect.runPromise,
    );

    expect(result).toBe('{"ok":true}');
    expect(third.wasCancelled()).toBe(false);
    const postSpans = spans.filter((span) => span.name === "POST");
    expect(postSpans.map((span) => span.attributes.get("http.response.status_code"))).toEqual([
      524, 503, 200,
    ]);
  });

  it("keeps the final response body readable when retries are exhausted", async () => {
    const replies = [
      makeTrackedResponse(524, "error code: 524\n"),
      makeTrackedResponse(524, "error code: 524\n"),
      makeTrackedResponse(524, "error code: 524\n"),
    ];
    let calls = 0;
    vi.stubGlobal("fetch", async () => {
      const next = replies[calls++];
      if (next === undefined) throw new Error(`unexpected attempt ${calls}`);
      return next.response;
    });

    const client = makeEDAProviderHttpClient({ provider: "google" });
    const request = HttpClientRequest.post(
      "https://generativelanguage.googleapis.com/v1beta/models/gemini-4-neon:streamGenerateContent",
    );
    const { status, text } = await client.execute(request).pipe(
      Effect.flatMap((response) =>
        Effect.map(response.text, (body) => ({ status: response.status, text: body })),
      ),
      Effect.provide(FixedClock(testNowMs)),
      Effect.runPromise,
    );

    expect(calls).toBe(3);
    expect(status).toBe(524);
    expect(text).toBe("error code: 524\n");
    expect(replies[0]?.wasCancelled()).toBe(true);
    expect(replies[1]?.wasCancelled()).toBe(true);
    expect(replies[2]?.wasCancelled()).toBe(false);
  });

  it("honours Retry-After up to 30 seconds and fails fast when Retry-After exceeds the cap", async () => {
    let calls = 0;
    vi.stubGlobal("fetch", async () => {
      calls++;
      return calls === 1
        ? new Response("rate limited", { status: 429, headers: { "retry-after": "3" } })
        : new Response("ok", { status: 200 });
    });

    const client = makeEDAProviderHttpClient({ provider: "openai" });
    const request = HttpClientRequest.post("https://api.openai.com/v1/responses");
    const status = await Effect.gen(function* () {
      const fiber = yield* Effect.forkChild(client.execute(request));
      yield* Effect.yieldNow;
      expect(calls).toBe(1);
      yield* TestClock.adjust(Duration.millis(2_999));
      expect(calls).toBe(1);
      yield* TestClock.adjust(Duration.millis(1));
      expect(calls).toBe(2);
      return (yield* Fiber.join(fiber)).status;
    }).pipe(Effect.provide(TestClock.layer()), Effect.runPromise);
    expect(status).toBe(200);

    calls = 0;
    vi.stubGlobal("fetch", async () => {
      calls++;
      return new Response("too long", { status: 429, headers: { "retry-after": "60" } });
    });
    const capped = await client
      .execute(request)
      .pipe(Effect.provide(TestClock.layer()), Effect.runPromise);
    expect(calls).toBe(1);
    expect(capped.status).toBe(429);
  });

  it.each([
    [400, {}],
    [401, {}],
    [402, {}],
    [403, {}],
    [404, {}],
    [422, {}],
    [501, {}],
    [503, { "x-should-retry": "false" }],
  ] as const)("does not retry HTTP %i (headers %j)", async (status, headers) => {
    let calls = 0;
    vi.stubGlobal("fetch", async () => {
      calls++;
      return new Response("no retry", { status, headers });
    });
    const client = makeEDAProviderHttpClient({ provider: "anthropic" });
    const response = await client
      .execute(HttpClientRequest.post("https://api.anthropic.com/v1/messages"))
      .pipe(Effect.provide(FixedClock(testNowMs)), Effect.runPromise);
    expect(calls).toBe(1);
    expect(response.status).toBe(status);
  });

  it("retries thrown connection errors via the Effect clock and does not retry request-preparation errors", async () => {
    let calls = 0;
    vi.stubGlobal("fetch", async () => {
      calls++;
      if (calls < 3) throw new TypeError("connection reset");
      return new Response("recovered", { status: 200 });
    });
    const client = makeEDAProviderHttpClient({ provider: "openai" });
    const request = HttpClientRequest.post("https://api.openai.com/v1/responses");
    const response = await Effect.gen(function* () {
      const fiber = yield* Effect.forkChild(client.execute(request));
      yield* Effect.yieldNow;
      expect(calls).toBe(1);
      yield* TestClock.adjust(Duration.millis(500));
      expect(calls).toBe(2);
      yield* TestClock.adjust(Duration.millis(1_000));
      expect(calls).toBe(3);
      return yield* Fiber.join(fiber);
    }).pipe(Effect.provide(TestClock.layer()), Effect.runPromise);
    expect(response.status).toBe(200);

    let rewrites = 0;
    const prepExit = await client.execute(request).pipe(
      Effect.provideService(EDAProviderRequestOverride, {
        rewrite: () => {
          rewrites++;
          throw new Error("bad rewrite");
        },
        onResponse: () => undefined,
      }),
      Effect.provide(FixedClock(testNowMs)),
      Effect.exit,
      Effect.runPromise,
    );
    expect(Exit.isFailure(prepExit)).toBe(true);
    expect(rewrites).toBe(1);
  });

  it("calls EDAProviderRequestOverride.onResponse once with the final response after a retry", async () => {
    let calls = 0;
    vi.stubGlobal("fetch", async () => {
      calls++;
      return calls === 1
        ? new Response("error code: 524\n", { status: 524 })
        : new Response('{"summary":"done"}', {
            status: 200,
            headers: { "content-type": "application/json" },
          });
    });
    const observed: Array<{ readonly status: number; readonly body: unknown }> = [];
    const client = makeEDAProviderHttpClient({ provider: "openai" });
    const response = await client
      .execute(HttpClientRequest.post("https://api.openai.com/v1/responses"))
      .pipe(
        Effect.provideService(EDAProviderRequestOverride, {
          rewrite: (req) => req,
          onResponse: (status, body) => {
            observed.push({ status, body });
          },
        }),
        Effect.provide(FixedClock(testNowMs)),
        Effect.runPromise,
      );
    expect(calls).toBe(2);
    expect(response.status).toBe(200);
    expect(observed).toEqual([{ status: 200, body: { summary: "done" } }]);
  });

  it("stops retrying immediately when interrupted during backoff", async () => {
    let calls = 0;
    vi.stubGlobal("fetch", async () => {
      calls++;
      return new Response("busy", { status: 503 });
    });
    const client = makeEDAProviderHttpClient({ provider: "google" });
    const request = HttpClientRequest.post(
      "https://generativelanguage.googleapis.com/v1beta/models/gemini-4-neon:streamGenerateContent",
    );
    await Effect.gen(function* () {
      const fiber = yield* Effect.forkChild(client.execute(request));
      yield* TestClock.adjust(Duration.millis(100));
      expect(calls).toBe(1);
      yield* Fiber.interrupt(fiber);
      yield* TestClock.adjust(Duration.seconds(10));
      expect(calls).toBe(1);
    }).pipe(Effect.provide(TestClock.layer()), Effect.runPromise);
  });

  it("recovers Anthropic and OpenAI model calls from a transient HTTP 524 through the shared transport", async () => {
    let anthropicCalls = 0;
    vi.stubGlobal("fetch", async () => {
      anthropicCalls++;
      if (anthropicCalls === 1) {
        return new Response("error code: 524\n", { status: 524 });
      }
      const sse = anthropicStream({
        id: "msg_1",
        type: "message",
        role: "assistant",
        model: "claude-opus-5-5",
        content: [{ type: "text", text: "ok" }],
        stop_reason: "end_turn",
        stop_sequence: null,
        usage: { input_tokens: 5, output_tokens: 2 },
      });
      return new Response(sse.text, {
        status: 200,
        headers: { "content-type": "text/event-stream" },
      });
    });

    const layer = makeEDAMultiProviderModelResolverLayer({
      anthropic: { apiKey: "sk-ant-test" },
      openai: { apiKey: "sk-openai-test" },
      resolve: (selection) =>
        selection?.provider === "anthropic"
          ? { provider: "anthropic", modelId: selection.modelId, config: {} }
          : { provider: "openai", modelId: selection?.modelId ?? "gpt-6.1-sol", config: {} },
    });

    const anthropicParts = await Effect.gen(function* () {
      const resolver = yield* ModelResolver;
      const model = yield* resolver.resolve({ provider: "anthropic", modelId: "claude-opus-5-5" });
      return yield* model.streamText({ prompt: "hi" }).pipe(Stream.runCollect);
    }).pipe(Effect.provide(layer), Effect.provide(FixedClock(testNowMs)), Effect.runPromise);
    expect(anthropicCalls).toBe(2);
    expect(Array.from(anthropicParts).some((part) => part.type === "finish")).toBe(true);

    let openAiCalls = 0;
    vi.stubGlobal("fetch", async () => {
      openAiCalls++;
      if (openAiCalls === 1) {
        return new Response("error code: 524\n", { status: 524 });
      }
      const events = [
        {
          type: "response.completed",
          sequence_number: 1,
          response: {
            id: "resp_1",
            object: "response",
            created_at: 1,
            status: "completed",
            model: "gpt-6.1-sol",
            output: [],
            usage: { input_tokens: 5, output_tokens: 2, total_tokens: 7 },
          },
        },
      ];
      return new Response(
        events.map((event) => `event: ${event.type}\ndata: ${JSON.stringify(event)}\n\n`).join(""),
        { status: 200, headers: { "content-type": "text/event-stream" } },
      );
    });
    const openAiParts = await Effect.gen(function* () {
      const resolver = yield* ModelResolver;
      const model = yield* resolver.resolve({ provider: "openai", modelId: "gpt-6.1-sol" });
      return yield* model.streamText({ prompt: "hi" }).pipe(Stream.runCollect);
    }).pipe(Effect.provide(layer), Effect.provide(FixedClock(testNowMs)), Effect.runPromise);
    expect(openAiCalls).toBe(2);
    expect(Array.from(openAiParts).some((part) => part.type === "finish")).toBe(true);
  });

  it("preserves HTTP status and response excerpt on exhausted Anthropic and OpenAI 524 errors", async () => {
    vi.stubGlobal("fetch", async () => new Response("error code: 524\n", { status: 524 }));
    const layer = makeEDAMultiProviderModelResolverLayer({
      anthropic: { apiKey: "sk-ant-test" },
      openai: { apiKey: "sk-openai-test" },
      resolve: (selection) =>
        selection?.provider === "anthropic"
          ? { provider: "anthropic", modelId: selection.modelId, config: {} }
          : { provider: "openai", modelId: selection?.modelId ?? "gpt-6.1-sol", config: {} },
    });

    const anthropicExit = await Effect.gen(function* () {
      const resolver = yield* ModelResolver;
      const model = yield* resolver.resolve({ provider: "anthropic", modelId: "claude-opus-5-5" });
      return yield* model.streamText({ prompt: "hi" }).pipe(Stream.runCollect);
    }).pipe(
      Effect.provide(layer),
      Effect.provide(FixedClock(testNowMs)),
      Effect.exit,
      Effect.runPromise,
    );
    expect(Exit.isFailure(anthropicExit)).toBe(true);
    if (Exit.isFailure(anthropicExit)) {
      const message = String(Cause.squash(anthropicExit.cause));
      expect(message).toContain("HTTP 524");
      expect(message).toContain("error code: 524");
      expect(message).not.toContain("Server error");
    }

    const openAiExit = await Effect.gen(function* () {
      const resolver = yield* ModelResolver;
      const model = yield* resolver.resolve({ provider: "openai", modelId: "gpt-6.1-sol" });
      return yield* model.streamText({ prompt: "hi" }).pipe(Stream.runCollect);
    }).pipe(
      Effect.provide(layer),
      Effect.provide(FixedClock(testNowMs)),
      Effect.exit,
      Effect.runPromise,
    );
    expect(Exit.isFailure(openAiExit)).toBe(true);
    if (Exit.isFailure(openAiExit)) {
      const message = String(Cause.squash(openAiExit.cause));
      expect(message).toContain("HTTP 524");
      expect(message).toContain("error code: 524");
      expect(message).not.toContain("Server error");
    }
  });

  it("normalizes retired provider selections before provider dispatch while keeping mismatch guard", async () => {
    const recorded = stubFetch(() => ({
      id: "resp_norm",
      object: "response",
      created_at: 1,
      status: "completed",
      model: "gpt-6.1-sol",
      output: [
        {
          id: "msg_1",
          type: "message",
          role: "assistant",
          status: "completed",
          content: [{ type: "output_text", text: "ok", annotations: [] }],
        },
      ],
      usage: { input_tokens: 4, output_tokens: 1, total_tokens: 5 },
    }));
    const normalizedTarget = {
      provider: "openai",
      modelId: "gpt-6.1-sol",
      settings: { effort: "medium" },
    };
    const layer = makeEDAMultiProviderModelResolverLayer({
      openai: { apiKey: "sk-openai-test" },
      normalizeSelection: (selection) =>
        selection.provider === "legacy-gia-agent" ? normalizedTarget : selection,
      resolve: (selection) => {
        if (selection?.provider === "openai") {
          return { provider: "openai", modelId: selection.modelId, config: {} };
        }
        if (selection?.provider === "anthropic") {
          // Deliberately mismatched provider to verify the defect guard still fires.
          return { provider: "openai", modelId: "gpt-6.1-sol", config: {} };
        }
        throw new Error(`Unsupported provider: ${selection?.provider}`);
      },
    });

    const result = await Effect.gen(function* () {
      const resolver = yield* ModelResolver;
      const legacy = { provider: "legacy-gia-agent", modelId: "legacy-transcript" };
      expect(resolver.normalizeSelection?.(legacy)).toEqual(normalizedTarget);
      const model = yield* resolver.resolve(legacy);
      const text = yield* model.generateText({ prompt: "hello" });
      const prepared = resolver.preparePrompt?.(
        legacy,
        Prompt.fromMessages([
          nativeCompactionSummaryMessage("readable", {
            provider: "openai",
            modelId: "gpt-6.1-sol",
            items: [{ type: "compaction", encrypted_content: "enc" }],
          }),
        ]),
      );
      return { text: text.text, prepared };
    }).pipe(Effect.provide(layer), Effect.runPromise);

    expect(result.text).toBe("ok");
    expect(recorded).toHaveLength(1);
    expect(recorded[0]?.url).toContain("/responses");
    const firstMsg = result.prepared?.content[0];
    const firstPart = firstMsg?.role === "user" ? firstMsg.content[0] : undefined;
    expect(firstPart?.type === "text" ? firstPart.text : "").toContain("eda-native-compaction:v1:");

    // Non-normalized mismatch must still die.
    const mismatchExit = await Effect.gen(function* () {
      const resolver = yield* ModelResolver;
      return yield* resolver.resolve({ provider: "anthropic", modelId: "claude-opus-5-5" });
    }).pipe(Effect.provide(layer), Effect.exit, Effect.runPromise);
    expect(Exit.isFailure(mismatchExit) && Cause.hasDies(mismatchExit.cause)).toBe(true);
  });
});
