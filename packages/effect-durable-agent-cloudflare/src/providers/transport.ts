import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Data from "effect/Data";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import * as Headers from "effect/http/Headers";
import * as HttpBody from "effect/http/HttpBody";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientError from "effect/http/HttpClientError";
import type * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import type * as Schema from "effect/Schema";
import * as AiError from "effect/ai/AiError";
import * as Prompt from "effect/ai/Prompt";
import { getNativeCompaction } from "effect-durable-agent/services/prompt-projector";

/** Providers whose HTTP traffic EDA's transport understands. */
export type EDAProvider = "openai" | "anthropic" | "google";

/** Cloudflare AI Gateway provider name for each provider. */
const GATEWAY_PROVIDER: { readonly [P in EDAProvider]: string } = {
  openai: "openai",
  anthropic: "anthropic",
  google: "google-ai-studio",
};

/** Request about to leave EDA's transport, as decoded JSON. */
export interface EDAProviderRequest {
  readonly url: URL;
  readonly headers: Readonly<Record<string, string>>;
  readonly body: unknown;
}

/**
 * One-shot rewrite an executor installs around a single model call, for provider endpoints the
 * Effect AI adapters do not model (OpenAI `/responses/compact`, Anthropic on-demand compaction).
 * The adapter still builds the request from the EDA prompt; the override rewrites it and receives
 * the raw provider response. The adapter's own handling of that response is then ignored.
 */
export interface EDAProviderRequestOverride {
  readonly rewrite: (request: EDAProviderRequest) => EDAProviderRequest;
  readonly onResponse: (status: number, body: unknown) => void;
}

/** Override in effect for the current model call, if any. */
export const EDAProviderRequestOverride = Context.Reference<EDAProviderRequestOverride | undefined>(
  "effect-durable-agent-cloudflare/EDAProviderRequestOverride",
  { defaultValue: () => undefined },
);

const NATIVE_COMPACTION_SENTINEL = "⁣eda-native-compaction:v1:";

/**
 * Replace stored native compaction messages for `provider` with a transport sentinel the provider
 * transport swaps for the native items. Other providers' native items stay as readable summaries.
 */
export const prepareNativeCompaction = (
  provider: EDAProvider,
  prompt: Prompt.Prompt,
): Prompt.Prompt =>
  Prompt.fromMessages(
    prompt.content.map((message) => {
      const native = getNativeCompaction(message);
      if (native === undefined || native.provider !== provider || message.role !== "user") {
        return message;
      }
      return Prompt.makeMessage("user", {
        content: [Prompt.textPart({ text: encodeSentinel(native.items) })],
        options: message.options,
      });
    }),
  );

/**
 * Remove the assistant parts that hold only another provider's state, and any assistant message
 * left with no parts. Such a part has no text and carries provider metadata (a Gemini thought
 * signature on an empty answer part, an OpenAI item id, an Anthropic signature on omitted
 * thinking) but none of `provider`'s, so `provider` has no use for it. Anthropic rejects an empty
 * text block and an assistant message with no content. This is the rule the Anthropic and OpenAI
 * adapters already apply to reasoning that lacks their own metadata.
 */
export const withoutOtherProvidersState = (
  provider: EDAProvider,
  prompt: Prompt.Prompt,
): Prompt.Prompt =>
  Prompt.fromMessages(
    prompt.content.flatMap((message): ReadonlyArray<Prompt.Message> => {
      if (message.role !== "assistant") return [message];
      const content = message.content.filter((part) => !isOtherProvidersState(provider, part));
      if (content.length === message.content.length) return [message];
      return content.length === 0 ? [] : [{ ...message, content }];
    }),
  );

const isOtherProvidersState = (provider: EDAProvider, part: Prompt.AssistantMessagePart): boolean =>
  (part.type === "text" || part.type === "reasoning") &&
  part.text.length === 0 &&
  Object.keys(part.options).length > 0 &&
  !Object.hasOwn(part.options, provider);

const encodeSentinel = (items: ReadonlyArray<Schema.Json>): string =>
  `${NATIVE_COMPACTION_SENTINEL}${bytesToBase64(new TextEncoder().encode(JSON.stringify(items)))}`;

const decodeSentinel = (text: string): ReadonlyArray<unknown> | undefined => {
  if (!text.startsWith(NATIVE_COMPACTION_SENTINEL)) return undefined;
  const parsed: unknown = JSON.parse(
    new TextDecoder().decode(base64ToBytes(text.slice(NATIVE_COMPACTION_SENTINEL.length))),
  );
  return Array.isArray(parsed) ? parsed : undefined;
};

const bytesToBase64 = (bytes: Uint8Array): string => {
  let binary = "";
  for (const byte of bytes) binary += String.fromCharCode(byte);
  return btoa(binary);
};

const base64ToBytes = (value: string): Uint8Array =>
  Uint8Array.from(atob(value), (char) => char.charCodeAt(0));

/** Anthropic beta that lets requests carry on-demand compaction blocks. */
export const ANTHROPIC_COMPACTION_BETA = "compact-2026-09-04";

/** Rewrite provider request bodies that carry native compaction sentinels. */
export const rehydrateNativeCompaction = (
  provider: EDAProvider,
  request: EDAProviderRequest,
): EDAProviderRequest => {
  if (!isRecord(request.body)) return request;
  switch (provider) {
    case "anthropic":
      return rehydrateAnthropicCompaction(request, request.body);
    case "openai":
      return rehydrateOpenAiCompaction(request, request.body);
    case "google":
      // Gemini has no compaction endpoint, so no Google request carries native items.
      return request;
  }
};

const rehydrateAnthropicCompaction = (
  request: EDAProviderRequest,
  body: Readonly<Record<string, unknown>>,
): EDAProviderRequest => {
  const messages = body.messages;
  if (!Array.isArray(messages)) return request;
  let found = false;
  const rewritten = messages.map((message: unknown) => {
    if (!isRecord(message) || !Array.isArray(message.content)) return message;
    const content = message.content.flatMap((block: unknown) => {
      if (!isRecord(block) || block.type !== "text" || typeof block.text !== "string") {
        return [block];
      }
      const items = decodeSentinel(block.text);
      if (items === undefined) return [block];
      found = true;
      // A breakpoint on the summary moves onto the block ("a breakpoint after the summary").
      return block.cache_control === undefined
        ? items
        : items.map((item, index) =>
            index === items.length - 1 && isRecord(item)
              ? { ...item, cache_control: block.cache_control }
              : item,
          );
    });
    // The block stands as an assistant message of its own when nothing else shares the message.
    const role =
      content.length > 0 && content.every((block) => isRecord(block) && block.type === "compaction")
        ? "assistant"
        : message.role;
    return { ...message, role, content };
  });
  if (!found) return request;
  return {
    ...request,
    headers: withBeta(request.headers, ANTHROPIC_COMPACTION_BETA),
    body: { ...body, messages: rewritten },
  };
};

const rehydrateOpenAiCompaction = (
  request: EDAProviderRequest,
  body: Readonly<Record<string, unknown>>,
): EDAProviderRequest => {
  const input = body.input;
  if (!Array.isArray(input)) return request;
  let found = false;
  const rewritten = input.flatMap((item: unknown) => {
    const items = sentinelItems(item);
    if (items === undefined) return [item];
    found = true;
    return items;
  });
  return found ? { ...request, body: { ...body, input: rewritten } } : request;
};

const sentinelItems = (item: unknown): ReadonlyArray<unknown> | undefined => {
  if (!isRecord(item) || item.role !== "user") return undefined;
  const content = item.content;
  if (typeof content === "string") return decodeSentinel(content);
  if (!Array.isArray(content) || content.length !== 1) return undefined;
  const [part] = content;
  return isRecord(part) && typeof part.text === "string" ? decodeSentinel(part.text) : undefined;
};

/** Add a beta flag to an `anthropic-beta` header without duplicating existing flags. */
export const withBeta = (
  headers: Readonly<Record<string, string>>,
  beta: string,
): Readonly<Record<string, string>> => {
  const key = Object.keys(headers).find((name) => name.toLowerCase() === "anthropic-beta");
  const existing =
    key === undefined ? [] : (headers[key] ?? "").split(",").map((value) => value.trim());
  const flags = [...new Set([...existing.filter((value) => value.length > 0), beta])];
  const rest = Object.fromEntries(
    Object.entries(headers).filter(([name]) => name.toLowerCase() !== "anthropic-beta"),
  );
  return { ...rest, "anthropic-beta": flags.join(",") };
};

const isRecord = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);

/** Transport options shared by EDA's provider clients. */
export interface EDAProviderTransportOptions {
  readonly provider: EDAProvider;
  /** Cloudflare AI Gateway binding; requests go direct over `fetch` when absent. */
  readonly aiGateway?: AiGateway | undefined;
  /** Anthropic beta flags added to every Anthropic request. */
  readonly anthropicBetas?: ReadonlyArray<string> | undefined;
}

/** Parse a `Retry-After` header (seconds or HTTP-date) into a delay measured from `now`. */
export const parseRetryAfterHeader = (
  raw: string | undefined,
  now: number,
): Duration.Duration | undefined => {
  if (raw === undefined) return undefined;
  const parsed = Headers.parseRetryAfter(raw);
  return Result.isSuccess(parsed) ? Headers.retryAfterDelay(parsed.success, now) : undefined;
};

/**
 * Restore HTTP status and response excerpt on upstream `@effect/ai-*` `InternalProviderError` and
 * `UnknownError` reasons that collapse non-JSON 5xx responses (such as a Cloudflare 524) to
 * `"Server error"` or an empty description.
 */
export const enrichProviderAiError = (error: AiError.AiError): AiError.AiError => {
  const { reason } = error;
  if (reason._tag !== "InternalProviderError" && reason._tag !== "UnknownError") {
    return error;
  }
  const http = reason.http;
  const status = http?.response?.status;
  if (status === undefined) return error;
  const existing = reason.description?.trim();
  if (existing !== undefined && existing !== "" && existing !== "Server error") {
    return error;
  }
  const trimmedBody = http?.body?.trim();
  const body = trimmedBody === undefined || trimmedBody === "" ? undefined : trimmedBody;
  const description =
    body === undefined
      ? `HTTP ${status}`
      : `HTTP ${status} Response: ${body.length > 200 ? `${body.slice(0, 200)}...` : body}`;
  return AiError.make({
    module: error.module,
    method: error.method,
    reason:
      reason._tag === "InternalProviderError"
        ? new AiError.InternalProviderError({
            description,
            metadata: reason.metadata,
            ...(http === undefined ? {} : { http }),
          })
        : new AiError.UnknownError({
            description,
            metadata: reason.metadata,
            ...(http === undefined ? {} : { http }),
          }),
  });
};

const MAX_PROVIDER_RETRIES = 2;
const BASE_PROVIDER_RETRY_DELAY = Duration.millis(500);
const MAX_PROVIDER_RETRY_AFTER_MS = 30_000;

/** Transient provider and gateway statuses retried before any stream begins (408, 429, 5xx except 501/505). */
const isRetryableProviderStatus = (status: number): boolean =>
  status === 408 ||
  status === 429 ||
  (status >= 500 && status <= 599 && status !== 501 && status !== 505);

const retryDecisionForResponse = (
  response: HttpClientResponse.HttpClientResponse,
  now: number,
):
  | { readonly retry: false }
  | { readonly retry: true; readonly retryAfter: Duration.Duration | undefined } => {
  const shouldRetry = response.headers["x-should-retry"]?.trim().toLowerCase();
  if (shouldRetry === "false") return { retry: false };
  if (shouldRetry !== "true" && !isRetryableProviderStatus(response.status)) {
    return { retry: false };
  }
  const retryAfter = parseRetryAfterHeader(response.headers["retry-after"], now);
  if (retryAfter !== undefined && Duration.toMillis(retryAfter) > MAX_PROVIDER_RETRY_AFTER_MS) {
    return { retry: false };
  }
  return { retry: true, retryAfter };
};

class RetryableProviderResponse extends Data.TaggedError("RetryableProviderResponse")<{
  readonly response: HttpClientResponse.HttpClientResponse;
  readonly retryAfter: Duration.Duration | undefined;
}> {}

type RetryableAttemptError = HttpClientError.HttpClientError | RetryableProviderResponse;

const isRetryableAttemptError = (error: RetryableAttemptError): boolean =>
  error._tag === "RetryableProviderResponse" || error.reason._tag === "TransportError";

const cancelResponseBody = (response: HttpClientResponse.HttpClientResponse): Effect.Effect<void> =>
  Option.match(HttpClientResponse.toWeb(response), {
    onNone: () => Effect.void,
    onSome: (web) => {
      const body = web.body;
      return body === null
        ? Effect.void
        : Effect.ignore(
            Effect.tryPromise({
              try: () => body.cancel(),
              catch: () => undefined,
            }),
          );
    },
  });

/**
 * Exponential backoff (500 ms, 1,000 ms; two retries = three attempts) over the Effect Clock.
 * Respects `Retry-After` up to 30 s and cancels each discarded response body before retrying,
 * leaving the final exhausted response intact for the adapter's error mapper.
 */
const providerRetrySchedule: Schedule.Schedule<Duration.Duration, RetryableAttemptError> =
  Schedule.exponential(BASE_PROVIDER_RETRY_DELAY).pipe(
    Schedule.while<RetryableAttemptError, Duration.Duration>(
      ({ attempt, input }) => attempt <= MAX_PROVIDER_RETRIES && isRetryableAttemptError(input),
    ),
    Schedule.modifyDelay(({ input, duration }) => {
      if (input._tag !== "RetryableProviderResponse") return Effect.succeed(duration);
      const nextDelay =
        input.retryAfter === undefined ? duration : Duration.max(duration, input.retryAfter);
      // Only runs when another attempt is scheduled; exhausted retries return the response unread.
      return Effect.as(cancelResponseBody(input.response), nextDelay);
    }),
  );

/**
 * HttpClient for provider SDK clients. It replays native compaction items, applies the current
 * request override, retries connection failures and transient HTTP statuses (408, 429, and 5xx
 * including Cloudflare 524 and Anthropic 529) with per-attempt spans, and sends through the
 * Cloudflare AI Gateway binding or `fetch`.
 */
export const makeEDAProviderHttpClient = (
  options: EDAProviderTransportOptions,
): HttpClient.HttpClient => {
  const attemptClient = HttpClient.make((request, url, signal) =>
    Effect.gen(function* () {
      const override = yield* EDAProviderRequestOverride;
      const prepared = yield* Effect.try({
        try: () => {
          const headers =
            options.provider === "anthropic"
              ? (options.anthropicBetas ?? []).reduce(withBeta, stringHeaders(request))
              : stringHeaders(request);
          const base = rehydrateNativeCompaction(options.provider, {
            url,
            headers,
            body: requestBody(request.body),
          });
          return override === undefined ? base : override.rewrite(base);
        },
        catch: (cause) => encodeError(request, cause, "EDA provider request preparation failed"),
      });
      const response = yield* Effect.tryPromise({
        try: () => sendOnce(options, request, prepared, signal),
        catch: (cause) =>
          transportError(
            request,
            cause,
            options.aiGateway === undefined
              ? "Provider request failed"
              : "Cloudflare AI Gateway request failed",
          ),
      });
      return HttpClientResponse.fromWeb(request, response);
    }),
  );

  const retriedClient = HttpClient.transformResponse(attemptClient, (effect) =>
    effect.pipe(
      Effect.flatMap((response) =>
        Effect.gen(function* () {
          const now = yield* Clock.currentTimeMillis;
          const decision = retryDecisionForResponse(response, now);
          if (!decision.retry) return response;
          return yield* Effect.fail(
            new RetryableProviderResponse({
              response,
              retryAfter: decision.retryAfter,
            }),
          );
        }),
      ),
      Effect.retry(providerRetrySchedule),
      Effect.catchTag("RetryableProviderResponse", ({ response }) => Effect.succeed(response)),
    ),
  );

  return HttpClient.transformResponse(retriedClient, (effect) =>
    Effect.gen(function* () {
      const override = yield* EDAProviderRequestOverride;
      const response = yield* effect;
      if (override === undefined) return response;
      // Overridden calls hand the raw body to the executor; the adapter then sees the same bytes.
      const text = yield* response.text;
      override.onResponse(response.status, parseJson(text));
      const headers = Option.match(HttpClientResponse.toWeb(response), {
        onNone: () => response.headers,
        onSome: (web) => web.headers,
      });
      return HttpClientResponse.fromWeb(
        response.request,
        new Response(text, { status: response.status, headers }),
      );
    }),
  );
};

const sendOnce = async (
  options: EDAProviderTransportOptions,
  request: HttpClientRequest.HttpClientRequest,
  prepared: EDAProviderRequest,
  signal: AbortSignal,
): Promise<Response> => {
  const body = prepared.body === undefined ? undefined : JSON.stringify(prepared.body);
  if (options.aiGateway === undefined) {
    return fetch(prepared.url, {
      method: request.method,
      headers: prepared.headers,
      ...(body === undefined ? {} : { body }),
      signal,
    });
  }
  return options.aiGateway.run(
    {
      endpoint: gatewayEndpoint(options.provider, prepared.url),
      headers: prepared.headers,
      provider: GATEWAY_PROVIDER[options.provider],
      query: prepared.body,
    },
    { signal },
  );
};

/**
 * AI Gateway endpoint for a provider URL: OpenAI paths drop `/v1/`; Anthropic and Google keep
 * their version segment (`v1/messages`, `v1beta/models/...`) and query.
 */
export const gatewayEndpoint = (provider: EDAProvider, url: URL): string => {
  const path =
    provider === "openai" && url.pathname.startsWith("/v1/")
      ? url.pathname.slice("/v1/".length)
      : url.pathname.replace(/^\/+/, "");
  return `${path}${url.search}`;
};

/** Headers that describe the original body; the transport may rewrite it, so fetch recomputes them. */
const BODY_FRAMING_HEADERS = new Set(["host", "content-length", "transfer-encoding"]);

const stringHeaders = (request: HttpClientRequest.HttpClientRequest): Record<string, string> =>
  Object.fromEntries(
    Object.entries(request.headers).filter(
      (entry): entry is [string, string] =>
        typeof entry[1] === "string" && !BODY_FRAMING_HEADERS.has(entry[0].toLowerCase()),
    ),
  );

const requestBody = (body: HttpBody.HttpBody): unknown => {
  switch (body._tag) {
    case "Empty":
      return undefined;
    case "Raw":
      return typeof body.body === "string" ? parseJson(body.body) : body.body;
    case "Uint8Array":
      return parseJson(new TextDecoder().decode(body.body));
    default:
      throw new Error(`Unsupported provider request body: ${body._tag}`);
  }
};

const parseJson = (text: string): unknown => {
  try {
    const parsed: unknown = JSON.parse(text);
    return parsed;
  } catch {
    return text;
  }
};

const encodeError = (
  request: HttpClientRequest.HttpClientRequest,
  cause: unknown,
  description: string,
) =>
  new HttpClientError.HttpClientError({
    reason: new HttpClientError.EncodeError({ request, cause, description }),
  });

const transportError = (
  request: HttpClientRequest.HttpClientRequest,
  cause: unknown,
  description: string,
) =>
  new HttpClientError.HttpClientError({
    reason: new HttpClientError.TransportError({ request, cause, description }),
  });
