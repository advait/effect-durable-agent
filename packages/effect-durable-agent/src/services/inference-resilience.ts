import * as Context from "effect/Context";
import * as Data from "effect/Data";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";
import * as AiError from "effect/ai/AiError";

import { assertNeverError } from "../domain/assert-never";
import { FailurePayload } from "../types/events";
import { failurePayloadFromUnknown } from "./started-boundary-guard";

/**
 * Policy for retrying transient pre-first-output inference failures and timing out idle streams.
 * Defaults match production Cloudflare Workers and provider budgets; hosts may override via
 * `Layer.succeed(InferenceResilienceConfig, ...)`.
 */
export interface InferenceResiliencePolicy {
  /** Maximum retries after the initial attempt (2 retries = 3 total attempts). */
  readonly maxRetries: number;
  /** Base delay for exponential backoff (`Schedule.exponential`). */
  readonly initialRetryDelay: Duration.Duration;
  /** Maximum `Retry-After` delay to wait; longer values fail fast without sleeping. */
  readonly maxRetryAfter: Duration.Duration;
  /** Whether to apply `Schedule.jittered` to backoff delays. */
  readonly jitter: boolean;
  /** Per-chunk idle timeout for provider streams (`Duration.infinity` disables it). */
  readonly idleTimeout: Duration.Duration;
}

/** Default inference resilience policy for live runtimes. */
export const defaultInferenceResiliencePolicy: InferenceResiliencePolicy = {
  maxRetries: 2,
  initialRetryDelay: Duration.seconds(1),
  maxRetryAfter: Duration.seconds(30),
  jitter: true,
  idleTimeout: Duration.seconds(120),
};

/** Ambient inference resilience policy for `InferenceRunner`. */
export const InferenceResilienceConfig = Context.Reference<InferenceResiliencePolicy>(
  "@effect-durable-agent/InferenceResilienceConfig",
  { defaultValue: () => defaultInferenceResiliencePolicy },
);

/** Raised when a provider stream emits no chunk within the configured idle timeout. */
export class InferenceIdleTimeout extends Data.TaggedError("InferenceIdleTimeout")<{
  readonly timeoutMs: number;
}> {
  override get message(): string {
    return `Provider stream idle for more than ${this.timeoutMs} ms`;
  }
}

/** Closed classification of provider failures observed during inference streaming. */
export type ProviderFailure =
  | {
      readonly _tag: "RateLimited";
      readonly message: string;
      readonly retryAfter: Duration.Duration | undefined;
      readonly details: unknown;
      /** False when the HTTP transport already exhausted its retry budget for this status. */
      readonly retryable: boolean;
    }
  | {
      readonly _tag: "Overloaded";
      readonly message: string;
      readonly details: unknown;
    }
  | {
      readonly _tag: "ServerError";
      readonly message: string;
      readonly details: unknown;
      /** False when the HTTP transport already exhausted its retry budget for this status. */
      readonly retryable: boolean;
    }
  | {
      readonly _tag: "Transport";
      readonly message: string;
      readonly details: unknown;
      /** False when the HTTP transport already exhausted its retry budget for connection errors. */
      readonly retryable: boolean;
    }
  | {
      readonly _tag: "IdleTimeout";
      readonly message: string;
      readonly timeoutMs: number;
    }
  | {
      readonly _tag: "NonRetryable";
      readonly message: string;
      readonly code: string | undefined;
      readonly details: unknown;
    };

/** Internal failure marker fed to `Effect.retry` for pre-first-output transient errors. */
export class RetryableInferenceFailure extends Data.TaggedError("RetryableInferenceFailure")<{
  readonly failure: ProviderFailure;
}> {}

const OVERLOAD_CODES = new Set([
  "server_is_overloaded",
  "overloaded_error",
  "overloaded",
  "service_unavailable",
  "service_unavailable_error",
  "capacity_exceeded",
]);

const RATE_LIMIT_CODES = new Set(["rate_limit_exceeded", "rate_limit_error", "too_many_requests"]);

const SERVER_ERROR_CODES = new Set(["server_error", "api_error", "internal_error", "internal"]);

const TRANSIENT_SERVER_ERROR_PHRASES = [
  "something went wrong",
  "internal error",
  "server error",
  "temporarily unavailable",
  "please try again",
] as const;

const isTransientServerErrorMessage = (message: string): boolean => {
  const lower = message.toLowerCase();
  return TRANSIENT_SERVER_ERROR_PHRASES.some((phrase) => lower.includes(phrase));
};

/** Classify an `AiError`, idle timeout, or provider SSE error object into a typed `ProviderFailure`. */
export const classifyProviderFailure = (error: unknown): ProviderFailure => {
  if (error instanceof InferenceIdleTimeout) {
    return {
      _tag: "IdleTimeout",
      message: error.message,
      timeoutMs: error.timeoutMs,
    };
  }

  if (AiError.isAiError(error)) {
    return classifyAiError(error);
  }

  const structured = extractStructuredProviderError(error);
  if (structured !== undefined) {
    const normalizedCode = structured.code?.toLowerCase();
    const normalizedType = structured.type?.toLowerCase();
    const message =
      structured.message !== undefined && structured.message !== ""
        ? structured.message
        : (structured.code ?? structured.type ?? "Provider stream error");
    if (
      (normalizedCode !== undefined && OVERLOAD_CODES.has(normalizedCode)) ||
      (normalizedType !== undefined && OVERLOAD_CODES.has(normalizedType))
    ) {
      return { _tag: "Overloaded", message, details: error };
    }
    if (
      (normalizedCode !== undefined && RATE_LIMIT_CODES.has(normalizedCode)) ||
      (normalizedType !== undefined && RATE_LIMIT_CODES.has(normalizedType))
    ) {
      return {
        _tag: "RateLimited",
        message,
        retryAfter: undefined,
        details: error,
        retryable: true,
      };
    }
    if (
      (normalizedCode !== undefined && SERVER_ERROR_CODES.has(normalizedCode)) ||
      (normalizedType !== undefined && SERVER_ERROR_CODES.has(normalizedType)) ||
      (normalizedCode === undefined &&
        normalizedType === "error" &&
        isTransientServerErrorMessage(message))
    ) {
      return { _tag: "ServerError", message, details: error, retryable: true };
    }
    return {
      _tag: "NonRetryable",
      message,
      code: structured.code ?? structured.type,
      details: error,
    };
  }

  const fallback = failurePayloadFromUnknown(error);
  return {
    _tag: "NonRetryable",
    message: fallback.message,
    code: fallback.code,
    details: fallback.details,
  };
};

const classifyAiError = (error: AiError.AiError): ProviderFailure => {
  const details = { name: error.name, stack: error.stack, reason: error.reason._tag };
  switch (error.reason._tag) {
    case "RateLimitError":
      return {
        _tag: "RateLimited",
        message: error.message,
        retryAfter: error.reason.retryAfter,
        details,
        retryable: error.reason.http?.response?.status === undefined,
      };
    case "InternalProviderError":
      return {
        _tag: "ServerError",
        message: error.message,
        details,
        retryable: error.reason.http?.response?.status === undefined,
      };
    case "NetworkError":
      if (error.reason.reason === "EncodeError" || error.reason.reason === "InvalidUrlError") {
        return {
          _tag: "NonRetryable",
          message: error.message,
          code: "provider.invalid_request",
          details,
        };
      }
      return {
        _tag: "Transport",
        message: error.message,
        details,
        // TransportError already ran through the HTTP transport's retry budget.
        retryable: false,
      };
    case "UnknownError": {
      const status = error.reason.http?.response?.status;
      if (status !== undefined && status >= 500 && status !== 501 && status !== 505) {
        return { _tag: "ServerError", message: error.message, details, retryable: false };
      }
      const lower = error.message.toLowerCase();
      if (lower.includes("overloaded") || lower.includes("service_unavailable")) {
        return { _tag: "Overloaded", message: error.message, details };
      }
      return { _tag: "NonRetryable", message: error.message, code: undefined, details };
    }
    case "AuthenticationError":
      return {
        _tag: "NonRetryable",
        message: error.message,
        code: "provider.authentication",
        details,
      };
    case "ContentPolicyError":
      return {
        _tag: "NonRetryable",
        message: error.message,
        code: "provider.content_policy",
        details,
      };
    case "InvalidRequestError":
      return {
        _tag: "NonRetryable",
        message: error.message,
        code: "provider.invalid_request",
        details,
      };
    case "InvalidOutputError":
      return {
        _tag: "NonRetryable",
        message: error.message,
        code: "provider.invalid_output",
        details,
      };
    case "InvalidResponseError":
      return {
        _tag: "NonRetryable",
        message: error.message,
        code: "provider.invalid_response",
        details,
      };
    case "QuotaExhaustedError":
      return {
        _tag: "NonRetryable",
        message: error.message,
        code: "provider.quota_exhausted",
        details,
      };
    case "UnsupportedSchemaError":
      return {
        _tag: "NonRetryable",
        message: error.message,
        code: "provider.unsupported_schema",
        details,
      };
    case "InvalidUserInputError":
      return {
        _tag: "NonRetryable",
        message: error.message,
        code: "provider.invalid_user_input",
        details,
      };
    case "InvalidToolResultError":
    case "StructuredOutputError":
    case "ToolConfigurationError":
    case "ToolNotFoundError":
    case "ToolParameterValidationError":
    case "ToolResultEncodingError":
    case "ToolkitRequiredError":
      return {
        _tag: "NonRetryable",
        message: error.message,
        code: "provider.tool_error",
        details,
      };
    default:
      throw assertNeverError(error.reason, "AiError reason");
  }
};

/** Whether a classified provider failure may be retried before any output has been emitted. */
export const isRetryableProviderFailure = (
  failure: ProviderFailure,
  maxRetryAfter: Duration.Duration,
): boolean => {
  switch (failure._tag) {
    case "RateLimited":
      return (
        failure.retryable &&
        (failure.retryAfter === undefined ||
          Duration.toMillis(failure.retryAfter) <= Duration.toMillis(maxRetryAfter))
      );
    case "ServerError":
      return failure.retryable;
    case "Transport":
      return failure.retryable;
    case "Overloaded":
    case "IdleTimeout":
      return true;
    case "NonRetryable":
      return false;
    default:
      throw assertNeverError(failure, "ProviderFailure");
  }
};

/** Durable error code for a classified `ProviderFailure`. */
export const providerFailureCode = (failure: ProviderFailure): string | undefined => {
  switch (failure._tag) {
    case "RateLimited":
      return "provider.rate_limited";
    case "Overloaded":
      return "provider.overloaded";
    case "ServerError":
      return "provider.server_error";
    case "Transport":
      return "provider.transport";
    case "IdleTimeout":
      return "provider.idle_timeout";
    case "NonRetryable":
      return failure.code;
    default:
      throw assertNeverError(failure, "ProviderFailure");
  }
};

/** Build a durable `FailurePayload` carrying the classified code and attempt count. */
export const failurePayloadFromProviderFailure = (
  failure: ProviderFailure,
  attempts: number,
): FailurePayload => {
  const code = providerFailureCode(failure);
  const details =
    failure._tag === "IdleTimeout"
      ? { failureClass: failure._tag, timeoutMs: failure.timeoutMs, attempts }
      : isRecord(failure.details)
        ? { ...failure.details, failureClass: failure._tag, attempts }
        : {
            failureClass: failure._tag,
            attempts,
            ...(failure.details === undefined ? {} : { cause: failure.details }),
          };
  return FailurePayload.make({
    message: failure.message,
    ...(code === undefined ? {} : { code }),
    details,
  });
};

/** Effect-native exponential backoff schedule for pre-first-output inference retries. */
export const makeInferenceRetrySchedule = (
  policy: InferenceResiliencePolicy,
): Schedule.Schedule<Duration.Duration, unknown> => {
  const base = Schedule.exponential(policy.initialRetryDelay);
  const withJitter = policy.jitter ? Schedule.jittered(base) : base;
  return withJitter.pipe(
    Schedule.while<unknown, Duration.Duration>(
      ({ attempt, input }) =>
        attempt <= policy.maxRetries && input instanceof RetryableInferenceFailure,
    ),
    Schedule.modifyDelay(({ input, duration }) => {
      if (!(input instanceof RetryableInferenceFailure)) return Effect.succeed(duration);
      const retryAfter =
        input.failure._tag === "RateLimited" ? input.failure.retryAfter : undefined;
      return Effect.succeed(
        retryAfter === undefined ? duration : Duration.max(duration, retryAfter),
      );
    }),
  );
};

const extractStructuredProviderError = (
  value: unknown,
):
  | {
      readonly code: string | undefined;
      readonly type: string | undefined;
      readonly message: string | undefined;
    }
  | undefined => {
  if (!isRecord(value) || value instanceof Error) return undefined;
  const nested = isRecord(value.error) ? value.error : value;
  const code = typeof nested.code === "string" ? nested.code : undefined;
  const type = typeof nested.type === "string" ? nested.type : undefined;
  const message = typeof nested.message === "string" ? nested.message : undefined;
  if (code === undefined && type === undefined && message === undefined) return undefined;
  return { code, type, message };
};

const isRecord = (value: unknown): value is Readonly<Record<string, unknown>> =>
  typeof value === "object" && value !== null && !Array.isArray(value);
