import * as Context from "effect/Context";
import type * as Effect from "effect/Effect";
import type * as Stream from "effect/Stream";
import type { AiError, LanguageModel, Prompt } from "effect/ai";
import type { DispatchDecision } from "../domain/dispatch-policy";
import type { ReducedState } from "../domain/reduced-state";
import type { RunContinuationDecision } from "../domain/run-continuation-policy";
import type { EDACommand } from "../types/commands";
import type { CommandId, InferenceId, MessageId, RunId, SessionId, TurnId } from "../types/core";
import type { DurableEventEnvelope, ModelSelectionPayload } from "../types/events";
import type { InferenceRunnerStreamPart } from "./inference-runner";
import type { EDAReducerStateSnapshot } from "./reducer-registry";
import type { EDASessionRegistry } from "./session-atoms";
import type { EDAModelToolkit } from "./tool-registry";

export interface EDAMiddlewareContext {
  readonly sessionId: SessionId;
  readonly state: ReducedState;
  readonly reducerStates: EDAReducerStateSnapshot;
  readonly registry: EDASessionRegistry;
}
interface PolicyEvents {
  readonly events?: ReadonlyArray<DurableEventEnvelope>;
}
export type EDARunStartDecision = PolicyEvents &
  (
    | { readonly _tag: "StartRun" }
    | { readonly _tag: "CompleteCommand" }
    | { readonly _tag: "CancelCommand"; readonly reason: string }
  );
export type EDADispatchDecision =
  | DispatchDecision
  | { readonly _tag: "DeferDispatch"; readonly reason?: string }
  | (PolicyEvents & {
      readonly _tag: "CancelDispatch";
      readonly commandId: CommandId;
      readonly reason: string;
    });
export type EDATurnContinuation = RunContinuationDecision & PolicyEvents;
type Decorator<C, D> = (context: C, next: () => D) => D;

export interface EDARunStartContext extends EDAMiddlewareContext {
  readonly runId: RunId;
  readonly commandId: CommandId;
  readonly command: EDACommand;
  readonly modelSelection: ModelSelectionPayload;
  readonly inputMessageIds: ReadonlyArray<MessageId>;
}

export interface EDATurnContinuationContext extends EDAMiddlewareContext {
  readonly commandId: CommandId;
  readonly runId: RunId;
  readonly turnId: TurnId;
}

/** Synchronous policy decorators. The first registered hook wraps the next hook. */
export interface EDAPolicyMiddleware {
  readonly name?: string;
  readonly wrapDispatch?: Decorator<EDAMiddlewareContext, EDADispatchDecision>;
  readonly wrapRunStart?: Decorator<EDARunStartContext, EDARunStartDecision>;
  readonly wrapTurnContinuation?: Decorator<EDATurnContinuationContext, EDATurnContinuation>;
}

export const EDAPolicyMiddleware = {
  make: <const M extends EDAPolicyMiddleware>(middleware: M): M => middleware,
} as const;

/** @internal */
export const decorate = <C, D>(hooks: ReadonlyArray<Decorator<C, D>>, ctx: C, next: () => D): D =>
  hooks.reduceRight<() => D>((inner, hook) => () => hook(ctx, inner), next)();

export type EDAInferenceStream = Stream.Stream<InferenceRunnerStreamPart, AiError.AiError>;
export interface EDAInferenceTransform {
  readonly prompt?: Prompt.RawInput;
  readonly toolkit?: EDAModelToolkit | undefined;
  readonly toolChoice?: LanguageModel.ToolChoice<string> | undefined;
  readonly wrapStream?: (stream: EDAInferenceStream) => EDAInferenceStream;
}
export interface EDAInferenceContext extends EDAMiddlewareContext {
  readonly runId: RunId;
  readonly turnId: TurnId;
  readonly inferenceId: InferenceId;
  readonly modelSelection: ModelSelectionPayload | undefined;
  readonly prompt: Prompt.Prompt;
  readonly toolkit: EDAModelToolkit | undefined;
  readonly toolChoice: LanguageModel.ToolChoice<string> | undefined;
}
/** State and prepared request captured at the start of a 1-based provider attempt. */
export interface EDAInferenceAttemptContext extends EDAInferenceContext {
  readonly attempt: number;
}
export interface EDAInferenceAttemptTransform extends EDAInferenceTransform {
  readonly shortCircuit?: EDAInferenceStream;
}
export interface EDAInferenceMiddleware {
  readonly name?: string;
  /** Runs on each attempt with fresh session state and the base prepared prompt. */
  readonly beforeAttempt?: (
    context: EDAInferenceAttemptContext,
  ) => Effect.Effect<EDAInferenceAttemptTransform, AiError.AiError>;
  /** Runs once, before the retry loop. Transforms compose in registration order. */
  readonly beforeInference?: (
    context: EDAInferenceContext,
  ) => Effect.Effect<EDAInferenceTransform, AiError.AiError>;
}

export const EDAInferenceMiddleware = {
  make: <const M extends EDAInferenceMiddleware>(middleware: M): M => middleware,
} as const;

export interface EDAMiddlewareOptions {
  readonly policyMiddleware?: ReadonlyArray<EDAPolicyMiddleware> | undefined;
  readonly inferenceMiddleware?: ReadonlyArray<EDAInferenceMiddleware> | undefined;
}
export const Middleware = Context.Reference<EDAMiddlewareOptions>(
  "effect-durable-agent/Middleware",
  { defaultValue: () => ({}) },
);
