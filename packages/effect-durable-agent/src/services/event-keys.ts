import { effectDurableAgentNamespace, type DurableEventEnvelope } from "../types/events";
import type { CommittedDurableEvent } from "./session-store";

export interface EDAEventKey {
  readonly family: string;
  readonly entityKey: string;
}

/** Index an original event envelope and its assigned position in the append transaction. */
export type EDAEventKeyExtractor = (
  entry: CommittedDurableEvent<DurableEventEnvelope>,
) => ReadonlyArray<EDAEventKey>;

const commandTypes = new Set([
  "CommandAdmitted",
  "CommandStarted",
  "CommandCompleted",
  "CommandCancelled",
  "CommandFailed",
]);
export const commandLifecycleEventTypes = [...commandTypes, "RunStarted"] as const;
const runTypes = new Set([
  "RunStarted",
  "RunCompleted",
  "RunFailed",
  "RunInterrupted",
  "TurnStarted",
  "TurnCompleted",
  "TurnFailed",
  "TurnStopped",
  "TurnAttemptStarted",
  "TurnAttemptCompleted",
  "InferenceStarted",
  "InferenceCompleted",
  "InferenceFailed",
]);
const toolTypes = new Set(["ToolCallStarted", "ToolCallCompleted", "ToolCallFailed"]);
const requestTypes = new Set([
  "RunSchedulingRequested",
  "RunSchedulingGranted",
  "RunSchedulingInvalidated",
]);
const leaseTypes = new Set(["RunLeaseAwaited", "RunLeaseCancelled"]);
export const frameworkKeyEventTypes = [
  ...commandTypes,
  ...runTypes,
  ...toolTypes,
  ...requestTypes,
  ...leaseTypes,
  "ToolCallCreated",
  "ToolCallRejected",
];

const reservedFrameworkFamilies = new Set(["command", "run", "tool", "toolCall", "request"]);

/** True when `family` is owned by EDA internals and cannot be emitted by app key extractors. */
export const isReservedFrameworkKeyFamily = (family: string): boolean =>
  reservedFrameworkFamilies.has(family) || family.startsWith("_eda.");

/** Reject app key extractor entries that attempt to write into framework-owned key families. */
export const validateAppEventKeys = (
  keys: ReadonlyArray<EDAEventKey>,
): ReadonlyArray<EDAEventKey> => {
  for (const key of keys) {
    if (isReservedFrameworkKeyFamily(key.family)) {
      throw new Error(
        `App event key extractor cannot use reserved framework key family "${key.family}"`,
      );
    }
  }
  return keys;
};

const field = (object: unknown, key: string): unknown =>
  typeof object === "object" && object !== null ? Reflect.get(object, key) : undefined;

export const toolCreationFamily = "_eda.toolCallCreated";
export const frameworkEventKeys = (
  namespace: string,
  type: string,
  payload: unknown,
  toolCreation: (toolCallId: string) => unknown,
): ReadonlyArray<EDAEventKey> => {
  if (namespace !== effectDurableAgentNamespace) return [];
  const keys: EDAEventKey[] = [];
  const add = (family: string, entityKey: unknown) => {
    if (typeof entityKey === "string") keys.push({ family, entityKey });
  };
  if (commandTypes.has(type)) {
    add(
      "command",
      type === "CommandAdmitted"
        ? field(field(payload, "command"), "commandId")
        : field(payload, "commandId"),
    );
  } else if (runTypes.has(type)) {
    add("run", field(payload, "runId"));
    if (type === "RunCompleted" || type === "RunFailed" || type === "RunInterrupted")
      add("_eda.runTerminal", field(payload, "runId"));
    const ids = field(payload, "commandIds");
    if (type === "RunStarted" && Array.isArray(ids)) for (const id of ids) add("command", id);
  } else if (requestTypes.has(type)) {
    add("request", field(payload, "requestId"));
  } else if (leaseTypes.has(type)) {
    add("command", field(payload, "commandId"));
  } else if (type === "ToolCallCreated" || type === "ToolCallRejected") {
    if (type === "ToolCallCreated") add(toolCreationFamily, field(payload, "toolCallId"));
    add("run", field(payload, "runId"));
    add("tool", field(payload, "toolName") ?? field(field(payload, "promptPart"), "name"));
  } else if (toolTypes.has(type)) {
    let name = field(payload, "toolName") ?? field(field(payload, "promptPart"), "name");
    let run = field(payload, "runId");
    const id = field(payload, "toolCallId");
    if ((typeof name !== "string" || typeof run !== "string") && typeof id === "string") {
      const created = toolCreation(id);
      run ??= field(created, "runId");
      name ??= field(created, "toolName") ?? field(field(created, "promptPart"), "name");
    }
    add("run", run);
    add("tool", name);
  }
  return keys;
};
