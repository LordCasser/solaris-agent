/** Built-in `conversation_configure` strict-descendant model/effort configuration handler (Layer 3). */
import type { ReasoningEffort } from '../../definitions/configOptions.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { ConversationLifecycle } from '../../records/conversation.js';
import { isJsonObject, onlyKeys } from '../../util/json.js';

export type ConfigureToolArguments = {
  readonly targetId: string;
  readonly model?: string;
  readonly effort?: ReasoningEffort | null;
  readonly hasEffort: boolean;
};

/** Strictly validate `conversation_configure` arguments (`{ targetId, model?, effort? }`, `additionalProperties: false`, NO `.trim()`). */
export function parseConfigureToolArguments(value: unknown): ConfigureToolArguments {
  if (!isJsonObject(value)) {
    throw new ServiceError('invalid-arguments', 400);
  }
  onlyKeys(value, ['targetId', 'model', 'effort'], 'invalid-arguments');
  if (typeof value.targetId !== 'string' || value.targetId.length === 0) {
    throw new ServiceError('invalid-arguments', 400, { field: 'targetId' });
  }
  const hasModel = Object.hasOwn(value, 'model') && value.model !== undefined;
  const hasEffort = Object.hasOwn(value, 'effort') && value.effort !== undefined;
  if (!hasModel && !hasEffort) {
    throw new ServiceError('invalid-arguments', 400, { reason: 'empty-configure-patch' });
  }
  let model: string | undefined;
  if (hasModel) {
    if (typeof value.model !== 'string' || value.model.length === 0) {
      throw new ServiceError('invalid-arguments', 400, { field: 'model' });
    }
    model = value.model;
  }
  let effort: ReasoningEffort | null | undefined;
  if (hasEffort) {
    if (value.effort === null) {
      effort = null;
    } else if (typeof value.effort === 'string' && value.effort.length > 0) {
      effort = value.effort as ReasoningEffort;
    } else {
      throw new ServiceError('invalid-arguments', 400, { field: 'effort' });
    }
  }
  return {
    targetId: value.targetId,
    ...(hasModel ? { model } : {}),
    ...(hasEffort ? { effort } : {}),
    hasEffort,
  };
}

export type ConfigureToolResult = {
  readonly conversationId: string;
  readonly lifecycle: ConversationLifecycle;
  readonly applied: 'immediate' | 'queued';
  readonly model: string;
  readonly effort?: ReasoningEffort;
};

export type ConfigurePort = {
  readonly callerId: string;
  configureDescendant(
    targetId: string,
    requiredAncestor: string,
    patch: { readonly model?: string; readonly effort?: ReasoningEffort | null; readonly hasEffort: boolean },
  ): Promise<ConfigureToolResult>;
};

export async function runConversationConfigure(
  args: ConfigureToolArguments,
  port: ConfigurePort,
): Promise<ConfigureToolResult> {
  return await port.configureDescendant(args.targetId, port.callerId, {
    ...(args.model === undefined ? {} : { model: args.model }),
    ...(args.hasEffort ? { effort: args.effort } : {}),
    hasEffort: args.hasEffort,
  });
}
