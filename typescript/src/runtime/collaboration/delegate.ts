/** Built-in `conversation_delegate` formal delegation tool (`1 delegation = 1 dedicated Turn`, Schema v7). */
import { ServiceError } from '../../errors/serviceError.js';
import { canPersist, isJsonObject, onlyKeys } from '../../util/json.js';

const DELEGATE_ARGUMENT_KEYS = ['targetId', 'prompt', 'artifactRefs'] as const;

export type DelegateArguments = {
  readonly targetId: string;
  readonly prompt: string;
  readonly artifactRefs?: readonly string[];
};

export function parseDelegateArguments(value: unknown): DelegateArguments {
  if (!isJsonObject(value)) throw new ServiceError('invalid-arguments', 400);
  onlyKeys(value, DELEGATE_ARGUMENT_KEYS, 'invalid-arguments');
  if (typeof value.targetId !== 'string' || value.targetId.trim().length === 0) {
    throw new ServiceError('invalid-arguments', 400, { field: 'targetId' });
  }
  if (typeof value.prompt !== 'string' || value.prompt.trim().length === 0 || !canPersist(value.prompt)) {
    throw new ServiceError('invalid-arguments', 400, { field: 'prompt' });
  }
  let artifactRefs: string[] | undefined;
  if (value.artifactRefs !== undefined) {
    if (!Array.isArray(value.artifactRefs)) {
      throw new ServiceError('invalid-arguments', 400, { field: 'artifactRefs' });
    }
    for (const rawRef of value.artifactRefs) {
      if (typeof rawRef !== 'string' || !canPersist(rawRef)) {
        throw new ServiceError('invalid-arguments', 400, { field: 'artifactRefs' });
      }
    }
    if (value.artifactRefs.length > 0) {
      artifactRefs = [...(value.artifactRefs as string[])];
    }
  }
  return {
    targetId: value.targetId,
    prompt: value.prompt,
    ...(artifactRefs === undefined ? {} : { artifactRefs }),
  };
}

export type DelegateResult = {
  readonly delegationRef: string;
  readonly targetConversationId: string;
  readonly status: 'running' | 'queued';
  readonly turnId?: string;
};

export type DelegatePort = {
  readonly callerId: string;
  readonly turnId: string;
  readonly callRef: string;
  delegateTask(args: DelegateArguments): Promise<DelegateResult>;
};

export async function runConversationDelegate(
  args: DelegateArguments,
  port: DelegatePort,
): Promise<Record<string, unknown>> {
  const result = await port.delegateTask(args);
  return {
    delegationRef: result.delegationRef,
    targetConversationId: result.targetConversationId,
    status: result.status,
    ...(result.turnId === undefined ? {} : { turnId: result.turnId }),
  };
}
