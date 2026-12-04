/** Built-in `conversation_spawn` delegation handler (Layer 1 & Layer 3). */
import type { RetentionPolicy } from '../../definitions/profile.js';
import { isValidSkillId } from '../../definitions/skill.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { ConversationRecord } from '../../records/conversation.js';
import { clone, isJsonObject, onlyKeys } from '../../util/json.js';

const SPAWN_ARGUMENT_KEYS = [
  'conversationId',
  'profileId',
  'prompt',
  'retention',
  'remainingDepth',
  'tools',
  'skills',
  'allowAskUser',
] as const;

export const MAX_SPAWN_SKILLS = 64;

export type SpawnArguments = {
  readonly conversationId?: string;
  readonly profileId: string;
  readonly prompt: string;
  readonly retention?: RetentionPolicy;
  readonly remainingDepth?: number;
  readonly tools?: readonly string[];
  readonly skills?: readonly string[];
  readonly allowAskUser?: boolean;
};

export function parseSpawnArguments(value: unknown): SpawnArguments {
  if (!isJsonObject(value)) throw new ServiceError('invalid-arguments');
  // Security boundary: `metadata` is strictly host-owned and NEVER accepted from model `conversation_spawn` arguments!
  onlyKeys(value, SPAWN_ARGUMENT_KEYS, 'invalid-arguments');
  if (typeof value.profileId !== 'string' || value.profileId.trim().length === 0) {
    throw new ServiceError('invalid-arguments');
  }
  if (typeof value.prompt !== 'string' || value.prompt.trim().length === 0) {
    throw new ServiceError('invalid-arguments');
  }
  if (value.conversationId !== undefined && (typeof value.conversationId !== 'string' || value.conversationId.trim().length === 0)) {
    throw new ServiceError('invalid-arguments');
  }
  if (value.retention !== undefined && value.retention !== 'persistent' && value.retention !== 'ephemeral') {
    throw new ServiceError('invalid-arguments');
  }
  if (value.remainingDepth !== undefined && (typeof value.remainingDepth !== 'number' || !Number.isSafeInteger(value.remainingDepth) || value.remainingDepth < 0)) {
    throw new ServiceError('invalid-arguments');
  }
  if (value.tools !== undefined && (!Array.isArray(value.tools) || value.tools.some(t => typeof t !== 'string' || t.length === 0))) {
    throw new ServiceError('invalid-arguments');
  }
  if (value.skills !== undefined) {
    if (
      !Array.isArray(value.skills)
      || value.skills.length > MAX_SPAWN_SKILLS
      || value.skills.some(s => !isValidSkillId(s))
    ) {
      throw new ServiceError('invalid-arguments');
    }
  }
  if (value.allowAskUser !== undefined && typeof value.allowAskUser !== 'boolean') {
    throw new ServiceError('invalid-arguments');
  }
  return {
    ...(value.conversationId === undefined ? {} : { conversationId: value.conversationId.trim() }),
    profileId: value.profileId.trim(),
    prompt: value.prompt,
    ...(value.retention === undefined ? {} : { retention: value.retention as RetentionPolicy }),
    ...(value.remainingDepth === undefined ? {} : { remainingDepth: value.remainingDepth }),
    ...(value.tools === undefined ? {} : { tools: [...(value.tools as string[])] }),
    ...(value.skills === undefined ? {} : { skills: [...(value.skills as string[])] }),
    ...(value.allowAskUser === undefined ? {} : { allowAskUser: value.allowAskUser }),
  };
}

export type SpawnPort = {
  readonly callerId: string;
  readonly turnId: string;
  readonly callRef: string;
  spawnChild(args: SpawnArguments): Promise<{
    readonly conversation: ConversationRecord;
    readonly turnId: string;
  }>;
};

export async function runConversationSpawn(args: SpawnArguments, port: SpawnPort): Promise<Record<string, unknown>> {
  const created = await port.spawnChild(args);
  return {
    conversationId: created.conversation.conversationId,
    parentId: created.conversation.parentId,
    profileId: created.conversation.profileKey,
    depth: created.conversation.depth,
    remainingDepth: created.conversation.remainingDepth,
    retention: created.conversation.retention,
    lifecycle: created.conversation.lifecycle,
    acceptsSend: true,
    turnId: created.turnId,
    ...(created.conversation.metadata === undefined ? {} : { metadata: clone(created.conversation.metadata) }),
  };
}
