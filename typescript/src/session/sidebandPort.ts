/** Conversation-scoped `SidebandPort` wiring with per-conversation in-flight tracking and zero-polling idle notification (Layer 5). */
import { isReasoningEffort, type ReasoningEffort } from '../definitions/configOptions.js';
import { DEFAULT_RECALL_SPINE_MAX_BYTES } from '../definitions/profile.js';
import { ServiceError } from '../errors/serviceError.js';
import type { ProviderProtocol } from '../llm/types.js';
import type { CompactionViewRecord } from '../records/conversation.js';
import { effectiveMaxOutputTokens } from '../runtime/context/request.js';
import type { ConversationTurnDriver } from '../runtime/execution/turnDriver.js';
import type { ModelErrorPolicy } from '../runtime/modelErrorPolicy.js';
import type { AttemptRetryWatchEvent } from '../runtime/modelRetry.js';
import type { SidebandPort } from '../runtime/sideband.js';
import type { Change } from '../storage/journal.js';
import {
  DEFAULT_BINDING_FALLBACK,
  resolveExecutionBindingOrThrow,
  type BindingFallbackPolicy,
} from '../surface/bindingFallback.js';
import type { CommitMutex } from '../surface/concurrency.js';
import type { HostSurfaceSnapshot } from '../surface/snapshot.js';
import type { ConversationRegistry } from './registry.js';

export type SidebandPortContext = {
  readonly sessionId: string;
  readonly bindingFallback: BindingFallbackPolicy;
  readonly modelErrorPolicy?: ModelErrorPolicy;
  readonly protocol: ProviderProtocol;
  readonly sessionSignal: AbortSignal;
  readonly artifactsDir: string;
  readonly commitMutex: CommitMutex;
  readonly registry: ConversationRegistry;
  readonly drivers: ReadonlyMap<string, ConversationTurnDriver>;
  readonly inFlightSidebands: Map<string, string>;
  isClosing(conversationId: string): boolean;
  isSessionClosed?(): boolean;
  getSurface(): HostSurfaceSnapshot;
  resolveCredential(credentialRef: string): string | Promise<string>;
  ensureDriver(conversationId: string): ConversationTurnDriver;
  currentBranchId(): string;
  getBranchRecords(): ReadonlyMap<string, unknown>;
  activeCompactionViewOf(conversationId: string): CompactionViewRecord | null;
  commitInternal(changes: readonly Change[]): number;
  onAttemptRetry?(event: AttemptRetryWatchEvent): void;
  onIdleChange?(): void;
};

/** Wire a conversation-scoped `SidebandPort` for `sideband()`, `probe()`, `compact()`, and `conversation_ask`. */
export function createSidebandPort(
  ctx: SidebandPortContext,
  conversationId: string,
): SidebandPort {
  const conv = ctx.registry.peek(conversationId);
  if (conv === undefined) throw new ServiceError('conversation-not-found', 404, { conversationId });
  const initialSurface = ctx.getSurface();
  const initialProfile = initialSurface.profiles.get(conv.profileKey);
  if (initialProfile === undefined) throw new ServiceError('profile-not-found', 404, { profileId: conv.profileKey });

  return {
    sessionId: ctx.sessionId,
    conversationId,
    protocol: ctx.protocol,
    sessionSignal: ctx.sessionSignal,
    artifactsDir: ctx.artifactsDir,
    streamIdleTimeoutMs: initialProfile.limits.streamIdleTimeoutMs,
    modelRetry: initialProfile.limits.modelRetry,
    ...(ctx.modelErrorPolicy === undefined ? {} : { modelErrorPolicy: ctx.modelErrorPolicy }),
    headroomTokens: initialProfile.context?.headroomTokens,
    getSpineMaxBytes: () => {
      const liveConv = ctx.registry.peek(conversationId) ?? conv;
      const liveProfile = ctx.getSurface().profiles.get(liveConv.profileKey) ?? initialProfile;
      return liveProfile.context?.recall?.spineMaxBytes ?? DEFAULT_RECALL_SPINE_MAX_BYTES;
    },
    getSpineSource: () => ({
      conversationId,
      records: ctx.getBranchRecords(),
    }),
    captureSnapshot: includeDeferredToolCatalog =>
      ctx.ensureDriver(conversationId).captureSidebandSnapshot(includeDeferredToolCatalog),
    resolveModel: (overrideModel, overrideMaxOut, overrideEffort, kind, explicitFlags) => {
      const liveConv = ctx.registry.peek(conversationId) ?? conv;
      const liveSurface = ctx.getSurface();
      const profile = liveSurface.profiles.get(liveConv.profileKey) ?? initialProfile;
      const allowed = new Set<string>(profile.models.allowed ?? [profile.models.default]);
      allowed.add(profile.models.default);
      if (kind === 'compaction' && profile.context?.compaction?.model !== undefined) {
        allowed.add(profile.context.compaction.model);
      }
      let binding;
      let effectiveInheritedBinding = liveConv.activeBinding;
      if (overrideModel !== undefined) {
        if (typeof overrideModel !== 'string' || overrideModel.length === 0) {
          throw new ServiceError('invalid-arguments', 400, { field: 'model' });
        }
        if (!allowed.has(overrideModel)) {
          throw new ServiceError('model-not-allowed', 400, {
            model: overrideModel,
            allowedModels: [...allowed],
          });
        }
        binding = liveSurface.modelCatalog.get(overrideModel);
        if (binding === undefined) throw new ServiceError('invalid-model', 400, { model: overrideModel });
      } else {
        const resolved = resolveExecutionBindingOrThrow({
          surface: liveSurface,
          policy: ctx.bindingFallback ?? DEFAULT_BINDING_FALLBACK,
          sessionId: ctx.sessionId,
          conversationId,
          profileId: liveConv.profileKey,
          currentBinding: liveConv.activeBinding,
        });
        effectiveInheritedBinding = resolved.binding;
        binding = resolved.catalogBinding;
      }
      const modelKey = binding.model;
      const supportedEfforts: readonly ReasoningEffort[] = binding.entry.reasoningEfforts ?? [];

      let maxOut: number;
      let effort: ReasoningEffort | undefined;

      if (kind === 'compaction') {
        if (explicitFlags?.maxOutputTokens === true) {
          if (
            typeof overrideMaxOut !== 'number'
            || !Number.isSafeInteger(overrideMaxOut)
            || overrideMaxOut < 1
            || overrideMaxOut > binding.entry.maxOutputTokens
          ) {
            throw new ServiceError('invalid-sampling', 400, {
              maxOutputTokens: overrideMaxOut,
              limit: binding.entry.maxOutputTokens,
            });
          }
          maxOut = effectiveMaxOutputTokens(binding.entry, overrideMaxOut, binding.provider);
        } else if (overrideMaxOut !== undefined) {
          const clamped = Math.min(overrideMaxOut, binding.entry.maxOutputTokens);
          maxOut = effectiveMaxOutputTokens(binding.entry, clamped, binding.provider);
        } else {
          const defaultCompactionMaxOut = Math.min(
            32_768,
            binding.entry.maxOutputTokens,
            Math.max(1_024, Math.floor(binding.entry.contextTokens / 4)),
          );
          maxOut = effectiveMaxOutputTokens(binding.entry, defaultCompactionMaxOut, binding.provider);
        }

        // Compaction NEVER inherits main conversation's `effort`!
        if (explicitFlags?.effort === true) {
          if (typeof overrideEffort !== 'string') {
            throw new ServiceError('invalid-arguments', 400, { field: 'effort' });
          }
          if (!isReasoningEffort(overrideEffort) || !supportedEfforts.includes(overrideEffort)) {
            throw new ServiceError('effort-not-allowed', 400, {
              model: modelKey,
              effort: overrideEffort,
              supportedEfforts: [...supportedEfforts],
            });
          }
          effort = overrideEffort;
        } else if (overrideEffort !== undefined) {
          if (isReasoningEffort(overrideEffort) && supportedEfforts.includes(overrideEffort)) {
            effort = overrideEffort;
          }
        }
      } else {
        if (overrideMaxOut !== undefined) {
          if (
            typeof overrideMaxOut !== 'number'
            || !Number.isSafeInteger(overrideMaxOut)
            || overrideMaxOut < 1
            || overrideMaxOut > binding.entry.maxOutputTokens
          ) {
            throw new ServiceError('invalid-sampling', 400, {
              maxOutputTokens: overrideMaxOut,
              limit: binding.entry.maxOutputTokens,
            });
          }
        }
        const requestedMaxOut = overrideMaxOut ?? effectiveInheritedBinding.maxOutputTokens;
        maxOut = effectiveMaxOutputTokens(
          binding.entry,
          requestedMaxOut,
          binding.provider,
        );
        if (overrideEffort !== undefined) {
          if (typeof overrideEffort !== 'string') {
            throw new ServiceError('invalid-arguments', 400, { field: 'effort' });
          }
          if (!isReasoningEffort(overrideEffort) || !supportedEfforts.includes(overrideEffort)) {
            throw new ServiceError('effort-not-allowed', 400, {
              model: modelKey,
              effort: overrideEffort,
              supportedEfforts: [...supportedEfforts],
            });
          }
          effort = overrideEffort;
        } else {
          const inheritedEffort = effectiveInheritedBinding.effort ?? undefined;
          if (inheritedEffort !== undefined && supportedEfforts.includes(inheritedEffort)) {
            effort = inheritedEffort;
          }
        }
      }

      return {
        model: binding.model,
        wireModel: binding.entry.wireModelId ?? binding.entry.id,
        provider: binding.provider,
        entry: binding.entry,
        maxOutputTokens: maxOut,
        ...(effort === undefined ? {} : { effort }),
      };
    },
    resolveSecret: async provider => await ctx.resolveCredential(provider.auth.credentialRef),
    runWithCommitLock: fn => ctx.commitMutex.run(fn),
    currentConversation: () => ctx.registry.get(conversationId),
    isClosing: () => ctx.isClosing(conversationId),
    isClosed: () => ctx.registry.peek(conversationId)?.lifecycle === 'closed',
    ...(ctx.isSessionClosed === undefined ? {} : { isSessionClosed: () => ctx.isSessionClosed!() }),
    currentBranchId: () => ctx.currentBranchId(),
    currentCompactionView: () => ctx.activeCompactionViewOf(conversationId),
    commitChanges: changes => ctx.commitInternal(changes),
    onSidebandStart: runId => {
      ctx.inFlightSidebands.set(runId, conversationId);
    },
    onSidebandEnd: runId => {
      ctx.inFlightSidebands.delete(runId);
      ctx.onIdleChange?.();
    },
    ...(ctx.onAttemptRetry === undefined ? {} : { onAttemptRetry: ev => ctx.onAttemptRetry?.(ev) }),
    onCommitted: updatedConv => {
      if (updatedConv !== null) {
        ctx.registry.adoptConversation(updatedConv);
        ctx.drivers.get(conversationId)?.notifyBoundary();
      }
    },
  };
}
