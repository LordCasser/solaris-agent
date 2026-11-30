/** Domain tool permission approval gate (`tool_approval`) backed by `InteractionChannel` (Layer 5). */
import type { ApprovalEvaluationContext, ApprovalPolicy, ToolDefinition } from '../../definitions/tool.js';
import { clone, isJsonObject } from '../../util/json.js';

export type EvaluatedApproval =
  | { readonly action: 'allow' }
  | { readonly action: 'deny'; readonly reason: string }
  | { readonly action: 'require_approval'; readonly summary: string; readonly metadata?: Record<string, unknown> };

/** Evaluate effective approval policy (precedence: Tool > Profile > 'never') prior to writing `dispatchStarted: true`. */
export async function evaluateToolApproval(
  tool: ToolDefinition,
  preparedArgs: unknown,
  ctx: ApprovalEvaluationContext,
  profilePolicy?: ApprovalPolicy,
): Promise<EvaluatedApproval> {
  const policy = tool.approvalPolicy ?? profilePolicy;
  if (policy === undefined || policy === 'never') {
    return { action: 'allow' };
  }
  if (policy === 'always') {
    return {
      action: 'require_approval',
      summary: `Approve execution of tool "${tool.name}"`,
    };
  }
  try {
    const decision = await policy(clone(preparedArgs), ctx);
    if (typeof decision === 'boolean') {
      return decision
        ? { action: 'require_approval', summary: `Approve execution of tool "${tool.name}"` }
        : { action: 'allow' };
    }
    if (isJsonObject(decision)) {
      if (decision.status === 'allow') return { action: 'allow' };
      if (decision.status === 'deny') {
        return {
          action: 'deny',
          reason: typeof decision.reason === 'string' && decision.reason.length > 0
            ? decision.reason
            : 'Tool execution denied by approval policy.',
        };
      }
      if (decision.status === 'require_approval') {
        return {
          action: 'require_approval',
          summary: typeof decision.summary === 'string' && decision.summary.length > 0
            ? decision.summary
            : `Approve execution of tool "${tool.name}"`,
          ...(isJsonObject(decision.metadata) ? { metadata: clone(decision.metadata) } : {}),
        };
      }
    }
    // Fail-closed on unexpected return shape.
    return { action: 'deny', reason: 'Approval policy returned an invalid verdict.' };
  } catch (error) {
    return {
      action: 'deny',
      reason: error instanceof Error && error.message
        ? `Approval policy evaluation failed: ${error.message}`
        : 'Approval policy evaluation failed.',
    };
  }
}

export function approvalDeniedReceipt(reason?: string): string {
  return JSON.stringify({
    error: 'approval_denied',
    message: reason && reason.trim().length > 0
      ? `Tool call failed: approval denied (${reason.trim()}).`
      : 'Tool call failed: user denied tool approval.',
  });
}

export function approvalTimeoutReceipt(): string {
  return JSON.stringify({
    error: 'approval_timed_out',
    message: 'Tool call failed: user approval timed out.',
  });
}
