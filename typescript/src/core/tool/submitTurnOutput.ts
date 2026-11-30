/** Built-in `submit_turn_output` completion-gate tool and in-place validation feedback (Layer 1). */
import type { CompletionPolicy, TurnValidationContext, ValidationVerdict } from '../../definitions/profile.js';
import type { ToolDefinition } from '../../definitions/tool.js';
import { ServiceError } from '../../errors/serviceError.js';
import { canPersist, clone, isJsonObject } from '../../util/json.js';
import { createToolWatchdog } from '../execution/quotas.js';
import { argumentViolation, type Schema } from './schema.js';

export const SUBMIT_TURN_OUTPUT_NAME = 'submit_turn_output';

/** Build the co-located `submit_turn_output` tool definition for `strict` or `collaborative` modes. */
export function buildSubmitTurnOutputTool(policy: Extract<CompletionPolicy, { mode: 'strict' | 'collaborative' }>): ToolDefinition {
  return {
    name: SUBMIT_TURN_OUTPUT_NAME,
    description:
      'Submit the structured final output for the current turn. Must be called alone in its own tool batch '
      + 'with arguments matching the declared JSON Schema. If validation rejects the candidate, revise and resubmit.',
    parameters: clone(policy.outputSchema),
    system: 'submit-output',
    execute: () => {
      throw new ServiceError('internal-error', 500);
    },
    replay: 'unsafe',
    idempotent: false,
  };
}

export type TurnOutputEvaluation =
  | { readonly accepted: true; readonly output: unknown; readonly receiptContent: string }
  | { readonly accepted: false; readonly code: string; readonly feedback: string; readonly receiptContent: string };

function normalizeVerdict(verdict: unknown, candidate: unknown): TurnOutputEvaluation {
  if (!isJsonObject(verdict)) {
    return {
      accepted: false,
      code: 'validation-callback-failed',
      feedback: 'Host validation callback returned a malformed verdict.',
      receiptContent: JSON.stringify({
        accepted: false,
        code: 'validation-callback-failed',
        feedback: 'Host validation callback returned a malformed verdict.',
      }),
    };
  }
  const passed = verdict.accepted === true || verdict.ok === true;
  if (passed) {
    const output = 'normalizedOutput' in verdict && verdict.normalizedOutput !== undefined
      ? verdict.normalizedOutput
      : candidate;
    if (!canPersist(output)) {
      return {
        accepted: false,
        code: 'invalid-normalized-output',
        feedback: 'Normalized output is not persistable JSON.',
        receiptContent: JSON.stringify({
          accepted: false,
          code: 'invalid-normalized-output',
          feedback: 'Normalized output is not persistable JSON.',
        }),
      };
    }
    const clean = clone(output);
    return {
      accepted: true,
      output: clean,
      receiptContent: JSON.stringify({ accepted: true }),
    };
  }
  const feedback = typeof verdict.feedback === 'string' && verdict.feedback.trim().length > 0
    ? verdict.feedback.trim()
    : 'Structured output failed host validation.';
  const code = typeof verdict.code === 'string' && verdict.code.length > 0
    ? verdict.code
    : 'validation-rejected';
  return {
    accepted: false,
    code,
    feedback,
    receiptContent: JSON.stringify({ accepted: false, code, feedback }),
  };
}

/** Validate a `submit_turn_output` candidate against `outputSchema` and optional host `validate(candidate, ctx)`.
 *
 *  Host exceptions and timeouts are isolated into structured rejection feedback so
 *  the turn writes an in-place `isError: true` tool receipt without deleting the
 *  sampled assistant message (100% Prefix KV Cache preservation). */
export async function evaluateTurnOutput(params: {
  readonly policy: Extract<CompletionPolicy, { mode: 'strict' | 'collaborative' }>;
  readonly rawArguments: string;
  readonly ctx: Omit<TurnValidationContext, 'signal'>;
  readonly parentSignal: AbortSignal;
  readonly timeoutMs?: number;
}): Promise<TurnOutputEvaluation> {
  const { policy, rawArguments, ctx, parentSignal, timeoutMs } = params;
  let parsed: unknown;
  try {
    parsed = JSON.parse(rawArguments);
  } catch {
    const feedback = 'Invalid JSON arguments for submit_turn_output.';
    return {
      accepted: false,
      code: 'invalid-arguments',
      feedback,
      receiptContent: JSON.stringify({ accepted: false, code: 'invalid-arguments', feedback }),
    };
  }

  const violation = argumentViolation(policy.outputSchema as Schema, parsed, 'output', '$');
  if (violation !== null) {
    const feedback = `Schema validation failed at ${violation.field}: ${violation.message}`;
    return {
      accepted: false,
      code: 'schema-validation-failed',
      feedback,
      receiptContent: JSON.stringify({
        accepted: false,
        code: 'schema-validation-failed',
        field: violation.field,
        expected: violation.expected,
        feedback,
      }),
    };
  }

  if (policy.validate === undefined) {
    return {
      accepted: true,
      output: clone(parsed),
      receiptContent: JSON.stringify({ accepted: true }),
    };
  }

  const watchdog = createToolWatchdog(timeoutMs, parentSignal);
  try {
    const candidate = clone(parsed);
    const verdictPromise = Promise.resolve(policy.validate(candidate, { ...ctx, signal: watchdog.signal }));
    const aborted = new Promise<never>((_, reject) => {
      if (watchdog.signal.aborted) {
        reject(watchdog.signal.reason ?? new ServiceError('cancelled'));
        return;
      }
      watchdog.signal.addEventListener('abort', () => {
        reject(watchdog.signal.reason ?? new ServiceError('cancelled'));
      }, { once: true });
    });
    const verdict = await Promise.race([verdictPromise, aborted]) as ValidationVerdict;
    return normalizeVerdict(verdict, candidate);
  } catch (error) {
    if (parentSignal.aborted) throw new ServiceError('cancelled');
    const code = watchdog.timedOut() ? 'validation-timeout' : 'validation-callback-failed';
    const feedback = watchdog.timedOut()
      ? 'Validation callback timed out.'
      : error instanceof Error && error.message
        ? `Validation callback failed: ${error.message}`
        : 'Validation callback threw an unexpected error.';
    return {
      accepted: false,
      code,
      feedback,
      receiptContent: JSON.stringify({ accepted: false, code, feedback }),
    };
  } finally {
    watchdog.dispose();
  }
}
