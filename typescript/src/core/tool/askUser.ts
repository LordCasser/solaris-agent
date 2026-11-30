/** Built-in `ask_user` HITL system tool schema, argument validation, and timeout fallback receipts (Layer 5). */
import type { ToolDefinition } from '../../definitions/tool.js';
import { ServiceError } from '../../errors/serviceError.js';
import { isJsonObject } from '../../util/json.js';

export const ASK_USER_TOOL_NAME = 'ask_user';

export type AskUserOption = {
  readonly id: string;
  readonly label: string;
  readonly description?: string;
};

export type AskUserArguments = {
  readonly question: string;
  readonly options?: readonly AskUserOption[];
  readonly multiSelect?: boolean;
  readonly timeoutMs?: number;
  readonly responseSchema?: Record<string, unknown>;
};

const PARAMETERS = {
  type: 'object',
  properties: {
    question: { type: 'string', description: 'Concise question or clarification request for the human user.' },
    options: {
      type: 'array',
      description: 'Optional discrete choices for single-select or multi-select answers.',
      items: {
        type: 'object',
        properties: {
          id: { type: 'string' },
          label: { type: 'string' },
          description: { type: 'string' },
        },
        required: ['id', 'label'],
      },
    },
    multiSelect: { type: 'boolean', description: 'Whether the user may select multiple options.' },
    timeoutMs: { type: 'integer', description: 'Optional bounded timeout override in milliseconds.' },
  },
  required: ['question'],
};

export const ASK_USER_TOOL: ToolDefinition = {
  name: ASK_USER_TOOL_NAME,
  description:
    'Ask the human user a clarifying question or request a decision via the persistent InteractionChannel. '
    + 'Suspends without consuming a tool concurrency slot until the user replies or the bounded timeout expires.',
  parameters: PARAMETERS,
  system: 'ask-user',
  execute: () => {
    throw new ServiceError('internal-error', 500);
  },
  replay: 'unsafe',
  idempotent: false,
};

export function parseAskUserArguments(value: unknown): AskUserArguments {
  if (!isJsonObject(value)) throw new ServiceError('invalid-arguments');
  if (typeof value.question !== 'string' || value.question.trim().length === 0) {
    throw new ServiceError('invalid-arguments');
  }
  let options: AskUserOption[] | undefined;
  if (value.options !== undefined) {
    if (!Array.isArray(value.options) || value.options.length === 0) throw new ServiceError('invalid-arguments');
    const seen = new Set<string>();
    options = [];
    for (const item of value.options) {
      if (!isJsonObject(item) || typeof item.id !== 'string' || item.id === '' || seen.has(item.id)
        || typeof item.label !== 'string' || item.label === '') {
        throw new ServiceError('invalid-arguments');
      }
      if (item.description !== undefined && typeof item.description !== 'string') throw new ServiceError('invalid-arguments');
      seen.add(item.id);
      options.push({
        id: item.id,
        label: item.label,
        ...(item.description === undefined ? {} : { description: item.description }),
      });
    }
  }
  if (value.multiSelect !== undefined && typeof value.multiSelect !== 'boolean') {
    throw new ServiceError('invalid-arguments');
  }
  if (value.timeoutMs !== undefined && (typeof value.timeoutMs !== 'number' || !Number.isSafeInteger(value.timeoutMs) || value.timeoutMs < 1)) {
    throw new ServiceError('invalid-arguments');
  }
  if (value.responseSchema !== undefined && !isJsonObject(value.responseSchema)) {
    throw new ServiceError('invalid-arguments');
  }
  return {
    question: value.question.trim(),
    ...(options === undefined ? {} : { options }),
    ...(value.multiSelect === undefined ? {} : { multiSelect: value.multiSelect }),
    ...(value.timeoutMs === undefined ? {} : { timeoutMs: value.timeoutMs }),
    ...(value.responseSchema === undefined ? {} : { responseSchema: value.responseSchema }),
  };
}

/** Graceful default timeout receipt for `ask_user` so the model can finish without crashing the turn. */
export function askUserTimeoutReceipt(): { content: string; isError: boolean } {
  return {
    content: JSON.stringify({
      status: 'timed_out',
      answered: false,
      message: 'User did not respond within the timeout window. Proceed with conservative defaults or summarize pending assumptions.',
    }),
    isError: false,
  };
}

/** Fail-tool timeout receipt when `onAskTimeout === 'fail_tool'`. */
export function askUserFailTimeoutReceipt(): { content: string; isError: boolean } {
  return {
    content: JSON.stringify({
      error: 'ask_user_timed_out',
      message: 'User did not respond within the timeout window.',
    }),
    isError: true,
  };
}
