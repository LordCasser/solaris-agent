/** Unified schema/argument passthrough for async tool scheduling.

    The unified async scheduler never injects `queue_id` or `force_serial` onto
    business tool schemas and never strips them from model-supplied arguments:
    all parameter names belong 100% to the host or MCP tool definition, while
    mutual exclusion is declared by the host via `serialTools` and system-tool
    identities.

    {@link projectSchedulingSchema} returns `tools` unchanged, and
    {@link splitSchedulingArguments} enforces the 1 MiB pre-dispatch raw
    argument bound before returning the exact raw string untouched. */
import { ServiceError } from '../../errors/serviceError.js';
import type { ModelTool } from '../../llm/types.js';
import { oversizedRaw } from './arguments.js';

/** Return outbound tool schemas untouched (zero business-tool schema tax). */
export function projectSchedulingSchema(tools: readonly ModelTool[]): readonly ModelTool[] {
  return tools;
}

/** Validate the 1 MiB raw argument bound and preserve the provider's exact argument bytes. */
export function splitSchedulingArguments(raw: string): { raw: string; queueId?: undefined; forceSerial: false } {
  if (oversizedRaw(raw)) throw new ServiceError('tool-arguments-too-large');
  return { raw, forceSerial: false };
}
