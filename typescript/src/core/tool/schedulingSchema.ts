/** Scheduling fields of the async tool-scheduling experiment (project 2).

    `control` shows one optional scheduling pair at the end of every published
    object schema: `queue_id` (integer `1..N`, N being the conversation's
    queue count) and `force_serial` (boolean). Each description is one line;
    the control tool's own schema is the detailed source.
    {@link projectSchedulingSchema} builds that copy for the outbound request
    only. The frozen definitions stay what every built-in schema identity
    comparison and the deferred face read, so a projected schema and the
    original are never exchanged by name.

    `overlap` adds nothing and removes nothing. Those names belong to the
    host on that tier, so taking them off a call would corrupt business
    input. The projection returns the input list itself, and the split
    returns the provider's original string with `forceSerial: false`.

    {@link splitSchedulingArguments} in `control` takes the pair off one
    call's raw arguments before the host `parse`, the business schema check,
    the current authorization, an MCP dispatch and the `end` output. The
    caller keeps the provider's original string and the extracted choice as
    the declaration facts; this module persists nothing.

    A `control` call that carries neither field keeps its exact string. A
    present field is checked strictly and refused on the existing
    `ArgumentError` path: a queue that is not an integer inside `1..N`, or a
    flag that is not a boolean. The 1 MiB pre-dispatch bound is judged on the
    provider's original bytes, so removing a field can never bring an
    oversized call under it. `overlap` judges that same bound and then keeps
    every byte. */
import { isDeepStrictEqual } from 'node:util';
import type { ToolSchedulingMode } from '../../definitions/interactiveChannel.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { ModelTool } from '../../llm/types.js';
import { isJsonObject } from '../../util/json.js';
import { ArgumentError, oversizedRaw } from './arguments.js';

/** The reserved argument names, in the order the published schema appends them. */
const SCHEDULING_FIELDS = ['queue_id', 'force_serial'] as const;

/** Publish the scheduling fields of one capability tier.

    `overlap` returns `tools` unchanged: the same reference, with no copy and
    no property inspection, so a host root that already declares `queue_id`
    or `force_serial` stays ordinary business schema.

    `control` appends the optional pair to the end of every object schema.
    Each `type: "object"` schema gets `queue_id` (integer `1..limit`, with
    `minimum` and `maximum` for a provider that enforces them) and
    `force_serial` (boolean) after its last declared property. The
    descriptions are exactly `Optional serial queue 1..N.` and
    `Optional serial barrier.`. Everything else is kept: name, description,
    `required`, `additionalProperties`, the other keywords and every nested
    property. Both stay optional. A schema whose root is not an object, or
    whose `properties` is not an object, is returned as it is: there is no
    property list to extend.

    The input is never modified. The `control` result is a new list; an
    unchanged tool is the same object, and a projected one shares its nested
    property definitions with the frozen original.

    A `control` root that already declares either name, in `properties` or in
    `required`, cannot be told apart from this projection: stripping the
    field would take the host's own argument. It is refused with the
    `invalid-channel / reserved-scheduling-field` an enabled channel's
    assembly and refresh already report. A nested property of the same name is
    the host's own and is not a conflict. */
export function projectSchedulingSchema(tools: readonly ModelTool[], limit: number, mode: ToolSchedulingMode = 'control'): readonly ModelTool[] {
  if (mode === 'overlap') return tools;
  return tools.map(tool => {
    const parameters = tool.parameters;
    if (!isJsonObject(parameters) || parameters.type !== 'object') return tool;
    const properties = parameters.properties;
    if (properties !== undefined && !isJsonObject(properties)) return tool;
    if (occupiesSchedulingField(parameters)) {
      throw new ServiceError('invalid-channel', 400, { tool: tool.name, reason: 'reserved-scheduling-field' });
    }
    return {
      ...tool,
      parameters: {
        ...parameters,
        properties: {
          ...properties,
          queue_id: {
            type: 'integer',
            minimum: 1,
            maximum: limit,
            description: `Optional serial queue 1..${limit}.`,
          },
          force_serial: {
            type: 'boolean',
            description: 'Optional serial barrier.',
          },
        },
      },
    };
  });
}

/** Whether one root schema already declares a reserved scheduling field. */
function occupiesSchedulingField(schema: Record<string, unknown>): boolean {
  const properties = schema.properties;
  if (isJsonObject(properties) && SCHEDULING_FIELDS.some(field => Object.hasOwn(properties, field))) return true;
  const required = schema.required;
  return Array.isArray(required) && required.some(field => SCHEDULING_FIELDS.some(name => name === field));
}

/** Take the scheduling fields off one call's raw arguments.

    `overlap` keeps the provider's string after the 1 MiB bound. The names
    belong to the host on that tier, so parsing or removing them would
    corrupt business input. `forceSerial` is false because that tier has no
    barrier field.

    In `control`, returns the business argument string and the model's
    scheduling choice. `limit` is the conversation's queue count: an explicit
    queue is an integer from 1 up to it, and an absent `force_serial` is false.

    Without either field `raw` is the very string that came in, including one
    that is not a JSON object or not JSON at all: those keep the refusals
    `prepare` already gives. With a field present only that member and its
    separating comma leave the text: every other byte stays as the model
    wrote it. The result must read back as exactly the business value, so a
    number the business schema refuses (`1e400`) is still refused, where
    spelling the value again would turn it into a `null` that schema admits.

    A present field with the wrong type, or a queue outside `1..limit`, is
    refused as {@link ArgumentError}, which closes the call as
    `failed / invalid-arguments` with the field and the expected shape. The
    original string is judged against the 1 MiB pre-dispatch bound before
    anything is removed: `tool-arguments-too-large` is the existing code, so a
    caller that keeps its own earlier bound check pairs the call the same way. */
export function splitSchedulingArguments(raw: string, limit: number, mode: ToolSchedulingMode = 'control'): { raw: string; queueId?: number; forceSerial: boolean } {
  if (oversizedRaw(raw)) throw new ServiceError('tool-arguments-too-large');
  if (mode === 'overlap') return { raw, forceSerial: false };
  let value: unknown;
  try {
    value = JSON.parse(raw);
  } catch {
    return { raw, forceSerial: false };
  }
  if (!isJsonObject(value) || !SCHEDULING_FIELDS.some(field => Object.hasOwn(value, field))) return { raw, forceSerial: false };
  let queueId: number | undefined;
  if (Object.hasOwn(value, 'queue_id')) {
    const requested = value.queue_id;
    if (typeof requested !== 'number' || !Number.isInteger(requested) || requested < 1 || requested > limit) {
      throw new ArgumentError(`arguments.queue_id: expected integer 1..${limit}`, '$.queue_id', `integer 1..${limit}`);
    }
    queueId = requested;
  }
  let forceSerial = false;
  if (Object.hasOwn(value, 'force_serial')) {
    const requested = value.force_serial;
    if (typeof requested !== 'boolean') throw new ArgumentError('arguments.force_serial: expected boolean', '$.force_serial', 'boolean');
    forceSerial = requested;
  }
  const { queue_id: _queueId, force_serial: _forceSerial, ...business } = value;
  return { raw: withoutSchedulingMembers(raw, business), ...(queueId === undefined ? {} : { queueId }), forceSerial };
}

/** One top-level member of an object text: its decoded key and its byte range. */
type Member = { key: string; start: number; end: number };

/** The JSON white space a decoder may place between tokens. */
const WHITESPACE: ReadonlySet<string> = new Set([' ', '\t', '\n', '\r']);

function damaged(): ServiceError {
  return new ServiceError('internal-error', 500);
}

/** The first position at or after `at` that is not white space. */
function spaceAfter(text: string, at: number): number {
  while (WHITESPACE.has(text[at])) at += 1;
  return at;
}

/** The position after the string that opens at `at`. */
function stringEnd(text: string, at: number): number {
  for (let cursor = at + 1; cursor < text.length; cursor += 1) {
    if (text[cursor] === '\\') cursor += 1;
    else if (text[cursor] === '"') return cursor + 1;
  }
  throw damaged();
}

/** The position after the value that starts at `at`: a string, a container or a literal. */
function valueEnd(text: string, at: number): number {
  const first = text[at];
  if (first === '"') return stringEnd(text, at);
  if (first !== '{' && first !== '[') {
    let cursor = at;
    while (cursor < text.length && !',}]'.includes(text[cursor]) && !WHITESPACE.has(text[cursor])) cursor += 1;
    return cursor;
  }
  let depth = 0;
  for (let cursor = at; cursor < text.length; cursor += 1) {
    const char = text[cursor];
    if (char === '"') cursor = stringEnd(text, cursor) - 1;
    else if (char === '{' || char === '[') depth += 1;
    else if (char === '}' || char === ']') {
      depth -= 1;
      if (depth === 0) return cursor + 1;
    }
  }
  throw damaged();
}

/** The members of one object text the parser already accepted, and the comma after each one but the last. */
function topLevelMembers(text: string): { members: Member[]; commas: number[] } {
  const members: Member[] = [];
  const commas: number[] = [];
  let at = spaceAfter(text, 0);
  if (text[at] !== '{') throw damaged();
  at = spaceAfter(text, at + 1);
  if (text[at] === '}') return { members, commas };
  for (;;) {
    const start = at;
    if (text[start] !== '"') throw damaged();
    const keyEnd = stringEnd(text, start);
    const key: unknown = JSON.parse(text.slice(start, keyEnd));
    at = spaceAfter(text, keyEnd);
    if (text[at] !== ':' || typeof key !== 'string') throw damaged();
    at = spaceAfter(text, at + 1);
    const end = valueEnd(text, at);
    members.push({ key, start, end });
    at = spaceAfter(text, end);
    if (text[at] === '}') return { members, commas };
    if (text[at] !== ',') throw damaged();
    commas.push(at);
    at = spaceAfter(text, at + 1);
  }
}

/** The provider's text without its scheduling members; every other byte stays.

    A run of removed members takes the comma after it, or the one before it
    when it ends the object, so the remaining members keep their own
    separators. The cut text is read back against the business value: the
    parser already accepted this text, so a disagreement is this scan's fault
    and nothing is handed on. */
function withoutSchedulingMembers(text: string, business: Record<string, unknown>): string {
  const { members, commas } = topLevelMembers(text);
  const removed = members.map(member => SCHEDULING_FIELDS.some(field => field === member.key));
  const cuts: { start: number; end: number }[] = [];
  for (let at = 0; at < members.length;) {
    if (!removed[at]) {
      at += 1;
      continue;
    }
    let last = at;
    while (removed[last + 1] === true) last += 1;
    if (last < commas.length) cuts.push({ start: members[at].start, end: commas[last] + 1 });
    else if (at > 0) cuts.push({ start: commas[at - 1], end: members[last].end });
    else cuts.push({ start: members[at].start, end: members[last].end });
    at = last + 1;
  }
  let kept = '';
  let cursor = 0;
  for (const cut of cuts) {
    kept += text.slice(cursor, cut.start);
    cursor = cut.end;
  }
  kept += text.slice(cursor);
  if (!isDeepStrictEqual(JSON.parse(kept), business)) throw damaged();
  return kept;
}
