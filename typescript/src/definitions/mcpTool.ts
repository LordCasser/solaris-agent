/** Public MCP tool source: a declared launch command and its converted tool face.

    `defineMcpTools` only freezes the declaration (lazy — nothing connects).
    The host connects before assembly with `source.connect()`, which handshakes
    and lists tools through [core/tool/mcp](../core/tool/mcp.ts) and stores that
    connection on the source. Assembly stays synchronous and only converts the
    already listed tools into the same `ToolDefinition` shape a local
    `defineTool` produces, so the execution fact path is shared unchanged.
    This module is importable without the optional SDK.

    `submitterAttestations` is an optional map from the remote tool's own name
    to a host signing policy. It freezes here, with the declaration. `tools/list`
    cannot choose the audience or the signer. A name that is absent keeps the
    original `tools/call` wire. A name that is present refuses to call out
    unless the dispatch context carries one trusted submitter and a live
    {@link recheckMcpDispatch} gate. */
import { ServiceError } from '../errors/serviceError.js';
import { connect as connectSource, recheckMcpDispatch } from '../core/tool/mcp.js';
import type { McpConnection, McpToolListing } from '../core/tool/mcp.js';
import { mcpRuntime } from '../core/tool/mcp.js';
import { clone, isJsonObject, onlyKeys } from '../util/json.js';
import { defineTool } from './tool.js';
import type { ToolContext, ToolDefinition } from './tool.js';

/** 0.1.0 JSON schema subset accepted for a converted tool's `parameters`. */
const SUBSET = ['type', 'required', 'properties', 'items', 'enum'];

/** Fields one host attestation policy may declare. Anything else is `invalid-tool`. */
const ATTESTATION_KEYS = ['audience', 'sign', 'projectResult'];

/** Claims handed to `sign`. `tool` is the remote MCP name; `arguments` is a copy. */
export type McpSubmitterClaims = {
  audience: string;
  tool: string;
  sessionId: string;
  requestId: string;
  callRef: string;
  submitter: { namespace: string; id: string };
  arguments: Record<string, unknown>;
};

/** Host policy for one remote MCP tool name.

    `audience` is fixed at declaration. `sign` returns the host's own
    short-lived non-empty proof; this SDK does not choose an algorithm or
    hold a key. `projectResult` rewrites the success text before evidence. */
export type McpSubmitterAttestation = {
  audience: string;
  sign(claims: McpSubmitterClaims): string;
  projectResult(text: string): string;
};

/** The same two-field shape `Submitter` admits. Extra own keys are not a submitter. */
type BoundSubmitter = { namespace: string; id: string };

/** Identity a protected call will bind. Optional on the current tool context. */
type BoundDispatch = {
  sessionId: string;
  requestId: string;
  callRef: string;
  submitter: BoundSubmitter;
};

/** Policies frozen with the source. Absent names stay on the original wire. */
const attestationsOf = new WeakMap<McpToolSource, ReadonlyMap<string, McpSubmitterAttestation>>();

/** One declared MCP server: launch command, extra env, name prefix.

    The declaration fields stay fixed. The connection lifecycle belongs to
    this source: `connect` stores the live session and the tools it listed;
    refresh replaces that stored connection only after the new face validates.
    Assembly reads the stored connection and does not connect. */
export class McpToolSource {
  readonly command: readonly string[];
  readonly env: Readonly<Record<string, string>> | null;
  readonly namePrefix: string;
  #connection: McpConnection | null = null;

  constructor(command: readonly string[], env: Readonly<Record<string, string>> | null, namePrefix: string) {
    this.command = command;
    this.env = env;
    this.namePrefix = namePrefix;
  }

  /** The stored connection, or null until `connect` succeeds. */
  get connection(): McpConnection | null {
    return this.#connection;
  }

  /** Tools listed by the stored connection, or null if unconnected. */
  get tools(): readonly McpToolListing[] | null {
    return this.#connection?.tools ?? null;
  }

  /** Handshake, list tools, and store the connection on this source.

      A repeated call is idempotent: while a connection is already stored it
      returns that same object and does not open another process, including
      after the connection has been closed. Reconnect and re-list belong to
      `AgentServer.refreshMcpTools`, which replaces the stored connection
      only after the new face validates. Failure stays in the
      `invalid-channel` family (or `unsupported-capability` when the optional
      dependency is missing) and stores nothing. */
  async connect(): Promise<McpConnection> {
    if (this.#connection !== null) return this.#connection;
    const connection = await connectSource(this);
    this.#store(connection);
    return connection;
  }

  /** Remember a connection this source now owns.

      `connect` calls this only after handshake and listing succeed. Refresh
      calls it only after the candidate registration face validates, so a
      failed refresh leaves the previous connection. */
  store(connection: McpConnection): void {
    this.#store(connection);
  }

  #store(connection: McpConnection): void {
    this.#connection = connection;
  }
}

/** Validate and freeze one MCP tool source declaration.

    The declaration is lazy: nothing starts or connects here. The optional
    SDK must already be resolvable, so a host missing the peer gets one
    explicit error instead of an assembly-time surprise. Shape errors follow
    the local `defineTool` refusal (`invalid-tool`). Attestation policies
    freeze in the same step; later mutation of the input object is ignored,
    and `tools/list` is not consulted. */
export function defineMcpTools(input: {
  command: readonly string[];
  env?: Record<string, string>;
  namePrefix?: string;
  submitterAttestations?: Readonly<Record<string, McpSubmitterAttestation>>;
}): McpToolSource {
  mcpRuntime.requireMcp();
  const command = input.command;
  if (!Array.isArray(command) || command.length === 0 || command.some(part => typeof part !== 'string' || part.length === 0)) {
    throw new ServiceError('invalid-tool');
  }
  const env = input.env;
  if (env !== undefined && (!isJsonObject(env) || Object.entries(env).some(([key, value]) => typeof key !== 'string' || typeof value !== 'string'))) {
    throw new ServiceError('invalid-tool');
  }
  const namePrefix = input.namePrefix ?? 'mcp_';
  if (typeof namePrefix !== 'string') throw new ServiceError('invalid-tool');
  const source = new McpToolSource([...command], env !== undefined && Object.keys(env).length > 0 ? { ...env } : null, namePrefix);
  attestationsOf.set(source, freezeAttestations(input.submitterAttestations));
  return source;
}

/** Copy one policy map. Callbacks stay the host's functions; the audience string does not. */
function freezeAttestations(value: Readonly<Record<string, McpSubmitterAttestation>> | undefined): ReadonlyMap<string, McpSubmitterAttestation> {
  if (value === undefined) return new Map();
  if (!isJsonObject(value)) throw new ServiceError('invalid-tool');
  const frozen = new Map<string, McpSubmitterAttestation>();
  for (const [name, policy] of Object.entries(value)) {
    if (name.length === 0 || !isJsonObject(policy)) throw new ServiceError('invalid-tool');
    onlyKeys(policy, ATTESTATION_KEYS, 'invalid-tool');
    const audience = policy.audience;
    if (typeof audience !== 'string' || audience.length === 0) throw new ServiceError('invalid-tool');
    if (typeof policy.sign !== 'function' || typeof policy.projectResult !== 'function') throw new ServiceError('invalid-tool');
    frozen.set(name, {
      audience,
      sign: policy.sign as McpSubmitterAttestation['sign'],
      projectResult: policy.projectResult as McpSubmitterAttestation['projectResult'],
    });
  }
  return frozen;
}

/** Walk one schema depth; record every keyword outside the 0.1.0 subset. */
function checkSubset(schema: unknown, problems: string[], path: string): void {
  if (!isJsonObject(schema)) {
    problems.push(path);
    return;
  }
  for (const keyword of Object.keys(schema)) {
    if (!SUBSET.includes(keyword)) problems.push(`${path}.${keyword}`);
  }
  const declared = schema.type;
  if (declared !== undefined && typeof declared !== 'string') problems.push(`${path}.type`);
  const required = schema.required;
  if (required !== undefined && (!Array.isArray(required) || required.some(key => typeof key !== 'string'))) {
    problems.push(`${path}.required`);
  }
  const properties = schema.properties;
  if (properties !== undefined) {
    if (!isJsonObject(properties)) problems.push(`${path}.properties`);
    else {
      for (const [key, sub] of Object.entries(properties)) checkSubset(sub, problems, `${path}.properties.${key}`);
    }
  }
  if (schema.items !== undefined) checkSubset(schema.items, problems, `${path}.items`);
  if (schema.enum !== undefined && !Array.isArray(schema.enum)) problems.push(`${path}.enum`);
}

/** The converted `parameters`: 0.1.0 subset of the MCP inputSchema.

    A missing inputSchema is the minimal object schema. A superset keyword
    anywhere in the schema refuses the conversion in the `invalid-channel`
    family with the offending field paths, never a guessed partial mapping.
    A present schema whose root `type` is not `"object"` is the same refusal,
    so `defineTool`'s `invalid-tool` does not leak out of conversion. */
function parametersOf(tool: McpToolListing, name: string): Record<string, unknown> {
  const schema = tool.inputSchema;
  if (schema === undefined) return { type: 'object' };
  const problems: string[] = [];
  checkSubset(schema, problems, '$');
  if (problems.length > 0) {
    throw new ServiceError('invalid-channel', 400, { tool: name, unsupported: problems });
  }
  if (!isJsonObject(schema)) {
    throw new ServiceError('invalid-channel', 400, { tool: name, unsupported: ['$'] });
  }
  if (schema.type !== 'object') {
    throw new ServiceError('invalid-channel', 400, { tool: name, unsupported: ['$.type'] });
  }
  return clone(schema);
}

/** Text content items joined with newlines; an MCP error or non-text item fails the call.

    A missing or empty content list is an empty result, matching the Python
    client. A non-list content value, or any item that is not text, is
    `invalid-tool-result`. An MCP `isError` fails before the content is read. */
function textResult(result: unknown): string {
  if (!isJsonObject(result)) throw new ServiceError('invalid-tool-result');
  if (result.isError === true) throw new ServiceError('tool-failed');
  const content = result.content;
  if (content === undefined || content === null) return '';
  if (!Array.isArray(content)) throw new ServiceError('invalid-tool-result');
  const texts: string[] = [];
  for (const item of content) {
    if (!isJsonObject(item) || item.type !== 'text' || typeof item.text !== 'string') {
      throw new ServiceError('invalid-tool-result');
    }
    texts.push(item.text);
  }
  return texts.join('\n');
}

/** The tool's execute callback: one `callTool` on the connection it was converted from.

    A frozen policy for this remote name switches to the attested path. The
    policy is read from the source at call time, so a refresh of the same
    declaration keeps it, and a listing cannot add one. */
function executeOf(connection: McpConnection, source: McpToolSource, mcpName: string): ToolDefinition['execute'] {
  return async (args, context) => {
    const policy = attestationsOf.get(source)?.get(mcpName);
    if (policy === undefined) {
      const result = await connection.client.callTool({
        name: mcpName,
        ...(isJsonObject(args) ? { arguments: args } : {}),
      });
      return textResult(result);
    }
    return attestedText(connection, policy, mcpName, args, context);
  };
}

/** One protected call: bind, sign a copy, recheck, then send, then project.

    Failures before `tools/call` throw and do not touch the wire. The proof
    is not copied out of `arguments` or the tool listing. `sign` receives an
    independent claims object, so mutating it cannot change `prepared`. */
async function attestedText(
  connection: McpConnection,
  policy: McpSubmitterAttestation,
  mcpName: string,
  args: unknown,
  context: ToolContext,
): Promise<string> {
  const identity = dispatchIdentity(context);
  if (identity === undefined) throw new ServiceError('submitter-required');
  const claims = claimsSnapshot(policy.audience, mcpName, identity, args);
  if (claims === undefined) throw attestationFailed();
  const attestation = signatureOf(policy, claims);
  requireDispatch(context);
  const result = await sendAttested(connection, mcpName, args, attestation);
  return projectText(policy, textResult(result));
}

/** The optional submitter and session id on the current tool context.

    Both are absent until dispatch binds one trusted followUp. A present
    submitter must be exactly `{namespace, id}` of non-empty strings — the
    shape `Submitter` admits — or this call is still unbound. */
function dispatchIdentity(context: ToolContext): BoundDispatch | undefined {
  if (typeof context.sessionId !== 'string' || context.sessionId.length === 0) return undefined;
  if (context.requestId.length === 0 || context.callRef.length === 0) return undefined;
  const submitter = submitterOf(context.submitter);
  if (submitter === undefined) return undefined;
  return { sessionId: context.sessionId, requestId: context.requestId, callRef: context.callRef, submitter };
}

/** Copy the two identity strings, or refuse a shape this admission would not store. */
function submitterOf(value: unknown): BoundSubmitter | undefined {
  if (!isJsonObject(value)) return undefined;
  const keys = Object.keys(value);
  if (keys.length !== 2 || !keys.includes('namespace') || !keys.includes('id')) return undefined;
  if (typeof value.namespace !== 'string' || value.namespace === '') return undefined;
  if (typeof value.id !== 'string' || value.id === '') return undefined;
  return { namespace: value.namespace, id: value.id };
}

/** Independent claims. `undefined` means the prepared value cannot be signed. */
function claimsSnapshot(audience: string, tool: string, identity: BoundDispatch, args: unknown): McpSubmitterClaims | undefined {
  if (!isJsonObject(args)) return undefined;
  let argumentsCopy: Record<string, unknown>;
  try {
    argumentsCopy = clone(args);
  } catch {
    return undefined;
  }
  return {
    audience,
    tool,
    sessionId: identity.sessionId,
    requestId: identity.requestId,
    callRef: identity.callRef,
    submitter: { namespace: identity.submitter.namespace, id: identity.submitter.id },
    arguments: argumentsCopy,
  };
}

/** Host signature, or a clean failure. The thrown signer error is not attached. */
function signatureOf(policy: McpSubmitterAttestation, claims: McpSubmitterClaims): string {
  let signed: unknown;
  try {
    signed = policy.sign(claims);
  } catch {
    throw attestationFailed();
  }
  if (typeof signed !== 'string' || signed.length === 0) throw attestationFailed();
  return signed;
}

/** The live gate, called immediately after a signature exists and before send.

    Missing, throwing, or any result other than `true` is fail-closed. The
    gate's own error is not echoed. */
function requireDispatch(context: ToolContext): void {
  const gate = (context as ToolContext & Record<symbol, unknown>)[recheckMcpDispatch];
  if (typeof gate !== 'function') throw attestationFailed();
  let open: unknown;
  try {
    open = gate();
  } catch {
    throw attestationFailed();
  }
  if (open !== true) throw attestationFailed();
}

/** Send the original prepared arguments plus the proof. No unproved fallback.

    A missing attested client is our own guard and stays outside the catch.
    MCP, client, and transport rejections become a fixed `tool-failed`: the
    remote JSON-RPC text can repeat a token or actor, and `failCall` would
    otherwise persist `Error.message`. A `ServiceError` we already classified
    is the only rejection that keeps its code. */
async function sendAttested(connection: McpConnection, mcpName: string, args: unknown, attestation: string): Promise<unknown> {
  const send = connection.client.callToolWithSubmitterAttestation;
  if (typeof send !== 'function') throw attestationFailed();
  try {
    return await send.call(connection.client, {
      name: mcpName,
      attestation,
      ...(isJsonObject(args) ? { arguments: args } : {}),
    });
  } catch (error) {
    if (error instanceof ServiceError) throw error;
    throw new ServiceError('tool-failed');
  }
}

/** Host whitelist of one success text. A bad projection carries neither text nor cause. */
function projectText(policy: McpSubmitterAttestation, text: string): string {
  let projected: unknown;
  try {
    projected = policy.projectResult(text);
  } catch {
    throw new ServiceError('invalid-tool-result');
  }
  if (typeof projected !== 'string') throw new ServiceError('invalid-tool-result');
  return projected;
}

/** Signing or eligibility failed. No identity, proof, or signer text is attached. */
function attestationFailed(): ServiceError {
  return new ServiceError('submitter-attestation-failed');
}

/** Convert one connection's listed tools into registered definitions.

    Names gain the declared prefix. Reserved names and registration conflicts
    keep their existing local refusals. A listed tool with no name refuses
    with that prefix and `mcp-tool-without-name`; `serverId` stays on the
    `sources` identity only. `sources` carries the stable
    `mcp:<launch command>:<tool name>` identity — identical across refreshes
    of the same declaration — and `replay` is `unsafe`. `parse` stays unset.
    String results pass through `toModel` as text, matching the joined MCP
    content the model should see. */
export function convertFace(connection: McpConnection, source: McpToolSource): ToolDefinition[] {
  const face: ToolDefinition[] = [];
  for (const tool of connection.tools) {
    const mcpName = tool.name;
    if (typeof mcpName !== 'string' || mcpName.length === 0) {
      throw new ServiceError('invalid-channel', 400, {
        toolSource: source.namePrefix,
        reason: 'mcp-tool-without-name',
      });
    }
    const name = `${source.namePrefix}${mcpName}`;
    const description = tool.description;
    if (typeof description !== 'string' || description.length === 0) {
      throw new ServiceError('invalid-channel', 400, { tool: name, reason: 'mcp-tool-without-description' });
    }
    face.push(defineTool({
      name,
      description,
      parameters: parametersOf(tool, name),
      execute: executeOf(connection, source, mcpName),
      toModel: value => typeof value === 'string' ? value : JSON.stringify(value),
      sources: [`mcp:${connection.serverId}:${mcpName}`],
      replay: 'unsafe',
    }));
  }
  return face;
}
