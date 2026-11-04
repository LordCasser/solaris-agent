export type Json = null | boolean | number | string | Json[] | { [key: string]: Json };
export type Principal = { namespace: string; id: string; scope: string };
export type ModelRef = string;
export type UsageField = 'input' | 'output' | 'cacheRead' | 'cacheWrite' | 'reasoning';
export type Usage = { input?: number; output?: number; cacheRead?: number; cacheWrite?: number; reasoning?: number };
export type Provider = {
  id: string;
  type: 'chat-completions';
  baseUrl: string;
  auth: { scheme: 'bearer' | 'x-api-key'; credentialRef: string };
  models: { id: string; wireModelId?: string; contextTokens: number; maxOutputTokens: number }[];
  outputLimitField?: 'max_completion_tokens' | 'max_tokens';
};
export type ConfigurationRange = { min:number; max:number };
export type ChannelConfiguration = {
  conversations?:Record<string,{
    instructions?:Record<string,{label?:string;value:string}>;
    model?:string[]; maxOutputTokens?:ConfigurationRange; tools?:string[];
  }>;
  limits?:Partial<Record<'timeoutMs'|'maxModelCalls'|'maxToolCalls'|'maxTransitions',ConfigurationRange>>;
  delegation?:{maxGeneration?:ConfigurationRange;maxChildren?:ConfigurationRange;targets?:string[]};
  knowledge?:{directory:string;ids?:string[]};
};
export type ConfigurationValues = {
  conversations?:Record<string,{instructions?:string;model?:string;maxOutputTokens?:number;tools?:string[]}>;
  limits?:Partial<Record<'timeoutMs'|'maxModelCalls'|'maxToolCalls'|'maxTransitions',number>>;
  delegation?:{maxGeneration?:number;maxChildren?:number;targets?:string[]};
  knowledge?:string[];
};
export type ConfigurationOptions = Omit<ChannelConfiguration,'conversations'|'knowledge'> & {
  conversations?:Record<string,Omit<NonNullable<ChannelConfiguration['conversations']>[string],'instructions'> & {instructions?:Record<string,{label:string}>}>;
  knowledge?:string[];
};
export type ConfigurationView = {sessionId:string;commitSeq:number;branchId?:string;options:ConfigurationOptions;values:ConfigurationValues};
export type GenerationConfig<I extends Json = Json, O extends Json = Json> = {
  name: string;
  version: string;
  instructions?: string;
  knowledge?: { source: string; text: string }[];
  configuration?:ChannelConfiguration;
  generate: { model: ModelRef; instructions: string; sampling: { maxOutputTokens: number }; context?:{headroomTokens?:number;keepRecentTokens?:number} };
  limits?: { timeoutMs?: number; requestTimeoutMs?: number; maxAttempts?: number; headroomTokens?: number };
  parseInput?: (content: unknown) => I;
  renderInput?: (input: I) => string;
  readOutput: (text: string, input: I) => O;
};
export type GenerationChannel<I extends Json = Json, O extends Json = Json> = GenerationConfig<I, O> & { kind: 'generation' };
export type ConversationConfig = GenerationConfig['generate'] & { tools?: readonly string[]; end?: { [key: string]: Json } };
export type DelegationConfig = { targets:Record<string,ConversationConfig>; maxGeneration:number; maxChildren:number };
export type ToolFactValue = { value:Json } | { ref:{callRef:string;field:'arguments'|'evidence';bytes:number;sha256:string} };
export type ToolFact = { investigationRef?:string; conversationId:string; submissionId:string; callRef:string; name:string; arguments?:ToolFactValue;
  outcome:'succeeded'|'failed'|'not-executed'|'cancelled'|'unknown'; code?:string; details?:{[key:string]:Json}; evidence?:ToolFactValue; isError?:boolean; commitSeq:number };
export type ToolFactScope={investigationRef:string;conversationId?:never}|{conversationId:string;investigationRef?:never};
export type ToolFactsOptions={untilCommit?:number;cursor?:string;limit?:number;maxBytes?:number};
export type ToolFactsQuery = ToolFactScope & {requestId:string} & ToolFactsOptions;
export type ToolFactsPage = { items:ToolFact[]; untilCommit:number; cursor?:string };
export type ToolFactValueQuery = ToolFactScope & {requestId:string;untilCommit?:number;callRef:string;field:'arguments'|'evidence';offset:number;maxBytes:number};
export type ToolFactValuePage = { text:string; nextOffset:number; done:boolean; bytes:number; sha256:string };
export type WorkflowRequest = {status:'working';ref:string}|{status:'completed';ref:string;text:string};
export type WorkflowInvestigation = {status:'working';ref:string}|{status:'completed';ref:string;callRef:string;candidate:ToolFactValue};
export type WorkflowCall = WorkflowRequest | WorkflowInvestigation;
export type WorkflowContext<I extends Json = Json, C extends Json = Json> = {
  readonly input: I; readonly deadlineAt: number; readonly signal: AbortSignal;
  request(key: string, configurationKey: string, material: string): Promise<WorkflowRequest>;
  investigate(key: string, configurationKey: string, material: string, deadlineAt?: number): Promise<WorkflowInvestigation>;
  toolFacts(args:ToolFactScope & ToolFactsOptions):Promise<ToolFactsPage>;
  readToolValue(args:ToolFactScope & Omit<ToolFactsOptions,'cursor'|'limit'> & {callRef:string;field:'arguments'|'evidence';offset:number;maxBytes:number}):Promise<ToolFactValuePage>;
  save(checkpoint: C): Promise<void>;
  finish(candidate: string): Promise<void>;
};
export type WorkflowConfig<I extends Json = Json, O extends Json = Json, C extends Json = Json> = {
  name: string; version: string; instructions?: string; knowledge?: { source: string; text: string }[];
  configuration?:ChannelConfiguration;
  tools?: readonly string[];
  delegation?: DelegationConfig;
  limits?: GenerationConfig['limits'] & { maxTransitions?: number; maxModelCalls?: number; maxToolCalls?: number; maxToolAttempts?: number; toolTimeoutMs?: number };
  parseInput?: (content: unknown) => I;
  readOutput: (text: string, input: I) => O;
  execute: {
    configurations?: Record<string, ConversationConfig>;
    initial(input: I): C;
    advance(checkpoint: C, context: WorkflowContext<I,C>): Promise<void> | void;
    progress?(checkpoint: C): Json;
  };
};
export type WorkflowChannel<I extends Json = Json, O extends Json = Json, C extends Json = Json> = WorkflowConfig<I,O,C> & { kind: 'workflow' };
export type LoopContext<I extends Json = Json, C extends Json = Json> = WorkflowContext<I,C> & { readonly scheduledAt: number };
export type LoopConfig<I extends Json = Json, O extends Json = Json, C extends Json = Json> = Omit<WorkflowConfig<I,O,C>, 'execute'> & {
  intervalMs: number;
  execute: Omit<WorkflowConfig<I,O,C>['execute'], 'advance'> & { advance(checkpoint: C, context: LoopContext<I,C>): Promise<void> | void };
};
export type LoopChannel<I extends Json = Json, O extends Json = Json, C extends Json = Json> = LoopConfig<I,O,C> & { kind: 'loop' };
export type InteractiveConfig = {
  name:string; version:string; instructions?:string; knowledge?:{source:string;text:string}[];
  configuration?:ChannelConfiguration;
  tools?:readonly string[]; conversation:ConversationConfig;
  delegation?: DelegationConfig;
  limits?:Omit<NonNullable<WorkflowConfig['limits']>,'maxTransitions'> & {maxQueuedInputs?:number};
};
export type InteractiveChannel = InteractiveConfig & {kind:'interactive'};
export type Channel = GenerationChannel<any,any> | WorkflowChannel<any,any,any> | InteractiveChannel | LoopChannel<any,any,any>;
export type Access = {
  principal: Principal;
  owner?: Principal;
  action: 'create' | 'read' | 'execute' | 'cancel' | 'tool' | 'rewind' | 'configure' | 'delete';
  channel: string;
  sources: readonly string[];
  model?: ModelRef;
  tool?: { name: string; arguments?: Json };
};
export type Authorize = (access: Access, signal: AbortSignal) => Promise<boolean | 'unknown'> | boolean | 'unknown';
export type ModelPayload = {
  model: string;
  messages: ModelMessage[];
  tools?: ModelTool[];
  maxOutputTokens: number;
};
export type ModelTool = { name: string; description: string; parameters: { [key: string]: Json } };
export type ModelToolCall = { id: string; name: string; arguments: string };
export type ContentBlock = { type: 'text' | 'reasoning'; text: string };
export type ModelMessage =
  | { role: 'system' | 'user'; content: string }
  | { role: 'assistant'; content: string; toolCalls?: ModelToolCall[]; blocks?:ContentBlock[] }
  | { role: 'tool'; content: string; callId: string };
export type ModelResult = { text: string; blocks?:ContentBlock[]; stop: 'stop' | 'tools' | 'length'; toolCalls?: ModelToolCall[]; usage?: Usage; finalFields?: UsageField[] };
export type ModelEvent = {type:'delta';text:string;kind?:ContentBlock['type']} | { type: 'usage'; usage: Usage; finalFields?: UsageField[] } | ({ type: 'result' } & ModelResult);
export type ModelRequest = { provider: Provider; payload: ModelPayload; secret: string };
export type ProviderProtocol = { stream(request: ModelRequest, signal: AbortSignal): AsyncIterable<ModelEvent> };
export type InputView = {
  sessionId: string; requestId: string; branchId?:string; commitSeq: number; contentVersion: string;
  status: 'accepted' | 'working' | 'blocked' | 'completed' | 'failed' | 'cancelled' | 'discarded';
  delivery?:'queued'|'included'|'discarded'; turnId?:string; deadlineAt?:number; historyHead?:string;
  source?:'external'|'schedule'; scheduledAt?:number;
  cancelRequested: boolean;
  progress: { phase: string; details?: Json };
  output?: Json;
  error?: { code: string; message: string; details?:{[key:string]:Json} };
};
export type InputResult = { status: 'completed'; output: Json } | { status: 'failed' | 'cancelled'|'discarded'; code: string; details?:{[key:string]:Json} };
export type PublicMessage = {messageId:string;turnId:string;position:{commitSeq:number;index:number};role:'user'|'assistant'|'tool';content:string;blocks?:ContentBlock[];senderConversationId?:string};
export type PartialMessage = {turnId:string;requestRef:string;attempt:number;messageId:string;text:string;blocks?:ContentBlock[]};
export type WatchEvent = { type: 'snapshot' | 'progress' | 'result'|'message'|'delta'; input: InputView;
  partial?:PartialMessage|null; message?:PublicMessage; delta?:Omit<PartialMessage,'text'|'blocks'> & {text:string;kind:ContentBlock['type'];blockIndex:number;sequence:number};
};
export type ActivityConversation={conversationId:string;parentConversationId:string|null;turnId:string|null;generation:number;status:'idle'|'working'|'blocked'|'completed'|'failed'|'cancelled';activity:'idle'|'model'|'tool'|'waiting';modelCalls:number;toolCalls:number;lastEventAt:number|null};
export type ActivityRequest={requestRef:string;purpose:'answer'|'summary'|'ask';status:'pending'|'running'|'completed'|'failed'|'cancelled'|'unknown';conversationId:string|null};
export type SessionPartial={requestRef:string;attempt:number;conversationId:string|null;turnId:string|null;blocks:ContentBlock[]};
export type SessionActivity={sessionId:string;commitSeq:number;conversations:ActivityConversation[];requests:ActivityRequest[];partials?:SessionPartial[]};
export type ToolActivityEvent={type:'tool';sessionId:string;commitSeq:number;conversationId:string;turnId:string;callRef:string;name:string;status:'not-executed'|'running'|'completed'|'failed'|'cancelled'|'unknown';startedAt:number|null;endedAt:number|null;argsDigest:string|null};
export type SessionActivityEvent=(SessionActivity & {type:'snapshot'|'activity';partials?:SessionPartial[]})|ToolActivityEvent|{type:'delta';sessionId:string;commitSeq:number;conversationId:string|null;turnId:string|null;delta:{requestRef:string;attempt:number;kind:ContentBlock['type'];blockIndex:number;text:string;sequence:number}};
export type SessionResponse={sessionId:string;requestRef:string;commitSeq:number;model:string;text:string;stop:ModelResult['stop'];blocks:ContentBlock[]};
export type SessionContext={sessionId:string;requestRef:string;commitSeq:number;model:string;contextTokens:number|null;estimatedInputTokens:number|null;reservedOutputTokens:number|null;headroomTokens:number|null;remainingInputTokens:number|null};
export type SessionWatchEvent=WatchEvent|SessionActivityEvent;
export type MessagePage = {items:PublicMessage[];branchId?:string;head?:string;untilCommit:number;cursor?:string};
export type SessionView = {
  sessionId: string; channel: string; kind: Channel['kind']; commitSeq: number;
  metadata?:{[key:string]:Json};
  implementation:{boundHash:string;availableHash:string|null;compatible:boolean};
  loop?: { status:'idle'|'waiting'|'working'|'blocked'|'stopping'|'stopped'; intervalMs:number; nextAt?:number; reason?:string };
  branch?:BranchHead;
  capabilities: { rewind:boolean; queue: boolean; steer: false; interrupt: false; textStream: boolean; manualCompact: false };
  conversationId?:string;activeTurnId?:string;queuedRequestIds?:string[];
  active: boolean; cancelRequested: boolean; latestInput?: InputView;
};

export type BranchHead={branchId:string;head:string};
export type SafePoint={pointId:string;branchId:string;commitSeq:number;kind:'interactive-start'|'interactive-turn'|'workflow-start'|'workflow-checkpoint';requestId?:string};
export type SafePointPage={items:SafePoint[];branch:BranchHead;untilCommit:number;cursor?:string};
export type RewindArgs={operationId:string;pointId:string;expectedHead:BranchHead};
export type RewindReceipt={operationId:string;pointId:string;from:BranchHead;branch:BranchHead;commitSeq:number;created:boolean};

export type UsageOptions={requestId?:string;investigationRef?:string};
export type UsageMetric={observed:number|null;reportedAttempts:number;finalAttempts:number};
export type UsageTotals={attempts:number;incompleteAttempts:number;tokens:Record<UsageField,UsageMetric>&{total:number|null};cache:{eligibleAttempts:number;eligibleInputTokens:number;hitTokens:number;hitRate:number|null;attemptCoverage:number|null;inputCoverage:number|null;nonReadInputTokens:number|null}};
export type SessionUsage={scope:{channel:string;sessionId:string;requestId?:string;investigationRef?:string};snapshot:{commitSeq:number};totals:UsageTotals;byModel:{model:string;usage:UsageTotals}[];byPurpose:{purpose:string;usage:UsageTotals}[]};
