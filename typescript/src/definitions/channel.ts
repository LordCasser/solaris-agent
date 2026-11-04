/** Union of the channel kinds one session can hold; each kind selects its own strategy. */
import type { GenerationChannel } from './generationChannel.js';
import type { InteractiveChannel } from './interactiveChannel.js';
import type { LoopChannel } from './loopChannel.js';
import type { WorkflowChannel } from './workflowChannel.js';

export type Channel = GenerationChannel | InteractiveChannel | WorkflowChannel | LoopChannel;