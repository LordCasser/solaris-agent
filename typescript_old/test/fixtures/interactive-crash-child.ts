import { appendFileSync, writeSync } from 'node:fs';
import { join } from 'node:path';
import { createAgentServer, defineInteractiveChannel } from '../../src/index.js';
import type { ProviderProtocol } from '../../src/types.js';
import { Journal } from '../../src/core/storage/journal.js';
import { provider, owner } from '../workflow-fixture.js';

const [dataDir, sessionId, point] = process.argv.slice(2) as [string, string, 'stream' | 'completed'];
const channel = defineInteractiveChannel({
  name: 'investigation', version: '1',
  conversation: { model: (provider.id + '/' + 'text'), instructions: 'Answer from the supplied evidence.', sampling: { maxOutputTokens: 128 } },
  limits: { timeoutMs: 20_000, maxModelCalls: 4, maxQueuedInputs: 4 },
});
let session: Awaited<ReturnType<Awaited<ReturnType<typeof createAgentServer>>['openSession']>> | undefined;
let calls = 0;

function pause() {
  writeSync(1, 'ready\n');
  process.kill(process.pid, 'SIGSTOP');
}

const protocol: ProviderProtocol = { async *stream(request) {
  calls++;
  appendFileSync(join(dataDir, 'model-calls'), 'call\n');
  if (calls === 1) {
    if (point === 'stream') {
      yield { type: 'delta', text: 'uncommitted partial' };
      await session!.submit({branchId:'main', requestId: 'q2', content: 'second question', mode: 'followUp' });
      pause();
    } else {
      await session!.submit({branchId:'main', requestId: 'q2', content: 'second question', mode: 'followUp' });
    }
  }
  const userMessages = request.payload.messages.filter(message => message.role === 'user');
  const lastUser = userMessages.at(-1)?.content ?? '';
  yield { type: 'result', text: lastUser === 'first question' ? 'first answer' : 'second answer', stop: 'stop' };
} };

if (point === 'completed') {
  const commit = Journal.prototype.commit;
  Journal.prototype.commit = async function(make) {
    const seq = await commit.call(this, make);
    const main = this.records.get('conversation:main') as { turn?: { inputRequestId?: string; terminal?: { status?: string } } } | undefined;
    if (main?.turn?.inputRequestId === 'q1' && main.turn.terminal?.status === 'completed') pause();
    return seq;
  };
}

const server = await createAgentServer({
  dataDir, implementationHashes:{investigation:'c'.repeat(64)}, channels: [channel], providers: [provider],
  authorize: () => true, resolveCredential: () => 'test-secret', protocol,
});
session = await server.createSession({ channel: 'investigation', sessionId, principal: owner });
await session.submit({branchId:'main', requestId: 'q1', content: 'first question' });
