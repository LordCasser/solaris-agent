import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtemp, mkdir, readFile, rm, symlink, writeFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { test } from 'node:test';
import { Client, StreamableHTTPClientTransport } from '@modelcontextprotocol/client';
import { createFinanceKnowledgeServer, collectFinanceKnowledge } from '../src/macro/knowledge.js';

const token = 'finance-knowledge-test-token-0123456789';

async function fixture(t: { after(callback: () => void | Promise<void>): void }) {
  const parent = await mkdtemp(path.join(os.tmpdir(), 'finance-knowledge-'));
  const root = path.join(parent, 'library');
  await mkdir(root);
  t.after(() => rm(parent, { recursive: true, force: true }));
  return { parent, root };
}

async function call(url: string, arguments_: Record<string, unknown>, bearer = token) {
  const client = new Client({ name: 'finance-knowledge-test', version: '1' }, { versionNegotiation: { mode: 'legacy' } });
  const transport = new StreamableHTTPClientTransport(new URL(url), {
    requestInit: { headers: { authorization: `Bearer ${bearer}` } },
    reconnectionOptions: { maxRetries: 0, initialReconnectionDelay: 0, maxReconnectionDelay: 0, reconnectionDelayGrowFactor: 1 },
  });
  try {
    await client.connect(transport, { timeout: 3000, maxTotalTimeout: 3000 });
    return await client.callTool({ name: 'finance_knowledge', arguments: arguments_ }, { timeout: 3000, maxTotalTimeout: 3000 });
  } finally { await client.close(); }
}

test('serves a read-only MCP tool and collector uses the real MCP endpoint', async t => {
  const { root } = await fixture(t);
  const body = '# 中国宏观经济\n\n通胀与利率是宏观经济的重要指标。 '.repeat(600);
  await writeFile(path.join(root, 'macro.md'), body);
  const server = await createFinanceKnowledgeServer({ root, token });
  t.after(server.close);

  assert.equal(server.documentCount, 1);
  const docs = await collectFinanceKnowledge({ url: server.url, token, query: '中国宏观经济' });
  assert.equal(docs.length, 1);
  assert.equal(docs[0]?.path, 'macro.md');
  assert.equal(docs[0]?.title, '中国宏观经济');
  assert.match(docs[0]!.id, /^kb-[a-f0-9]{16}$/);
  assert(docs[0]!.excerpt.length <= 2400);
  assert.equal(JSON.stringify(docs).includes(root), false);

  const result = await call(server.url, { action: 'read', path: 'macro.md' });
  const data = result.structuredContent as { document: { id: string }; content: string };
  assert.equal(data.content.length, 12000);
  assert.equal(data.document.id, docs[0]?.id);
  assert.equal(result.isError, undefined);
});

test('search, list, and read share content IDs; changing content changes its ID', async t => {
  const { root } = await fixture(t);
  const same = '# Shared note\n\nunique phrase for indexing';
  await writeFile(path.join(root, 'a.md'), same);
  await writeFile(path.join(root, 'b.md'), same);
  await writeFile(path.join(root, 'other.md'), '# Other note\ndifferent phrase');
  const server = await createFinanceKnowledgeServer({ root, token });
  t.after(server.close);

  const listed = (await call(server.url, { action: 'list' })).structuredContent as { documents: { id: string; path: string }[] };
  const a = listed.documents.find(document => document.path === 'a.md')!;
  const b = listed.documents.find(document => document.path === 'b.md')!;
  const other = listed.documents.find(document => document.path === 'other.md')!;
  assert.match(a.id, /^kb-[a-f0-9]{16}$/);
  assert.equal(a.id, `kb-${createHash('sha256').update(same).digest('hex').slice(0, 16)}`);
  assert.equal(a.id, b.id);
  assert.notEqual(a.id, other.id);
  const found = (await call(server.url, { action: 'search', query: 'unique' })).structuredContent as { documents: { id: string; path: string }[] };
  assert.deepEqual(found.documents.map(document => document.path), ['a.md', 'b.md']);
  assert.ok(found.documents.every(document => document.id === a.id));
  const read = await call(server.url, { action: 'read', path: 'a.md' });
  assert.equal((read.structuredContent as { document: { id: string } }).document.id, a.id);

  await writeFile(path.join(root, 'a.md'), '# Shared note\n\nchanged phrase');
  const changed = await call(server.url, { action: 'read', path: 'a.md' });
  const changedId = (changed.structuredContent as { document: { id: string } }).document.id;
  assert.notEqual(changedId, a.id);
  const relisted = (await call(server.url, { action: 'list' })).structuredContent as { documents: { id: string; path: string }[] };
  assert.equal(relisted.documents.find(document => document.path === 'a.md')?.id, changedId);
  const changedSearch = (await call(server.url, { action: 'search', query: 'changed phrase' })).structuredContent as { documents: { id: string; path: string }[] };
  assert.equal(changedSearch.documents.find(document => document.path === 'a.md')?.id, changedId);
});

test('rejects unauthorized requests and short startup tokens', async t => {
  const { root } = await fixture(t);
  await assert.rejects(createFinanceKnowledgeServer({ root, token: 'short' }), /at least 24 bytes/);
  const server = await createFinanceKnowledgeServer({ root, token });
  t.after(server.close);
  const response = await fetch(server.url, { method: 'GET' });
  assert.equal(response.status, 401);
  assert.equal(response.headers.get('www-authenticate'), 'Bearer');
  await assert.rejects(collectFinanceKnowledge({ url: server.url, token: 'short', query: 'x' }), /at least 24 bytes/);
});

test('indexes only visible markdown, bounds the catalog, and rejects unsafe read paths', async t => {
  const { root } = await fixture(t);
  await mkdir(path.join(root, 'nested'));
  await writeFile(path.join(root, 'nested', 'visible.md'), '# 可见中文\n宏观经济与利率');
  await writeFile(path.join(root, 'notes.yml'), 'must not index');
  await writeFile(path.join(root, '.hidden.md'), 'hidden');
  for (let i = 0; i < 202; i++) await writeFile(path.join(root, `doc-${String(i).padStart(3, '0')}.md`), `# Document ${i}`);
  const outside = path.join(path.dirname(root), 'outside.md');
  await writeFile(outside, 'outside secret');
  await symlink(outside, path.join(root, 'escape.md'));
  const server = await createFinanceKnowledgeServer({ root, token });
  t.after(server.close);
  assert.equal(server.documentCount, 203);

  const chinese = await call(server.url, { action: 'search', query: '宏观经济', limit: 100 });
  const found = chinese.structuredContent as { documents: { path: string }[] };
  assert.equal(found.documents.length, 1);
  assert.equal(found.documents[0]?.path, 'nested/visible.md');
  const listing = await call(server.url, { action: 'list', limit: 200 });
  assert.equal((listing.structuredContent as { documents: unknown[] }).documents.length, 200);
  for (const unsafe of ['/etc/passwd.md', '../outside.md', 'nested/%2e%2e/outside.md', 'nested\\visible.md', '.hidden.md']) {
    const result = await call(server.url, { action: 'read', path: unsafe });
    assert.equal(result.isError, true, `should reject ${unsafe}`);
  }
  const missingSearchArg = await call(server.url, { action: 'search' });
  assert.equal(missingSearchArg.isError, true);
  const irrelevantArg = await call(server.url, { action: 'list', query: 'not allowed' });
  assert.equal(irrelevantArg.isError, true);
  const unknownArg = await call(server.url, { action: 'list', extra: true });
  assert.equal(unknownArg.isError, true);
  assert.equal(JSON.stringify(listing.structuredContent).includes(root), false);
});

test('rechecks real paths when reading a document replaced by an escaping symlink', async t => {
  const { root } = await fixture(t);
  const file = path.join(root, 'changing.md');
  const outside = path.join(path.dirname(root), 'outside.md');
  await writeFile(file, 'safe initial content');
  await writeFile(outside, 'must not read this');
  const server = await createFinanceKnowledgeServer({ root, token });
  t.after(server.close);
  await rm(file);
  await symlink(outside, file);
  const result = await call(server.url, { action: 'read', path: 'changing.md' });
  assert.equal(result.isError, true);
  assert.equal((await readFile(outside, 'utf8')), 'must not read this');
});
