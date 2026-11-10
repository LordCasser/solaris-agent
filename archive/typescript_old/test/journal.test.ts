import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, test } from 'node:test';
import type { FileHandle } from 'node:fs/promises';
import { Journal } from '../src/core/storage/journal.js';

const roots: string[] = [];

async function tempRoot(): Promise<string> {
  const root = await mkdtemp(join(tmpdir(), 'solaris-journal-'));
  roots.push(root);
  return root;
}

afterEach(async () => {
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })));
});

test('serializes commits and exposes each committed batch to the next callback', async () => {
  const file = join(await tempRoot(), 'session', 'main.jsonl');
  const journal = await Journal.open(file);
  await journal.repairTail();

  const seen: number[] = [];
  const [first, second] = await Promise.all([
    journal.commit(records => {
      seen.push(records.size);
      return [{ id: 'item', value: { n: 1 } }];
    }),
    journal.commit(records => {
      seen.push(records.size);
      return [{ id: 'item', value: { n: 2 } }];
    }),
  ]);

  assert.deepEqual([first, second], [1, 2]);
  assert.deepEqual(seen, [0, 1]);
  assert.deepEqual(journal.records.get('item'), { n: 2 });
  assert.equal(journal.seq, 2);
  await journal.close();
});

test('open leaves an incomplete tail untouched and repairTail truncates it', async () => {
  const file = join(await tempRoot(), 'main.jsonl');
  const complete = Buffer.from(JSON.stringify({ version: 1, seq: 1, changes: [{ id: 'a', value: 1 }] }) + '\n');
  const bytes = Buffer.concat([complete, Buffer.from('{"version":1,"seq":2')]);
  await writeFile(file, bytes);

  const journal = await Journal.open(file);
  assert.equal(journal.seq, 1);
  assert.deepEqual(await readFile(file), bytes);
  await journal.repairTail();
  assert.deepEqual(await readFile(file), complete);
  assert.equal(journal.seq, 1);
  await journal.close();
});

test('rejects a complete corrupt line without truncating it', async () => {
  const file = join(await tempRoot(), 'main.jsonl');
  const bytes = Buffer.from('{"version":1,"seq":1,"changes":[]}\nnot-json\n');
  await writeFile(file, bytes);

  await assert.rejects(Journal.open(file), error => {
    assert.equal((error as { code?: string }).code, 'corrupt-session');
    assert.equal((error as { status?: number }).status, 503);
    return true;
  });
  assert.deepEqual(await readFile(file), bytes);
});

test('discards a batch when its callback throws', async () => {
  const file = join(await tempRoot(), 'main.jsonl');
  const journal = await Journal.open(file);
  await journal.repairTail();
  await journal.commit(() => [{ id: 'kept', value: 1 }]);
  const before = await readFile(file);

  await assert.rejects(journal.commit(() => {
    throw new Error('abort batch');
  }), /abort batch/);
  assert.equal(journal.seq, 1);
  assert.equal(journal.records.has('lost'), false);
  assert.deepEqual(await readFile(file), before);
  await journal.close();
});

test('faults after an I/O failure without updating state or accepting later commits', async () => {
  const file = join(await tempRoot(), 'main.jsonl');
  const journal = await Journal.open(file);
  await journal.repairTail();
  const handle = (journal as unknown as { handle: FileHandle }).handle;
  Object.defineProperty(handle, 'write', {
    configurable: true,
    value: async () => { throw new Error('simulated disk error'); },
  });

  await assert.rejects(journal.commit(() => [{ id: 'lost', value: 1 }]), error => {
    assert.equal((error as { code?: string }).code, 'storage-failed');
    assert.equal((error as { status?: number }).status, 503);
    return true;
  });
  assert.equal(journal.faulted, true);
  assert.equal(journal.seq, 0);
  assert.equal(journal.records.has('lost'), false);
  await assert.rejects(journal.commit(() => [{ id: 'later', value: 2 }]), error => {
    assert.equal((error as { code?: string }).code, 'storage-failed');
    return true;
  });

  delete (handle as unknown as { write?: typeof handle.write }).write;
  await journal.close();
});

test('read-only open of a missing file does not create its parent directory', async () => {
  const root = await tempRoot();
  const file = join(root, 'missing', 'nested', 'main.jsonl');
  const journal = await Journal.open(file);

  assert.equal(journal.seq, 0);
  assert.equal(journal.records.size, 0);
  await assert.rejects(readFile(file), error => (error as NodeJS.ErrnoException).code === 'ENOENT');
  await journal.close();
});

test('partial writes complete one batch before publishing it',async()=>{
  const file=join(await tempRoot(),'main.jsonl');const journal=await Journal.open(file);await journal.repairTail();
  const handle=(journal as unknown as {handle:FileHandle}).handle;const original=handle.write.bind(handle);let writes=0;
  Object.defineProperty(handle,'write',{configurable:true,value:async(buffer:Buffer,offset:number,length:number,position:null)=>{writes++;return original(buffer,offset,Math.min(7,length),position);}});
  await journal.commit(()=>[{id:'value',value:'complete'}]);assert.ok(writes>1);assert.equal(journal.seq,1);
  const row=JSON.parse((await readFile(file,'utf8')).trim());assert.equal(row.changes[0].value,'complete');await journal.close();
});

test('invalid UTF-8 in a complete line is corruption, not replacement text',async()=>{
  const file=join(await tempRoot(),'main.jsonl');
  await writeFile(file,Buffer.concat([Buffer.from('{"version":1,"seq":1,"changes":[{"id":"a","value":"'),Buffer.from([0xff]),Buffer.from('"}]}\n')]));
  await assert.rejects(Journal.open(file),/corrupt-session/);
});

test('a closed journal cannot reopen its writer after another owner opens the file',async()=>{
  const file=join(await tempRoot(),'main.jsonl');const old=await Journal.open(file);await old.repairTail();
  await old.commit(()=>[{id:'value',value:1}]);await old.close();
  const current=await Journal.open(file);await current.repairTail();
  await assert.rejects(old.repairTail(),/session-closed/);
  await assert.rejects(old.commit(()=>[{id:'value',value:2}]),/session-closed/);
  assert.equal(current.records.get('value'),1);await current.close();
});
