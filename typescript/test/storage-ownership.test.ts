import test from 'node:test';
import assert from 'node:assert/strict';
import { fork } from 'node:child_process';
import { once } from 'node:events';
import { access,mkdtemp,mkdir,readFile,rm,symlink,writeFile } from 'node:fs/promises';
import { join,dirname } from 'node:path';
import { tmpdir } from 'node:os';

const fixture=new URL('./fixtures/storage-owner-child.js',import.meta.url);
function child(mode:'hold'|'try',dataDir:string){return fork(fixture,[mode,dataDir],{stdio:['ignore','ignore','pipe','ipc']});}
async function receive(process:ReturnType<typeof child>){const [message]=await once(process,'message');return message as any;}
async function release(process:ReturnType<typeof child>){const exited=once(process,'exit');process.send({close:true});assert.deepEqual(await receive(process),{status:'closed'});await exited;}

test('OS volume owner rejects aliases, permits independent volumes, and releases after orderly close',async t=>{
  const dataDir=await mkdtemp(join(tmpdir(),'solaris-owner-')),otherDir=await mkdtemp(join(tmpdir(),'solaris-owner-other-'));
  const alias=join(tmpdir(),`solaris-owner-alias-${process.pid}-${Date.now()}`);
  const journal=join(dataDir,'text','sessions','00000000-0000-4000-8000-000000000001','main.jsonl');
  await mkdir(dirname(journal),{recursive:true});await writeFile(journal,'{"incomplete":');const before=await readFile(journal,'utf8');
  await symlink(dataDir,alias,'dir');
  const children:ReturnType<typeof child>[]=[];
  t.after(async()=>{for(const process of children)if(process.exitCode===null&&process.signalCode===null)process.kill('SIGKILL');await rm(alias,{force:true});await rm(dataDir,{recursive:true,force:true});await rm(otherDir,{recursive:true,force:true});});

  const owner=child('hold',dataDir);children.push(owner);assert.deepEqual(await receive(owner),{status:'acquired'});
  await access(join(dataDir,'.solaris-agent-owner.sqlite'));

  for(const path of [dataDir,alias]) {
    const contender=child('try',path);children.push(contender);const exited=once(contender,'exit');
    const result=await receive(contender);
    if(result.status==='acquired')await release(contender);else await exited;
    assert.deepEqual(result,{status:'error',code:'volume-already-open',statusCode:409,details:{constraint:'storage-owner'}});
    assert.equal(await readFile(journal,'utf8'),before,'a failed owner must not inspect, repair, or append a Journal');
  }

  const independent=child('hold',otherDir);children.push(independent);assert.deepEqual(await receive(independent),{status:'acquired'});
  await release(independent);
  await release(owner);
  await access(join(dataDir,'.solaris-agent-owner.sqlite'));

  const afterClose=child('hold',alias);children.push(afterClose);assert.deepEqual(await receive(afterClose),{status:'acquired'});
  await release(afterClose);
});

test('non-busy SQLite lock failures are service storage errors, not owner conflicts',async t=>{
  const dataDir=await mkdtemp(join(tmpdir(),'solaris-owner-invalid-'));
  const lockFile=join(dataDir,'.solaris-agent-owner.sqlite');
  await writeFile(lockFile,'not a SQLite database');
  t.after(()=>rm(dataDir,{recursive:true,force:true}));
  const contender=child('try',dataDir);
  const exited=once(contender,'exit');
  const result=await receive(contender);
  await exited;
  assert.equal(result.status,'error');
  assert.equal(result.code,'storage-failed');
  assert.equal(result.statusCode,503);
  assert.equal(result.code==='volume-already-open',false);
  assert.equal(JSON.stringify(result).includes(dataDir),false);
  assert.equal(JSON.stringify(result).includes('not a SQLite database'),false);
});
