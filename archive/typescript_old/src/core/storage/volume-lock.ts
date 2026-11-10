import { DatabaseSync } from 'node:sqlite';
import { mkdir, realpath } from 'node:fs/promises';
import { resolve, join } from 'node:path';
import { ServiceError } from '../../util.js';

const owners = new Set<string>();
const lockName = '.solaris-agent-owner.sqlite';

export type VolumeLock = {
  readonly dataDir:string;
  release():void;
};

function locked(error:unknown):boolean {
  const code=(error as {errcode?:unknown}|null)?.errcode;
  return code===5||code===6;
}

function storageFailure(error:unknown):unknown {
  const code=(error as {errcode?:unknown}|null)?.errcode;
  return typeof code==='number'?new ServiceError('storage-failed',503):error;
}

export async function acquireVolumeLock(path:string):Promise<VolumeLock> {
  await mkdir(path,{recursive:true,mode:0o700});
  const dataDir=await realpath(resolve(path));
  if(owners.has(dataDir))throw new ServiceError('volume-already-open',409,{constraint:'storage-owner'});
  let database:DatabaseSync|undefined;
  try {
    database=new DatabaseSync(join(dataDir,lockName),{timeout:0});
    database.exec('BEGIN EXCLUSIVE');
  } catch(error) {
    try { database?.close(); } catch {}
    if(locked(error))throw new ServiceError('volume-already-open',409,{constraint:'storage-owner'});
    throw storageFailure(error);
  }
  owners.add(dataDir);
  let released=false;
  return {
    dataDir,
    release() {
      if(released)return;
      released=true;
      let failure:unknown;
      try { database!.exec('ROLLBACK'); } catch(error) { failure=error; }
      try { database!.close(); } catch(error) { failure??=error; }
      owners.delete(dataDir);
      if(failure)throw storageFailure(failure);
    },
  };
}
