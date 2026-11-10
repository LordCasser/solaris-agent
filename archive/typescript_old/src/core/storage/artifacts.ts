import { randomUUID, createHash } from 'node:crypto';
import { mkdir, writeFile, rename, readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { ServiceError, validSession } from '../../util.js';

export type Artifact = { ref: string; bytes: number; sha256: string };
const hash=(bytes:Buffer)=>createHash('sha256').update(bytes).digest('hex');
export async function saveArtifact(directory:string, bytes:Buffer):Promise<Artifact> {
  const ref=randomUUID(),folder=join(directory,'artifacts');
  await mkdir(folder,{recursive:true,mode:0o700});
  const temporary=join(folder,`${ref}.tmp`),file=join(folder,`${ref}.json`);
  await writeFile(temporary,bytes,{flag:'wx',mode:0o600});
  await rename(temporary,file);
  return {ref,bytes:bytes.length,sha256:hash(bytes)};
}
export async function readArtifact(directory:string, artifact:Artifact):Promise<Buffer> {
  validSession(artifact.ref);
  let bytes:Buffer;
  try {bytes=await readFile(join(directory,'artifacts',`${artifact.ref}.json`));}
  catch {throw new ServiceError('artifact-unavailable',503);}
  if(bytes.length!==artifact.bytes||hash(bytes)!==artifact.sha256)throw new ServiceError('artifact-corrupt',503);
  return bytes;
}
