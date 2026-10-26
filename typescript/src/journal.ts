import { open as openFile, mkdir, readFile } from 'node:fs/promises';
import type { FileHandle } from 'node:fs/promises';
import { dirname } from 'node:path';
import { freeze, json, ServiceError } from './util.js';

export type Change = { id: string; value: unknown };

const MAX_RECORD_BYTES = 1024 * 1024;
const VALID_ID = /^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$/;

function failure(code: string, status: number): ServiceError {
  return new ServiceError(code, status);
}

function corrupt(): ServiceError {
  return failure('corrupt-session', 503);
}

function storageFailure(): ServiceError {
  return failure('storage-failed', 503);
}

function validId(id: unknown): id is string {
  return typeof id === 'string' && VALID_ID.test(id) && id !== '.' && id !== '..';
}

function encodeChange(change: unknown): Change {
  if (!change || typeof change !== 'object' || Array.isArray(change)) throw failure('invalid-change', 400);
  const value = change as Record<string, unknown>;
  if (!validId(value.id) || !Object.hasOwn(value, 'value')) throw failure('invalid-change', 400);
  try {
    return { id: value.id, value: freeze(json(value.value)) };
  } catch {
    throw failure('invalid-json', 400);
  }
}

type Validate = (records:ReadonlyMap<string,unknown>,previous?:ReadonlyMap<string,unknown>)=>void;

function decodeLog(bytes: Buffer, validate?: Validate) {
  const completeBytes = bytes.lastIndexOf(0x0a) + 1;
  let text: string;
  try { text = new TextDecoder('utf-8', { fatal: true }).decode(bytes.subarray(0, completeBytes)); }
  catch { throw corrupt(); }
  let records = new Map<string, unknown>();
  let seq = 0;

  if (text) {
    const lines = text.slice(0, -1).split('\n');
    try {
      for (const line of lines) {
        const entry: unknown = JSON.parse(line);
        if (!entry || typeof entry !== 'object' || Array.isArray(entry)) throw corrupt();
        const row = entry as Record<string, unknown>;
        if (row.version !== 1 || !Number.isSafeInteger(row.seq) || (row.seq as number) !== seq + 1 || !Array.isArray(row.changes)) throw corrupt();
        const changed = new Set<string>();
        const candidate=new Map(records);
        for (const raw of row.changes) {
          if (!raw || typeof raw !== 'object' || Array.isArray(raw)) throw corrupt();
          const change = raw as Record<string, unknown>;
          if (!validId(change.id) || !Object.hasOwn(change, 'value') || changed.has(change.id)) throw corrupt();
          let value: unknown;
          try { value = freeze(json(change.value)); }
          catch { throw corrupt(); }
          changed.add(change.id);
          candidate.set(change.id, value);
        }
        validate?.(candidate,records);
        records=candidate;
        seq = row.seq as number;
      }
    } catch {
      throw corrupt();
    }
  }
  try { validate?.(records); }
  catch { throw corrupt(); }
  return { records, seq, completeBytes };
}

export class Journal {
  private current = new Map<string, unknown>();
  private sequence = 0;
  private handle?: FileHandle;
  private tail: Promise<void> = Promise.resolve();
  private isFaulted = false;
  private closed = false;

  private constructor(private readonly file: string, private readonly validate?: Validate) {}

  static async open(file: string, validate?: Validate): Promise<Journal> {
    const journal = new Journal(file, validate);
    let bytes: Buffer;
    try { bytes = await readFile(file); }
    catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ENOENT') return journal;
      throw storageFailure();
    }
    const loaded = decodeLog(bytes, validate);
    journal.current = loaded.records;
    journal.sequence = loaded.seq;
    return journal;
  }

  get records(): ReadonlyMap<string, unknown> { return this.current; }
  get seq(): number { return this.sequence; }
  get faulted(): boolean { return this.isFaulted; }

  private enqueue<T>(fn: () => Promise<T> | T): Promise<T> {
    const result = this.tail.then(fn);
    this.tail = result.then(() => undefined, () => undefined);
    return result;
  }

  async repairTail(): Promise<void> {
    return this.enqueue(async () => {
      if (this.closed) throw failure('session-closed', 503);
      if (this.isFaulted) throw storageFailure();
      if (this.handle) return;
      try {
        await mkdir(dirname(this.file), { recursive: true });
        const handle = await openFile(this.file, 'a+');
        this.handle = handle;
        const bytes = await readFile(this.file);
        const loaded = decodeLog(bytes, this.validate);
        if (loaded.completeBytes !== bytes.length) await handle.truncate(loaded.completeBytes);
        this.current = loaded.records;
        this.sequence = loaded.seq;
      } catch (error) {
        if (error instanceof ServiceError && error.code === 'corrupt-session') {
          await this.handle?.close().catch(() => undefined);
          this.handle = undefined;
          throw error;
        }
        this.isFaulted = true;
        await this.handle?.close().catch(() => undefined);
        this.handle = undefined;
        throw storageFailure();
      }
    });
  }

  async commit(make: (records: ReadonlyMap<string, unknown>) => Change[]): Promise<number> {
    return this.enqueue(async () => {
      if (this.closed) throw failure('session-closed', 503);
      if (this.isFaulted) throw storageFailure();
      if (!this.handle) throw failure('session-paused', 503);

      let proposed: Change[];
      try {
        const result = make(new Map(this.current));
        if (!Array.isArray(result)) throw failure('invalid-change', 400);
        proposed = result.map(encodeChange);
      } catch (error) {
        throw error;
      }

      const ids = new Set<string>();
      if (proposed.length === 0) return this.sequence;
      for (const change of proposed) {
        if (ids.has(change.id)) throw failure('invalid-change', 400);
        ids.add(change.id);
      }

      const candidate = new Map(this.current);
      for (const change of proposed) candidate.set(change.id, change.value);
      this.validate?.(candidate,this.current);

      const nextSeq = this.sequence + 1;
      const bytes = Buffer.from(JSON.stringify({ version: 1, seq: nextSeq, changes: proposed }) + '\n', 'utf8');
      if (bytes.length > MAX_RECORD_BYTES) throw failure('record-too-large', 413);

      try {
        let offset = 0;
        while (offset < bytes.length) {
          const { bytesWritten } = await this.handle.write(bytes, offset, bytes.length - offset, null);
          if (bytesWritten <= 0) throw new Error('write made no progress');
          offset += bytesWritten;
        }
      } catch {
        this.isFaulted = true;
        throw storageFailure();
      }

      this.current = candidate;
      this.sequence = nextSeq;
      return nextSeq;
    });
  }

  async barrier<T>(fn: () => T): Promise<T> {
    return this.enqueue(fn);
  }

  async close(): Promise<void> {
    return this.enqueue(async () => {
      this.closed = true;
      const handle = this.handle;
      this.handle = undefined;
      if (!handle) return;
      try { await handle.close(); }
      catch {
        this.isFaulted = true;
        throw storageFailure();
      }
    });
  }
}
