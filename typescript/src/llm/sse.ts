/** Pure incremental HTML SSE §9.2.6 frame parser (zero clock, zero sink, zero JSON/HTTP/protocol semantics).
 *
 *  Handles split-chunk byte-0 UTF-8 BOM stripping, strict incremental UTF-8 decoding,
 *  dual stream-total and per-frame (`1 MiB`) UTF-8 byte ceilings (including open-frame
 *  EOL bytes while resetting standalone keepalive comments), full `\r\n` / `\n` / `\r`
 *  line endings across chunk boundaries, bare `data` lines, and EOF whole-line flush vs
 *  mid-line truncation reporting. */

/** One SSE frame, or an unfinished line/event residual, stays within 1 MiB. */
export const FRAME_LIMIT = 1024 * 1024;

export type SseEvent = {
  readonly event?: string;
  readonly data: string;
};

export type SseErrorKind = 'invalid-utf8' | 'stream-too-large' | 'frame-too-large';

export class SseError extends Error {
  constructor(readonly kind: SseErrorKind) {
    super(kind);
    this.name = 'SseError';
  }
}

export type SseFinish = {
  readonly trailingEvent?: SseEvent;
  readonly truncatedTail: boolean;
};

type BomState = 'initial' | 'seen-ef' | 'seen-ef-bb' | 'done';

export class SseParser {
  private bomState: BomState = 'initial';
  private readonly utf8 = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
  private totalBytes = 0;
  private frameBytes = 0;
  private pendingCr = false;
  private lineBuf = '';
  private eventType: string | undefined = undefined;
  private dataLines: string[] = [];
  private hasData = false;

  constructor(
    readonly streamLimit: number,
    readonly frameLimit: number = FRAME_LIMIT,
  ) {}

  /** Total raw transport bytes pushed into this parser so far. */
  get bytes(): number {
    return this.totalBytes;
  }

  /** Feed one raw byte chunk and return every complete SSE event delimited in this chunk. */
  push(chunk: Uint8Array): SseEvent[] {
    if (chunk.byteLength === 0) return [];
    this.totalBytes += chunk.byteLength;
    if (this.totalBytes > this.streamLimit) {
      throw new SseError('stream-too-large');
    }

    const decoded = this.decodeChunk(chunk);
    if (decoded.length === 0) return [];

    const events: SseEvent[] = [];
    this.feedText(decoded, events);
    return events;
  }

  /** Flush remaining UTF-8 state at EOF, returning any trailing complete-line event or truncation flag. */
  finish(): SseFinish {
    let tail = '';
    try {
      if (this.bomState === 'seen-ef') {
        this.bomState = 'done';
        tail += this.utf8.decode(new Uint8Array([0xef]), { stream: false });
      } else if (this.bomState === 'seen-ef-bb') {
        this.bomState = 'done';
        tail += this.utf8.decode(new Uint8Array([0xef, 0xbb]), { stream: false });
      } else {
        this.bomState = 'done';
        tail += this.utf8.decode(new Uint8Array(0), { stream: false });
      }
    } catch {
      throw new SseError('invalid-utf8');
    }

    const events: SseEvent[] = [];
    if (tail.length > 0) {
      this.feedText(tail, events);
    }

    if (this.lineBuf.length === 0) {
      if (this.hasData) {
        const event = this.eventType;
        const data = this.dataLines.join('\n');
        this.eventType = undefined;
        this.dataLines = [];
        this.hasData = false;
        this.frameBytes = 0;
        return {
          trailingEvent: event === undefined ? { data } : { event, data },
          truncatedTail: false,
        };
      }
      return { truncatedTail: false };
    }

    if (this.lineBuf.charCodeAt(0) === 0x3a && !this.hasData) {
      return { truncatedTail: false };
    }
    return { truncatedTail: true };
  }

  private decodeChunk(chunk: Uint8Array): string {
    let offset = 0;
    let prefix: Uint8Array | undefined;

    while (offset < chunk.byteLength && this.bomState !== 'done') {
      const byte = chunk[offset]!;
      if (this.bomState === 'initial') {
        if (byte === 0xef) {
          this.bomState = 'seen-ef';
          offset += 1;
        } else {
          this.bomState = 'done';
        }
      } else if (this.bomState === 'seen-ef') {
        if (byte === 0xbb) {
          this.bomState = 'seen-ef-bb';
          offset += 1;
        } else {
          this.bomState = 'done';
          prefix = new Uint8Array([0xef]);
        }
      } else if (this.bomState === 'seen-ef-bb') {
        if (byte === 0xbf) {
          this.bomState = 'done';
          offset += 1;
        } else {
          this.bomState = 'done';
          prefix = new Uint8Array([0xef, 0xbb]);
        }
      }
    }

    try {
      let out = '';
      if (prefix !== undefined) {
        out += this.utf8.decode(prefix, { stream: true });
      }
      if (offset < chunk.byteLength) {
        out += this.utf8.decode(offset === 0 ? chunk : chunk.subarray(offset), { stream: true });
      }
      return out;
    } catch {
      throw new SseError('invalid-utf8');
    }
  }

  private addFrameBytes(count: number): void {
    this.frameBytes += count;
    if (this.frameBytes > this.frameLimit) {
      throw new SseError('frame-too-large');
    }
  }

  private feedText(text: string, events: SseEvent[]): void {
    let i = 0;
    const len = text.length;

    if (this.pendingCr) {
      this.pendingCr = false;
      if (i < len && text.charCodeAt(i) === 0x0a) {
        if (this.hasData || this.eventType !== undefined) {
          this.addFrameBytes(1);
        }
        i += 1;
      }
    }

    let segStart = i;
    while (i < len) {
      const ch = text.charCodeAt(i);
      if (ch !== 0x0a && ch !== 0x0d) {
        i += 1;
        continue;
      }

      if (i > segStart) {
        const segment = text.slice(segStart, i);
        this.addFrameBytes(Buffer.byteLength(segment, 'utf8'));
        this.lineBuf += segment;
      }

      let eolBytes = 1;
      if (ch === 0x0d) {
        if (i + 1 < len) {
          if (text.charCodeAt(i + 1) === 0x0a) {
            eolBytes = 2;
            i += 2;
          } else {
            i += 1;
          }
        } else {
          this.pendingCr = true;
          i += 1;
        }
      } else {
        i += 1;
      }

      const line = this.lineBuf;
      this.lineBuf = '';
      if (line.length > 0) {
        this.addFrameBytes(eolBytes);
      }
      this.dispatchLine(line, events);
      segStart = i;
    }

    if (segStart < len) {
      const remainder = text.slice(segStart);
      this.addFrameBytes(Buffer.byteLength(remainder, 'utf8'));
      this.lineBuf += remainder;
    }
  }

  private dispatchLine(line: string, events: SseEvent[]): void {
    if (line.length === 0) {
      this.frameBytes = 0;
      if (this.hasData) {
        const event = this.eventType;
        const data = this.dataLines.join('\n');
        this.eventType = undefined;
        this.dataLines = [];
        this.hasData = false;
        events.push(event === undefined ? { data } : { event, data });
      } else {
        this.eventType = undefined;
      }
      return;
    }

    if (line.charCodeAt(0) === 0x3a) {
      if (!this.hasData && this.eventType === undefined) {
        this.frameBytes = 0;
      }
      return;
    }

    const colon = line.indexOf(':');
    let field: string;
    let value: string;
    if (colon === -1) {
      field = line;
      value = '';
    } else {
      field = line.slice(0, colon);
      value = line.charCodeAt(colon + 1) === 0x20 ? line.slice(colon + 2) : line.slice(colon + 1);
    }

    if (field === 'data') {
      this.dataLines.push(value);
      this.hasData = true;
    } else if (field === 'event') {
      this.eventType = value;
    }
  }
}
