/** Bounded streaming-time partial output buffer and schema helpers for cancelled turns (L1). */
import {
  sanitizeUtf8String,
  serializedInnerJsonBytes,
  serializedPrefix,
} from '../util/json.js';

export const MAX_PARTIAL_OUTPUT_TEXT_BYTES = 65_536;
export const MAX_PARTIAL_OUTPUT_REASONING_BYTES = 32_768;
export const MAX_PARTIAL_OUTPUT_BLOCKS = 64;

export type PartialOutputBlock =
  | { readonly type: 'text'; readonly text: string }
  | { readonly type: 'reasoning'; readonly text: string };

export type TurnPartialOutputDraft = {
  readonly text: string;
  readonly blocks: readonly PartialOutputBlock[];
  readonly requestRef: string;
  readonly attempt: number;
  readonly truncated: boolean;
};

export type TurnPartialOutput = TurnPartialOutputDraft & {
  readonly afterMessageIndex: number | null;
};

type BufferedBlock = {
  readonly type: 'text' | 'reasoning';
  readonly blockIndex: number;
  text: string;
};

/** Streaming-time bounded buffer for a single sampling attempt's visible text & reasoning deltas.
 *  Enforces independent `serializedInnerJsonBytes` caps (`64 KiB` text, `32 KiB` reasoning),
 *  a `64`-block ceiling, UTF-8/surrogate sanitization, and strict per-kind prefix monotonicity. */
export class PartialOutputBuffer {
  private readonly blocks: BufferedBlock[] = [];
  private readonly used: Record<'text' | 'reasoning', number> = { text: 0, reasoning: 0 };
  private readonly exhausted: Record<'text' | 'reasoning', boolean> = { text: false, reasoning: false };
  private truncated = false;

  constructor(
    private readonly requestRef: string,
    private readonly attempt: number,
  ) {}

  push(kind: 'text' | 'reasoning', blockIndex: number, rawText: string): void {
    if (kind !== 'text' && kind !== 'reasoning') return;
    if (!Number.isInteger(blockIndex) || blockIndex < 0) return;
    const clean = sanitizeUtf8String(rawText);
    if (clean.length === 0) return;

    if (this.exhausted[kind]) {
      this.truncated = true;
      return;
    }

    const last = this.blocks.length > 0 ? this.blocks[this.blocks.length - 1]! : undefined;
    const canMerge = last !== undefined && last.type === kind && last.blockIndex === blockIndex;
    if (!canMerge && this.blocks.length >= MAX_PARTIAL_OUTPUT_BLOCKS) {
      this.truncated = true;
      return;
    }

    const cap = kind === 'text' ? MAX_PARTIAL_OUTPUT_TEXT_BYTES : MAX_PARTIAL_OUTPUT_REASONING_BYTES;
    const remaining = cap - this.used[kind];
    const chunkBytes = serializedInnerJsonBytes(clean);

    let piece: string;
    let pieceBytes: number;
    if (chunkBytes <= remaining) {
      piece = clean;
      pieceBytes = chunkBytes;
    } else {
      this.truncated = true;
      this.exhausted[kind] = true;
      piece = serializedPrefix(clean, remaining);
      if (piece.length === 0) return;
      pieceBytes = serializedInnerJsonBytes(piece);
    }

    this.used[kind] += pieceBytes;
    if (canMerge) {
      last.text += piece;
    } else {
      this.blocks.push({ type: kind, blockIndex, text: piece });
    }
  }

  finalize(): TurnPartialOutputDraft | undefined {
    if (this.blocks.length === 0) return undefined;
    const blocks: PartialOutputBlock[] = this.blocks.map(b => ({ type: b.type, text: b.text }));
    let text = '';
    for (const block of blocks) {
      if (block.type === 'text') text += block.text;
    }
    return {
      text,
      blocks,
      requestRef: this.requestRef,
      attempt: this.attempt,
      truncated: this.truncated,
    };
  }
}

/** Bind a finalized partial-output draft to the conversation's post-cancel message count anchor. */
export function materializeTurnPartialOutput(
  draft: TurnPartialOutputDraft,
  messageCount: number,
): TurnPartialOutput {
  return {
    text: draft.text,
    blocks: draft.blocks.map(b => ({ type: b.type, text: b.text })),
    requestRef: draft.requestRef,
    attempt: draft.attempt,
    afterMessageIndex: messageCount > 0 ? messageCount - 1 : null,
    truncated: draft.truncated,
  };
}
