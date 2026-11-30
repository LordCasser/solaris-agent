/** Validated multimodal image content blocks, dimension extraction, and >8 KiB content-addressed `.bin` persistence. */
import { createHash, randomUUID } from 'node:crypto';
import { closeSync, fsyncSync, mkdirSync, openSync, readFileSync, renameSync, unlinkSync, writeSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { ServiceError } from '../../errors/serviceError.js';
import type {
  ImageMediaType,
  InputContentPart,
  ModelMessage,
  ModelMessagePart,
  StoredMessagePart,
} from '../../llm/types.js';
import { canPersist, isJsonObject, onlyKeys } from '../../util/json.js';

/** Raw image binaries at or below 8 KiB remain inline Base64; larger binaries persist to `<artifactsDir>/<sha256>.bin`. */
export const INLINE_IMAGE_BYTES = 8192;

/** Hard per-image raw binary size ceiling (20 MiB). */
export const MAX_IMAGE_BYTES = 20 * 1024 * 1024;

/** Maximum Base64 character length corresponding to 20 MiB raw bytes. */
const MAX_BASE64_CHARS = Math.ceil(MAX_IMAGE_BYTES / 3) * 4;

export const ALLOWED_IMAGE_MEDIA_TYPES: readonly ImageMediaType[] = [
  'image/png',
  'image/jpeg',
  'image/webp',
  'image/gif',
];

const SHA256_HEX = /^[0-9a-f]{64}$/;
const STRICT_BASE64 = /^[A-Za-z0-9+/]+={0,2}$/;

export type ValidatedImageData = {
  readonly mediaType: ImageMediaType;
  readonly bytes: Buffer;
  readonly sha256: string;
  readonly canonicalBase64: string;
  readonly width?: number;
  readonly height?: number;
};

export type ValidatedContentPart =
  | { readonly type: 'text'; readonly text: string }
  | ({ readonly type: 'image' } & ValidatedImageData);

function invalidImage(): ServiceError {
  return new ServiceError('invalid-image', 400);
}

function sha256Hex(bytes: Buffer): string {
  return createHash('sha256').update(bytes).digest('hex');
}

function syncDirectory(dirPath: string): void {
  if (process.platform === 'win32') return;
  const fd = openSync(dirPath, 'r');
  try {
    fsyncSync(fd);
  } finally {
    closeSync(fd);
  }
}

function parsePngHeader(bytes: Buffer): { valid: boolean; width?: number; height?: number } {
  if (bytes.length < 24) return { valid: false };
  if (
    bytes[0] !== 0x89
    || bytes[1] !== 0x50
    || bytes[2] !== 0x4e
    || bytes[3] !== 0x47
    || bytes[4] !== 0x0d
    || bytes[5] !== 0x0a
    || bytes[6] !== 0x1a
    || bytes[7] !== 0x0a
  ) {
    return { valid: false };
  }
  if (bytes.subarray(12, 16).toString('ascii') !== 'IHDR') {
    return { valid: false };
  }
  const width = bytes.readUInt32BE(16);
  const height = bytes.readUInt32BE(20);
  if (width === 0 || height === 0) return { valid: false };
  return { valid: true, width, height };
}

function parseGifHeader(bytes: Buffer): { valid: boolean; width?: number; height?: number } {
  if (bytes.length < 10) return { valid: false };
  const sig = bytes.subarray(0, 6).toString('ascii');
  if (sig !== 'GIF87a' && sig !== 'GIF89a') return { valid: false };
  const width = bytes.readUInt16LE(6);
  const height = bytes.readUInt16LE(8);
  if (width === 0 || height === 0) return { valid: false };
  return { valid: true, width, height };
}

const JPEG_SOF_MARKERS = new Set([
  0xc0, 0xc1, 0xc2, 0xc3, 0xc5, 0xc6, 0xc7,
  0xc9, 0xca, 0xcb, 0xcd, 0xce, 0xcf,
]);

function parseJpegHeader(bytes: Buffer): { valid: boolean; width?: number; height?: number } {
  if (bytes.length < 4 || bytes[0] !== 0xff || bytes[1] !== 0xd8 || bytes[2] !== 0xff) {
    return { valid: false };
  }
  let pos = 2;
  while (pos + 1 < bytes.length) {
    if (bytes[pos] !== 0xff) break;
    while (pos < bytes.length && bytes[pos] === 0xff) pos += 1;
    if (pos >= bytes.length) break;
    const marker = bytes[pos]!;
    pos += 1;
    if (marker === 0xd9 || marker === 0xda) break;
    if (marker === 0xd8 || marker === 0x01 || (marker >= 0xd0 && marker <= 0xd7)) continue;
    if (pos + 2 > bytes.length) break;
    const segLen = bytes.readUInt16BE(pos);
    if (segLen < 2 || pos + segLen > bytes.length) break;
    if (JPEG_SOF_MARKERS.has(marker)) {
      if (segLen < 7) return { valid: false };
      const height = bytes.readUInt16BE(pos + 3);
      const width = bytes.readUInt16BE(pos + 5);
      if (width === 0 || height === 0) return { valid: false };
      return { valid: true, width, height };
    }
    pos += segLen;
  }
  return { valid: false };
}

function parseWebpHeader(bytes: Buffer): { valid: boolean; width?: number; height?: number } {
  if (bytes.length < 16) return { valid: false };
  if (bytes.subarray(0, 4).toString('ascii') !== 'RIFF' || bytes.subarray(8, 12).toString('ascii') !== 'WEBP') {
    return { valid: false };
  }
  const chunkTag = bytes.subarray(12, 16).toString('ascii');
  if (chunkTag === 'VP8 ') {
    if (bytes.length < 30 || bytes[23] !== 0x9d || bytes[24] !== 0x01 || bytes[25] !== 0x2a) {
      return { valid: false };
    }
    const width = bytes.readUInt16LE(26) & 0x3fff;
    const height = bytes.readUInt16LE(28) & 0x3fff;
    if (width === 0 || height === 0) return { valid: false };
    return { valid: true, width, height };
  }
  if (chunkTag === 'VP8L') {
    if (bytes.length < 25 || bytes[20] !== 0x2f) {
      return { valid: false };
    }
    const b0 = bytes[21]!;
    const b1 = bytes[22]!;
    const b2 = bytes[23]!;
    const b3 = bytes[24]!;
    const width = 1 + (((b1 & 0x3f) << 8) | b0);
    const height = 1 + (((b3 & 0x0f) << 10) | (b2 << 2) | ((b1 & 0xc0) >> 6));
    return { valid: true, width, height };
  }
  if (chunkTag === 'VP8X') {
    if (bytes.length < 30) {
      return { valid: false };
    }
    const width = 1 + (bytes[24]! | (bytes[25]! << 8) | (bytes[26]! << 16));
    const height = 1 + (bytes[27]! | (bytes[28]! << 8) | (bytes[29]! << 16));
    return { valid: true, width, height };
  }
  return { valid: false };
}

/** Validate one inline Base64 image part without performing any disk I/O. */
export function validateImageInputPart(part: unknown): ValidatedImageData {
  if (!isJsonObject(part)) throw invalidImage();
  // Reject external URL fields (`url`, `image_url`, etc.) explicitly with `invalid-image`.
  onlyKeys(part, ['type', 'mediaType', 'data'], 'invalid-image');
  if (part.type !== 'image') throw invalidImage();
  const mediaType = part.mediaType;
  if (typeof mediaType !== 'string' || !(ALLOWED_IMAGE_MEDIA_TYPES as readonly string[]).includes(mediaType)) {
    throw invalidImage();
  }
  if (typeof part.data !== 'string') throw invalidImage();
  const cleaned = part.data.replace(/[\r\n\t ]+/g, '');
  if (
    cleaned.length === 0
    || cleaned.startsWith('http://')
    || cleaned.startsWith('https://')
    || cleaned.startsWith('data:')
    || cleaned.length % 4 !== 0
    || cleaned.length > MAX_BASE64_CHARS
    || !STRICT_BASE64.test(cleaned)
  ) {
    throw invalidImage();
  }

  const bytes = Buffer.from(cleaned, 'base64');
  if (bytes.length === 0 || bytes.length > MAX_IMAGE_BYTES) {
    throw invalidImage();
  }
  const canonicalBase64 = bytes.toString('base64');
  if (canonicalBase64 !== cleaned) {
    throw invalidImage();
  }

  const typedMedia = mediaType as ImageMediaType;
  const header = typedMedia === 'image/png'
    ? parsePngHeader(bytes)
    : typedMedia === 'image/gif'
      ? parseGifHeader(bytes)
      : typedMedia === 'image/jpeg'
        ? parseJpegHeader(bytes)
        : parseWebpHeader(bytes);
  if (!header.valid) {
    throw invalidImage();
  }

  return {
    mediaType: typedMedia,
    bytes,
    sha256: sha256Hex(bytes),
    canonicalBase64,
    ...(header.width !== undefined && header.height !== undefined
      ? { width: header.width, height: header.height }
      : {}),
  };
}

/** Validate an array of `InputContentPart` items (zero disk I/O; safe for Stage 1 Directive reduction). */
export function validateInputContentParts(
  rawParts: unknown,
  options?: { readonly allowEmpty?: boolean; readonly structureErrorCode?: string },
): {
  readonly text: string;
  readonly parts: readonly ValidatedContentPart[];
  readonly hasImages: boolean;
} {
  const errCode = options?.structureErrorCode ?? 'invalid-directive';
  if (!Array.isArray(rawParts)) {
    throw new ServiceError(errCode, 400);
  }
  if (rawParts.length === 0 && options?.allowEmpty !== true) {
    throw new ServiceError(errCode, 400, { reason: 'empty-content-parts' });
  }

  const validated: ValidatedContentPart[] = [];
  const textSegments: string[] = [];
  let hasImages = false;

  for (const item of rawParts) {
    if (!isJsonObject(item) || typeof item.type !== 'string') {
      throw new ServiceError(errCode, 400, { reason: 'invalid-content-part' });
    }
    if (item.type === 'text') {
      onlyKeys(item, ['type', 'text'], errCode);
      if (typeof item.text !== 'string' || !canPersist(item.text)) {
        throw new ServiceError(errCode, 400, { reason: 'invalid-text-part' });
      }
      textSegments.push(item.text);
      validated.push({ type: 'text', text: item.text });
    } else if (item.type === 'image') {
      const img = validateImageInputPart(item);
      hasImages = true;
      validated.push({ type: 'image', ...img });
    } else {
      throw new ServiceError(errCode, 400, { reason: 'unknown-content-part-type' });
    }
  }

  const joinedText = textSegments.join('');
  if (!hasImages && joinedText.length === 0 && options?.allowEmpty !== true) {
    throw new ServiceError(errCode, 400, { reason: 'empty-message' });
  }

  return {
    text: joinedText,
    parts: validated,
    hasImages,
  };
}

/** Atomically write raw binary image bytes (`> 8 KiB`) to `<artifactsDir>/<sha256>.bin` (`temp` + `fsync` + `rename`). */
export function writeImageBinaryArtifact(artifactsDir: string, sha256: string, bytes: Buffer): void {
  const target = join(artifactsDir, `${sha256}.bin`);
  let temporary: string | undefined;
  try {
    mkdirSync(artifactsDir, { recursive: true });
    let existingFd: number | undefined;
    try {
      existingFd = openSync(target, 'r');
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
    }
    if (existingFd !== undefined) {
      try {
        const existingBytes = readFileSync(existingFd);
        if (existingBytes.length !== bytes.length || sha256Hex(existingBytes) !== sha256) {
          throw new Error('corrupt existing image binary artifact');
        }
        if (process.platform !== 'win32') fsyncSync(existingFd);
      } finally {
        closeSync(existingFd);
      }
    } else {
      temporary = join(dirname(target), `.image-${randomUUID()}.tmp`);
      const fd = openSync(temporary, 'wx');
      try {
        let offset = 0;
        while (offset < bytes.length) {
          offset += writeSync(fd, bytes, offset);
        }
        fsyncSync(fd);
      } finally {
        closeSync(fd);
      }
      renameSync(temporary, target);
      temporary = undefined;
    }
    syncDirectory(artifactsDir);
  } catch {
    throw new ServiceError('storage-failed', 503);
  } finally {
    if (temporary !== undefined) {
      try {
        unlinkSync(temporary);
      } catch {
        throw new ServiceError('storage-failed', 503);
      }
    }
  }
}

/** Read and SHA-256 verify `<artifactsDir>/<artifactRef>.bin`. */
export function readImageBinaryArtifact(artifactsDir: string, artifactRef: string, expectedBytes?: number): Buffer {
  if (!SHA256_HEX.test(artifactRef)) {
    throw new ServiceError('artifact-not-found', 503);
  }
  let data: Buffer;
  try {
    data = readFileSync(join(artifactsDir, `${artifactRef}.bin`));
  } catch {
    throw new ServiceError('artifact-unavailable', 503);
  }
  if (sha256Hex(data) !== artifactRef) {
    throw new ServiceError('corrupt-session', 503);
  }
  if (expectedBytes !== undefined && data.length !== expectedBytes) {
    throw new ServiceError('corrupt-session', 503);
  }
  return data;
}

/** Materialize validated content parts into durable `StoredMessagePart[]` (`> 8 KiB` images stored in `<artifactsDir>/<sha256>.bin`). */
export function persistValidatedParts(
  parts: readonly ValidatedContentPart[],
  artifactsDir: string,
): StoredMessagePart[] {
  const out: StoredMessagePart[] = [];
  for (const part of parts) {
    if (part.type === 'text') {
      out.push({ type: 'text', text: part.text });
      continue;
    }
    const dims = part.width !== undefined && part.height !== undefined
      ? { width: part.width, height: part.height }
      : {};
    if (part.bytes.length <= INLINE_IMAGE_BYTES) {
      out.push({
        type: 'image',
        mediaType: part.mediaType,
        bytes: part.bytes.length,
        sha256: part.sha256,
        data: part.canonicalBase64,
        ...dims,
      });
    } else {
      writeImageBinaryArtifact(artifactsDir, part.sha256, part.bytes);
      out.push({
        type: 'image',
        mediaType: part.mediaType,
        bytes: part.bytes.length,
        artifactRef: part.sha256,
        ...dims,
      });
    }
  }
  return out;
}

/** Validate and persist tool `toModelParts` output in one step. */
export function persistToolModelParts(
  rawParts: readonly InputContentPart[],
  artifactsDir: string,
): {
  readonly text: string;
  readonly parts: StoredMessagePart[];
  readonly hasImages: boolean;
} {
  const validated = validateInputContentParts(rawParts, {
    allowEmpty: false,
    structureErrorCode: 'invalid-tool-result',
  });
  return {
    text: validated.text,
    parts: persistValidatedParts(validated.parts, artifactsDir),
    hasImages: validated.hasImages,
  };
}

/** Format a deterministic text placeholder when an active model does not support `'image'` input modality. */
export function formatOmittedImagePlaceholder(part: Extract<ModelMessagePart, { type: 'image' }>): string {
  const rawRef = part.artifactRef ?? part.sha256 ?? 'inline';
  const ref12 = rawRef.slice(0, 12);
  const byteCount = part.bytes ?? (typeof part.data === 'string' ? Buffer.from(part.data, 'base64').length : 0);
  return `[Image omitted: ${part.mediaType}, ${byteCount} bytes, ref=${ref12}; active model does not support image input]`;
}

/** Resolve message `parts` right before outbound wire send:
 *  - When `supportsImage` is `true`, hydrates `<artifactsDir>/<artifactRef>.bin` (verifying SHA-256) into `data`.
 *  - When `supportsImage` is `false`, losslessly degrades historical image blocks to structured text placeholders. */
export function resolveModelMessagesModalities(
  messages: readonly ModelMessage[],
  supportsImage: boolean,
  artifactsDir?: string,
): ModelMessage[] {
  let changed = false;
  const out = messages.map((msg): ModelMessage => {
    if ((msg.role !== 'user' && msg.role !== 'tool') || msg.parts === undefined || msg.parts.length === 0) {
      return msg;
    }
    const hasAnyImage = msg.parts.some(p => p.type === 'image');
    if (!hasAnyImage) return msg;

    changed = true;
    if (!supportsImage) {
      const segments: string[] = [];
      let sawTextPart = false;
      for (const part of msg.parts) {
        if (part.type === 'text') {
          sawTextPart = true;
          if (part.text.length > 0) segments.push(part.text);
        } else {
          segments.push(formatOmittedImagePlaceholder(part));
        }
      }
      if (!sawTextPart && msg.content.length > 0) {
        segments.unshift(msg.content);
      }
      const { parts: _parts, ...rest } = msg;
      return {
        ...rest,
        content: segments.join('\n'),
      } as ModelMessage;
    }

    const hydratedParts: ModelMessagePart[] = msg.parts.map(part => {
      if (part.type === 'text') return { type: 'text', text: part.text };
      if (typeof part.data === 'string' && part.data !== '') {
        return { ...part };
      }
      if (typeof part.artifactRef === 'string' && part.artifactRef !== '') {
        if (artifactsDir === undefined) {
          throw new ServiceError('artifact-unavailable', 503);
        }
        const buf = readImageBinaryArtifact(artifactsDir, part.artifactRef, part.bytes);
        return {
          ...part,
          data: buf.toString('base64'),
        };
      }
      throw new ServiceError('invalid-image', 400);
    });

    return {
      ...msg,
      parts: hydratedParts,
    };
  });

  return changed ? out : [...messages];
}
