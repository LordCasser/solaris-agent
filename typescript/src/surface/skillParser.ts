/** Zero-dependency `agentskills.io` SKILL.md parser, single-directory parser, and bounded disk discovery (Layer 3). */
import { createHash } from 'node:crypto';
import { lstatSync, readdirSync, readFileSync } from 'node:fs';
import { basename, dirname, join, resolve } from 'node:path';
import {
  isValidSkillId,
  type DiscoveredSkill,
  type DiscoverSkillsOptions,
  type DiscoverSkillsResult,
  type ParsedSkill,
  type ParseSkillDirOptions,
  type ParseSkillDirResult,
  type ParseSkillMarkdownOptions,
  type ParseSkillMarkdownResult,
  type SkillDiscoveryDiagnostic,
  type SkillResourceEntry,
  type SkillResourceKind,
  type SkillValidationMode,
} from '../definitions/skill.js';
import { ServiceError } from '../errors/serviceError.js';

const DEFAULT_MAX_DEPTH = 6;
const DEFAULT_MAX_DIRECTORIES = 2000;
const DEFAULT_MAX_RESOURCES_PER_SKILL = 128;
const DEFAULT_IGNORE_DIRS = ['.git', 'node_modules', '__pycache__', '.venv', 'target'] as const;

const KNOWN_FRONTMATTER_KEYS = new Set([
  'name',
  'description',
  'license',
  'compatibility',
  'metadata',
  'allowed-tools',
]);

// Unicode lowercase letters (`\p{Ll}`), ASCII digits, and single non-edge hyphens.
const AGENT_SKILL_NAME_RE = /^(?!-)(?!.*--)(?:[\p{Ll}0-9]|-(?=[\p{Ll}0-9]))+$/u;
const NON_ASCII_RE = /[^\x00-\x7f]/;

const BLOCK_SCALAR_HEADER_RE = /^([|>])(?:([1-9])([+-])?|([+-])([1-9])?)?(?:[ \t]+#.*)?[ \t]*$/;
const TOP_KEY_RE = /^([A-Za-z0-9_-]+)[ \t]*:(?:[ \t]*(.*))?$/;
const DELIMITER_OPEN_RE = /^---[ \t]*$/;
const DELIMITER_CLOSE_RE = /^(?:---|\.\.\.)[ \t]*$/;

function asciiCompare(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

function leadingSpaces(line: string): number {
  let n = 0;
  while (n < line.length && line.charCodeAt(n) === 0x20) n += 1;
  return n;
}

function isBlankOrComment(line: string): boolean {
  const trimmed = line.trim();
  return trimmed.length === 0 || trimmed.startsWith('#');
}

function stripUnquotedInlineComment(raw: string): string {
  for (let i = 0; i < raw.length; i += 1) {
    if (raw.charCodeAt(i) === 0x23 /* # */ && i > 0 && (raw.charCodeAt(i - 1) === 0x20 || raw.charCodeAt(i - 1) === 0x09)) {
      return raw.slice(0, i).trimEnd();
    }
  }
  return raw.trimEnd();
}

function parseDoubleQuoted(raw: string): { readonly ok: true; readonly value: string } | { readonly ok: false; readonly message: string } {
  let out = '';
  let i = 1;
  while (i < raw.length) {
    const ch = raw[i]!;
    if (ch === '"') {
      const rest = raw.slice(i + 1).trim();
      if (rest.length > 0 && !rest.startsWith('#')) {
        return { ok: false, message: 'Unexpected trailing characters after double-quoted string.' };
      }
      return { ok: true, value: out };
    }
    if (ch === '\\') {
      i += 1;
      if (i >= raw.length) return { ok: false, message: 'Unterminated escape sequence in double-quoted string.' };
      const esc = raw[i]!;
      switch (esc) {
        case '"': out += '"'; break;
        case '\\': out += '\\'; break;
        case '/': out += '/'; break;
        case 'b': out += '\b'; break;
        case 'f': out += '\f'; break;
        case 'n': out += '\n'; break;
        case 'r': out += '\r'; break;
        case 't': out += '\t'; break;
        case '0': out += '\0'; break;
        case 'x': {
          const hex = raw.slice(i + 1, i + 3);
          if (!/^[0-9a-fA-F]{2}$/.test(hex)) return { ok: false, message: 'Invalid \\x escape.' };
          out += String.fromCharCode(parseInt(hex, 16));
          i += 2;
          break;
        }
        case 'u': {
          const hex = raw.slice(i + 1, i + 5);
          if (!/^[0-9a-fA-F]{4}$/.test(hex)) return { ok: false, message: 'Invalid \\u escape.' };
          out += String.fromCharCode(parseInt(hex, 16));
          i += 4;
          break;
        }
        case 'U': {
          const hex = raw.slice(i + 1, i + 9);
          if (!/^[0-9a-fA-F]{8}$/.test(hex)) return { ok: false, message: 'Invalid \\U escape.' };
          const cp = parseInt(hex, 16);
          if (cp > 0x10ffff) return { ok: false, message: 'Out-of-range \\U escape.' };
          out += String.fromCodePoint(cp);
          i += 8;
          break;
        }
        default:
          return { ok: false, message: `Unsupported escape sequence \\${esc}.` };
      }
      i += 1;
      continue;
    }
    out += ch;
    i += 1;
  }
  return { ok: false, message: 'Unterminated double-quoted string.' };
}

function parseSingleQuoted(raw: string): { readonly ok: true; readonly value: string } | { readonly ok: false; readonly message: string } {
  let out = '';
  let i = 1;
  while (i < raw.length) {
    const ch = raw[i]!;
    if (ch === "'") {
      if (raw[i + 1] === "'") {
        out += "'";
        i += 2;
        continue;
      }
      const rest = raw.slice(i + 1).trim();
      if (rest.length > 0 && !rest.startsWith('#')) {
        return { ok: false, message: 'Unexpected trailing characters after single-quoted string.' };
      }
      return { ok: true, value: out };
    }
    out += ch;
    i += 1;
  }
  return { ok: false, message: 'Unterminated single-quoted string.' };
}

function parseInlineScalar(raw: string): { readonly ok: true; readonly value: string } | { readonly ok: false; readonly message: string } {
  const trimmed = raw.trim();
  if (trimmed.length === 0) return { ok: true, value: '' };
  if (trimmed.startsWith('"')) return parseDoubleQuoted(trimmed);
  if (trimmed.startsWith("'")) return parseSingleQuoted(trimmed);
  return { ok: true, value: stripUnquotedInlineComment(trimmed) };
}

function foldBlockLines(lines: readonly string[]): string {
  // YAML folded scalar (`>`): single newlines between normal-indented lines fold into spaces;
  // blank lines and more-indented lines preserve newlines.
  const out: string[] = [];
  let i = 0;
  while (i < lines.length) {
    const line = lines[i]!;
    if (line === '') {
      let emptyCount = 0;
      while (i < lines.length && lines[i] === '') {
        emptyCount += 1;
        i += 1;
      }
      if (out.length > 0) {
        const prev = out[out.length - 1]!;
        const prevIndented = prev.startsWith(' ') || prev.startsWith('\t');
        const nextLine = i < lines.length ? lines[i]! : undefined;
        const nextIndented = nextLine !== undefined && (nextLine.startsWith(' ') || nextLine.startsWith('\t'));
        const newlines = prevIndented || nextIndented ? emptyCount + 1 : emptyCount;
        out.push('\n'.repeat(newlines));
      } else {
        out.push('\n'.repeat(emptyCount));
      }
      continue;
    }
    const isMoreIndented = line.startsWith(' ') || line.startsWith('\t');
    if (out.length > 0) {
      const prev = out[out.length - 1]!;
      if (!prev.endsWith('\n')) {
        const prevIndented = prev.startsWith(' ') || prev.startsWith('\t');
        out.push(isMoreIndented || prevIndented ? '\n' : ' ');
      }
    }
    out.push(line);
    i += 1;
  }
  return out.join('');
}

function parseBlockScalar(
  header: RegExpExecArray,
  lines: readonly string[],
  startIndex: number,
  parentIndent: number,
): { readonly ok: true; readonly value: string; readonly nextIndex: number } | { readonly ok: false; readonly message: string } {
  const style = header[1] as '|' | '>';
  const explicitIndentStr = header[2] ?? header[5];
  const chomp = (header[3] ?? header[4] ?? '') as '' | '-' | '+';
  const explicitIndent = explicitIndentStr !== undefined ? parseInt(explicitIndentStr, 10) : undefined;

  const rawBlockLines: string[] = [];
  let idx = startIndex;
  let blockIndent: number | undefined = explicitIndent !== undefined ? parentIndent + explicitIndent : undefined;

  while (idx < lines.length) {
    const line = lines[idx]!;
    if (line.trim().length === 0) {
      rawBlockLines.push(line);
      idx += 1;
      continue;
    }
    const indent = leadingSpaces(line);
    if (indent <= parentIndent) {
      break;
    }
    if (blockIndent === undefined) {
      blockIndent = indent;
    } else if (indent < blockIndent) {
      return { ok: false, message: 'Inconsistent indentation inside YAML block scalar.' };
    }
    rawBlockLines.push(line);
    idx += 1;
  }

  // Strip trailing empty lines for clip/strip, count them for keep.
  let trailingEmpty = 0;
  let contentEnd = rawBlockLines.length;
  while (contentEnd > 0 && rawBlockLines[contentEnd - 1]!.trim().length === 0) {
    trailingEmpty += 1;
    contentEnd -= 1;
  }

  if (contentEnd === 0) {
    if (chomp === '+') {
      return { ok: true, value: '\n'.repeat(trailingEmpty), nextIndex: idx };
    }
    return { ok: true, value: '', nextIndex: idx };
  }

  const effectiveIndent = blockIndent ?? parentIndent + 1;
  const contentLines = rawBlockLines.slice(0, contentEnd).map(l => {
    if (l.trim().length === 0) {
      return l.length > effectiveIndent ? l.slice(effectiveIndent) : '';
    }
    return l.slice(effectiveIndent);
  });

  const body = style === '|' ? contentLines.join('\n') : foldBlockLines(contentLines);
  let suffix = '\n';
  if (chomp === '-') suffix = '';
  else if (chomp === '+') suffix = '\n'.repeat(1 + trailingEmpty);
  return { ok: true, value: body + suffix, nextIndex: idx };
}

/** Parenthesis-depth-aware splitting of `allowed-tools` strings (e.g. `Bash(git status) Read` -> `["Bash(git status)", "Read"]`). */
export function splitAllowedTools(raw: string): string[] {
  const out: string[] = [];
  let current = '';
  let depth = 0;
  for (let i = 0; i < raw.length; i += 1) {
    const ch = raw[i]!;
    if (ch === '(') {
      depth += 1;
      current += ch;
    } else if (ch === ')') {
      depth = Math.max(0, depth - 1);
      current += ch;
    } else if ((ch === ' ' || ch === '\t') && depth === 0) {
      if (current.length > 0) {
        out.push(current);
        current = '';
      }
    } else {
      current += ch;
    }
  }
  if (current.length > 0) out.push(current);
  return out;
}

function splitFlowTopLevel(inner: string, delimiter: string): { readonly ok: true; readonly items: string[] } | { readonly ok: false; readonly message: string } {
  const items: string[] = [];
  let cur = '';
  let quote: '"' | "'" | null = null;
  let braceDepth = 0;
  let bracketDepth = 0;
  let parenDepth = 0;

  for (let i = 0; i < inner.length; i += 1) {
    const ch = inner[i]!;
    if (quote !== null) {
      cur += ch;
      if (quote === '"' && ch === '\\' && i + 1 < inner.length) {
        i += 1;
        cur += inner[i]!;
        continue;
      }
      if (quote === "'" && ch === "'" && inner[i + 1] === "'") {
        i += 1;
        cur += "'";
        continue;
      }
      if (ch === quote) quote = null;
      continue;
    }
    if (ch === '"' || ch === "'") {
      quote = ch;
      cur += ch;
      continue;
    }
    if (ch === '{') braceDepth += 1;
    else if (ch === '}') braceDepth -= 1;
    else if (ch === '[') bracketDepth += 1;
    else if (ch === ']') bracketDepth -= 1;
    else if (ch === '(') parenDepth += 1;
    else if (ch === ')') parenDepth -= 1;

    if (braceDepth < 0 || bracketDepth < 0 || parenDepth < 0) {
      return { ok: false, message: 'Unbalanced delimiter in YAML flow collection.' };
    }
    if (ch === delimiter && braceDepth === 0 && bracketDepth === 0 && parenDepth === 0) {
      items.push(cur);
      cur = '';
      continue;
    }
    cur += ch;
  }
  if (quote !== null || braceDepth !== 0 || bracketDepth !== 0 || parenDepth !== 0) {
    return { ok: false, message: 'Unterminated YAML flow collection or quote.' };
  }
  items.push(cur);
  return { ok: true, items };
}

/** Extract the inner text of a single-line YAML flow collection (`{...}` or `[...]`)
 *  respecting single/double quotes and allowing only whitespace or a `#` comment after the closing delimiter. */
function extractFlowCollection(
  raw: string,
  open: '{' | '[',
  close: '}' | ']',
): { readonly ok: true; readonly inner: string } | { readonly ok: false; readonly message: string } {
  const s = raw.trim();
  if (!s.startsWith(open)) {
    return { ok: false, message: `Expected YAML flow collection starting with ${open}.` };
  }
  let quote: '"' | "'" | null = null;
  let depth = 0;
  for (let i = 0; i < s.length; i += 1) {
    const ch = s[i]!;
    if (quote !== null) {
      if (quote === '"' && ch === '\\' && i + 1 < s.length) {
        i += 1;
        continue;
      }
      if (quote === "'" && ch === "'" && s[i + 1] === "'") {
        i += 1;
        continue;
      }
      if (ch === quote) quote = null;
      continue;
    }
    if (ch === '"' || ch === "'") {
      quote = ch;
      continue;
    }
    if (ch === open) {
      depth += 1;
    } else if (ch === close) {
      depth -= 1;
      if (depth === 0) {
        const trailing = s.slice(i + 1).trim();
        if (trailing.length > 0 && !trailing.startsWith('#')) {
          return { ok: false, message: 'Unexpected trailing content after YAML flow collection.' };
        }
        return { ok: true, inner: s.slice(1, i).trim() };
      }
    }
  }
  return { ok: false, message: 'Unterminated YAML flow collection.' };
}

function parseFlowMetadata(
  raw: string,
): { readonly ok: true; readonly map: Record<string, string> } | { readonly ok: false; readonly code: string; readonly message: string } {
  const extracted = extractFlowCollection(raw, '{', '}');
  if (!extracted.ok) {
    return { ok: false, code: 'invalid-metadata', message: 'metadata must be a key-value map of scalar strings.' };
  }
  const inner = extracted.inner;
  if (inner.length === 0) return { ok: true, map: {} };
  const split = splitFlowTopLevel(inner, ',');
  if (!split.ok) return { ok: false, code: 'invalid-metadata', message: split.message };
  const map: Record<string, string> = {};
  for (const rawEntry of split.items) {
    const entry = rawEntry.trim();
    if (entry.length === 0) continue;
    const colonIdx = findTopLevelColon(entry);
    if (colonIdx <= 0) {
      return { ok: false, code: 'invalid-metadata', message: 'Invalid entry inside inline metadata map.' };
    }
    const rawKey = entry.slice(0, colonIdx).trim();
    const rawVal = entry.slice(colonIdx + 1).trim();
    const parsedKey = parseInlineScalar(rawKey);
    if (!parsedKey.ok || parsedKey.value.length === 0) {
      return { ok: false, code: 'invalid-metadata', message: 'Invalid key inside inline metadata map.' };
    }
    if (rawVal.startsWith('{') || rawVal.startsWith('[')) {
      return { ok: false, code: 'invalid-metadata', message: `metadata.${parsedKey.value} must be a scalar string, not a nested collection.` };
    }
    const parsedVal = parseInlineScalar(rawVal);
    if (!parsedVal.ok) {
      return { ok: false, code: 'invalid-metadata', message: parsedVal.message };
    }
    map[parsedKey.value] = parsedVal.value;
  }
  return { ok: true, map };
}

function findTopLevelColon(text: string): number {
  let quote: '"' | "'" | null = null;
  for (let i = 0; i < text.length; i += 1) {
    const ch = text[i]!;
    if (quote !== null) {
      if (quote === '"' && ch === '\\') {
        i += 1;
        continue;
      }
      if (quote === "'" && ch === "'" && text[i + 1] === "'") {
        i += 1;
        continue;
      }
      if (ch === quote) quote = null;
      continue;
    }
    if (ch === '"' || ch === "'") {
      quote = ch;
      continue;
    }
    if (ch === ':') return i;
  }
  return -1;
}

function parseFlowStringList(raw: string): { readonly ok: true; readonly items: string[] } | { readonly ok: false; readonly message: string } {
  const extracted = extractFlowCollection(raw, '[', ']');
  if (!extracted.ok) {
    return { ok: false, message: 'Invalid YAML flow list.' };
  }
  const inner = extracted.inner;
  if (inner.length === 0) return { ok: true, items: [] };
  const split = splitFlowTopLevel(inner, ',');
  if (!split.ok) return split;
  const out: string[] = [];
  for (const item of split.items) {
    const t = item.trim();
    if (t.length === 0) continue;
    const parsed = parseInlineScalar(t);
    if (!parsed.ok) return parsed;
    if (parsed.value.trim().length > 0) out.push(parsed.value.trim());
  }
  return { ok: true, items: out };
}

function extractFrontmatter(lines: readonly string[]):
  | { readonly ok: true; readonly fmLines: readonly string[]; readonly bodyLines: readonly string[] }
  | { readonly ok: false; readonly code: string; readonly message: string } {
  if (lines.length === 0 || !DELIMITER_OPEN_RE.test(lines[0]!)) {
    return { ok: false, code: 'missing-frontmatter', message: 'SKILL.md must begin with a YAML frontmatter delimiter "---".' };
  }

  let idx = 1;
  let inBlockScalar = false;
  let blockParentIndent = 0;

  while (idx < lines.length) {
    const line = lines[idx]!;
    if (inBlockScalar) {
      if (line.trim().length === 0) {
        idx += 1;
        continue;
      }
      const indent = leadingSpaces(line);
      if (indent > blockParentIndent) {
        // Still inside indented block scalar — `---` here NEVER closes frontmatter!
        idx += 1;
        continue;
      }
      inBlockScalar = false;
    }

    if (DELIMITER_CLOSE_RE.test(line)) {
      return {
        ok: true,
        fmLines: lines.slice(1, idx),
        bodyLines: lines.slice(idx + 1),
      };
    }

    if (!isBlankOrComment(line)) {
      const indent = leadingSpaces(line);
      const trimmed = line.slice(indent);
      const colonIdx = findTopLevelColon(trimmed);
      if (colonIdx > 0) {
        const afterColon = trimmed.slice(colonIdx + 1).trim();
        if (BLOCK_SCALAR_HEADER_RE.test(afterColon)) {
          inBlockScalar = true;
          blockParentIndent = indent;
        }
      }
    }

    idx += 1;
  }

  return { ok: false, code: 'unclosed-frontmatter', message: 'YAML frontmatter is missing a closing "---" or "..." delimiter.' };
}

/** Parse one `SKILL.md` document string with zero third-party dependencies.
 *  Never throws on malformed YAML or frontmatter; reports all issues via structured `diagnostics`. */
export function parseSkillMarkdown(raw: string, options: ParseSkillMarkdownOptions = {}): ParseSkillMarkdownResult {
  const diagnostics: SkillDiscoveryDiagnostic[] = [];
  const validation: SkillValidationMode = options.validation ?? 'lenient';
  const strict = validation === 'strict';
  const diagPath = options.path;

  const pushDiag = (severity: 'warning' | 'error', code: string, message: string): void => {
    diagnostics.push({
      severity,
      code,
      message,
      ...(diagPath === undefined ? {} : { path: diagPath }),
    });
  };

  if (typeof raw !== 'string') {
    pushDiag('error', 'invalid-frontmatter', 'SKILL.md input must be a string.');
    return { skill: null, diagnostics };
  }

  // Strip optional UTF-8 BOM and normalize CRLF / CR to LF.
  let normalized = raw.startsWith('\uFEFF') ? raw.slice(1) : raw;
  normalized = normalized.replace(/\r\n/g, '\n').replace(/\r/g, '\n');
  const lines = normalized.split('\n');

  const extracted = extractFrontmatter(lines);
  if (!extracted.ok) {
    pushDiag('error', extracted.code, extracted.message);
    return { skill: null, diagnostics };
  }

  const { fmLines, bodyLines } = extracted;
  const seenKeys = new Set<string>();
  let name: string | undefined;
  let description: string | undefined;
  let license: string | undefined;
  let compatibility: string | undefined;
  let metadata: Record<string, string> | undefined;
  let allowedTools: string[] | undefined;

  let i = 0;
  while (i < fmLines.length) {
    const line = fmLines[i]!;
    if (isBlankOrComment(line)) {
      i += 1;
      continue;
    }
    if (leadingSpaces(line) > 0 || line.startsWith('\t')) {
      pushDiag('error', 'invalid-yaml', `Unexpected indentation at frontmatter line ${i + 2}.`);
      return { skill: null, diagnostics };
    }
    const match = TOP_KEY_RE.exec(line);
    if (match === null) {
      pushDiag('error', 'invalid-yaml', `Malformed frontmatter line ${i + 2}.`);
      return { skill: null, diagnostics };
    }

    const key = match[1]!;
    const restRaw = match[2] ?? '';
    const restTrimmed = restRaw.trim();

    if (seenKeys.has(key)) {
      pushDiag(strict ? 'error' : 'warning', 'duplicate-key', `Duplicate frontmatter key "${key}".`);
    }
    seenKeys.add(key);

    if (!KNOWN_FRONTMATTER_KEYS.has(key)) {
      pushDiag(strict ? 'error' : 'warning', 'unknown-field', `Unknown frontmatter field "${key}".`);
      // Skip any indented block or block scalar belonging to this unknown key.
      const blockMatch = BLOCK_SCALAR_HEADER_RE.exec(restTrimmed);
      i += 1;
      if (blockMatch !== null) {
        const res = parseBlockScalar(blockMatch, fmLines, i, 0);
        if (!res.ok) {
          pushDiag('error', 'invalid-yaml', res.message);
          return { skill: null, diagnostics };
        }
        i = res.nextIndex;
      } else {
        while (i < fmLines.length && (isBlankOrComment(fmLines[i]!) || leadingSpaces(fmLines[i]!) > 0)) {
          i += 1;
        }
      }
      continue;
    }

    if (key === 'metadata') {
      if (restTrimmed.length > 0 && !restTrimmed.startsWith('#')) {
        const flow = parseFlowMetadata(restTrimmed);
        if (!flow.ok) {
          pushDiag('error', flow.code, flow.message);
          return { skill: null, diagnostics };
        }
        metadata = flow.map;
        i += 1;
        continue;
      }
      // 1-level indented key: value map
      i += 1;
      const map: Record<string, string> = {};
      let mapIndent: number | undefined;
      while (i < fmLines.length) {
        const subLine = fmLines[i]!;
        if (isBlankOrComment(subLine)) {
          i += 1;
          continue;
        }
        if (subLine.startsWith('\t')) {
          pushDiag('error', 'invalid-metadata', 'Tabs are not permitted for indentation in metadata.');
          return { skill: null, diagnostics };
        }
        const subIndent = leadingSpaces(subLine);
        if (subIndent === 0) break;
        if (mapIndent === undefined) {
          mapIndent = subIndent;
        } else if (subIndent > mapIndent) {
          pushDiag('error', 'invalid-metadata', 'Nested mappings or lists are not permitted in metadata.');
          return { skill: null, diagnostics };
        } else if (subIndent < mapIndent) {
          pushDiag('error', 'invalid-metadata', 'Inconsistent indentation in metadata map.');
          return { skill: null, diagnostics };
        }
        const trimmedSub = subLine.slice(subIndent);
        if (trimmedSub.startsWith('- ') || trimmedSub === '-') {
          pushDiag('error', 'invalid-metadata', 'metadata must be a scalar string map, not a list.');
          return { skill: null, diagnostics };
        }
        const colonIdx = findTopLevelColon(trimmedSub);
        if (colonIdx <= 0) {
          pushDiag('error', 'invalid-metadata', 'Invalid entry inside metadata map.');
          return { skill: null, diagnostics };
        }
        const rawSubKey = trimmedSub.slice(0, colonIdx).trim();
        const rawSubVal = trimmedSub.slice(colonIdx + 1).trim();
        const parsedSubKey = parseInlineScalar(rawSubKey);
        if (!parsedSubKey.ok || parsedSubKey.value.length === 0) {
          pushDiag('error', 'invalid-metadata', 'Invalid metadata key.');
          return { skill: null, diagnostics };
        }
        const blockHeader = BLOCK_SCALAR_HEADER_RE.exec(rawSubVal);
        if (blockHeader !== null) {
          const blk = parseBlockScalar(blockHeader, fmLines, i + 1, subIndent);
          if (!blk.ok) {
            pushDiag('error', 'invalid-metadata', blk.message);
            return { skill: null, diagnostics };
          }
          map[parsedSubKey.value] = blk.value;
          i = blk.nextIndex;
          continue;
        }
        if (rawSubVal.startsWith('{') || rawSubVal.startsWith('[')) {
          pushDiag('error', 'invalid-metadata', `metadata.${parsedSubKey.value} must be a scalar string, not a nested collection.`);
          return { skill: null, diagnostics };
        }
        if (rawSubVal.length === 0 || rawSubVal.startsWith('#')) {
          // Check if next non-blank line is more indented (nested object/array -> reject!)
          let peek = i + 1;
          while (peek < fmLines.length && isBlankOrComment(fmLines[peek]!)) peek += 1;
          if (peek < fmLines.length && leadingSpaces(fmLines[peek]!) > subIndent) {
            pushDiag('error', 'invalid-metadata', `metadata.${parsedSubKey.value} must be a scalar string, not a nested block.`);
            return { skill: null, diagnostics };
          }
          map[parsedSubKey.value] = '';
          i += 1;
          continue;
        }
        const parsedSubVal = parseInlineScalar(rawSubVal);
        if (!parsedSubVal.ok) {
          pushDiag('error', 'invalid-metadata', parsedSubVal.message);
          return { skill: null, diagnostics };
        }
        map[parsedSubKey.value] = parsedSubVal.value;
        i += 1;
      }
      metadata = map;
      continue;
    }

    if (key === 'allowed-tools') {
      if (restTrimmed.length > 0 && !restTrimmed.startsWith('#')) {
        if (restTrimmed.startsWith('[')) {
          const parsedList = parseFlowStringList(restTrimmed);
          if (!parsedList.ok) {
            pushDiag('error', 'invalid-yaml', parsedList.message);
            return { skill: null, diagnostics };
          }
          allowedTools = parsedList.items;
          i += 1;
          continue;
        }
        const blockHeader = BLOCK_SCALAR_HEADER_RE.exec(restTrimmed);
        if (blockHeader !== null) {
          const blk = parseBlockScalar(blockHeader, fmLines, i + 1, 0);
          if (!blk.ok) {
            pushDiag('error', 'invalid-yaml', blk.message);
            return { skill: null, diagnostics };
          }
          allowedTools = splitAllowedTools(blk.value.replace(/\n/g, ' ').trim());
          i = blk.nextIndex;
          continue;
        }
        const parsed = parseInlineScalar(restTrimmed);
        if (!parsed.ok) {
          pushDiag('error', 'invalid-yaml', parsed.message);
          return { skill: null, diagnostics };
        }
        allowedTools = splitAllowedTools(parsed.value.trim());
        i += 1;
        continue;
      }
      // YAML block list `- ...`
      i += 1;
      const items: string[] = [];
      while (i < fmLines.length) {
        const subLine = fmLines[i]!;
        if (isBlankOrComment(subLine)) {
          i += 1;
          continue;
        }
        const subIndent = leadingSpaces(subLine);
        if (subIndent === 0 && !subLine.startsWith('- ')) break;
        const trimmedSub = subLine.trim();
        if (!trimmedSub.startsWith('- ')) {
          if (subIndent === 0) break;
          pushDiag('error', 'invalid-yaml', 'Invalid list item under allowed-tools.');
          return { skill: null, diagnostics };
        }
        const itemRaw = trimmedSub.slice(2).trim();
        const parsedItem = parseInlineScalar(itemRaw);
        if (!parsedItem.ok) {
          pushDiag('error', 'invalid-yaml', parsedItem.message);
          return { skill: null, diagnostics };
        }
        if (parsedItem.value.trim().length > 0) items.push(parsedItem.value.trim());
        i += 1;
      }
      allowedTools = items;
      continue;
    }

    // Scalar keys: `name`, `description`, `license`, `compatibility`
    let scalarVal: string;
    const blockHeader = BLOCK_SCALAR_HEADER_RE.exec(restTrimmed);
    if (blockHeader !== null) {
      const blk = parseBlockScalar(blockHeader, fmLines, i + 1, 0);
      if (!blk.ok) {
        pushDiag('error', 'invalid-yaml', blk.message);
        return { skill: null, diagnostics };
      }
      scalarVal = blk.value;
      i = blk.nextIndex;
    } else if (restTrimmed.length === 0 || restTrimmed.startsWith('#')) {
      scalarVal = '';
      i += 1;
    } else {
      const parsed = parseInlineScalar(restTrimmed);
      if (!parsed.ok) {
        pushDiag('error', 'invalid-yaml', parsed.message);
        return { skill: null, diagnostics };
      }
      scalarVal = parsed.value;
      i += 1;
    }

    if (key === 'name') name = scalarVal.trim();
    else if (key === 'description') description = scalarVal.trim();
    else if (key === 'license') license = scalarVal.trim();
    else if (key === 'compatibility') compatibility = scalarVal.trim();
  }

  // Validate `description` (required & non-empty in BOTH lenient and strict modes!)
  if (description === undefined || description.length === 0) {
    pushDiag('error', 'missing-description', 'Frontmatter "description" is required and must be non-empty.');
  } else if ([...description].length > 1024) {
    pushDiag(strict ? 'error' : 'warning', 'description-too-long', 'Frontmatter "description" exceeds 1024 characters.');
  }

  // Validate `name`
  if (name === undefined || name.length === 0) {
    if (options.dirName !== undefined && !strict) {
      pushDiag('warning', 'missing-name', `Frontmatter "name" is missing; falling back to directory name "${options.dirName}".`);
      name = options.dirName;
    } else {
      pushDiag(strict ? 'error' : 'warning', 'missing-name', 'Frontmatter "name" is missing.');
      name = undefined;
    }
  }
  if (name !== undefined) {
    const nameLen = [...name].length;
    if (nameLen < 1 || nameLen > 64 || !AGENT_SKILL_NAME_RE.test(name)) {
      pushDiag(
        strict ? 'error' : 'warning',
        'invalid-skill-name',
        `Skill name "${name}" violates agentskills.io naming rules (1-64 lowercase letters, digits, single hyphens).`,
      );
    }
    if (NON_ASCII_RE.test(name)) {
      pushDiag(
        'warning',
        'non-ascii-skill-name',
        `Skill name "${name}" contains non-ASCII characters; Solaris SKILL_ID requires pure ASCII.`,
      );
    }
    if (options.dirName !== undefined && name !== options.dirName) {
      pushDiag(
        strict ? 'error' : 'warning',
        'name-directory-mismatch',
        `Skill name "${name}" does not match parent directory name "${options.dirName}".`,
      );
    }
  }

  // Validate `compatibility`
  if (compatibility !== undefined) {
    const compatLen = [...compatibility].length;
    if (compatLen < 1 || compatLen > 500) {
      pushDiag(
        strict ? 'error' : 'warning',
        'invalid-compatibility',
        'Frontmatter "compatibility" must be 1-500 characters when present.',
      );
    }
    if (compatLen === 0) compatibility = undefined;
  }
  if (license !== undefined && license.length === 0) {
    license = undefined;
  }

  const body = bodyLines.join('\n').trim();
  if (body.length === 0) {
    pushDiag(strict ? 'error' : 'warning', 'empty-skill-body', 'SKILL.md body is empty.');
  }

  if (diagnostics.some(d => d.severity === 'error')) {
    return { skill: null, diagnostics };
  }

  const parsedSkill: ParsedSkill = {
    ...(name === undefined ? {} : { name }),
    description: description!,
    body,
    ...(license === undefined ? {} : { license }),
    ...(compatibility === undefined ? {} : { compatibility }),
    ...(metadata !== undefined && Object.keys(metadata).length > 0 ? { metadata } : {}),
    ...(allowedTools !== undefined && allowedTools.length > 0 ? { allowedTools } : {}),
  };
  return { skill: parsedSkill, diagnostics };
}

function classifyResourceKind(relPath: string): SkillResourceKind {
  const firstSegment = relPath.split('/')[0];
  if (firstSegment === 'scripts') return 'script';
  if (firstSegment === 'references') return 'reference';
  if (firstSegment === 'assets') return 'asset';
  return 'other';
}

function enumerateSkillResources(
  skillDir: string,
  ignoreSet: ReadonlySet<string>,
  maxResources: number,
  diagnostics: SkillDiscoveryDiagnostic[],
): { readonly resources: SkillResourceEntry[]; readonly truncated: boolean } {
  const collected: SkillResourceEntry[] = [];

  const walk = (absDir: string, relParts: readonly string[]): void => {
    let entries: string[];
    try {
      entries = readdirSync(absDir).sort(asciiCompare);
    } catch {
      diagnostics.push({
        severity: 'warning',
        code: 'unreadable-file',
        message: 'Failed to enumerate skill subdirectory.',
        path: absDir,
      });
      return;
    }
    for (const entry of entries) {
      if (relParts.length === 0 && entry === 'SKILL.md') continue;
      const fullPath = join(absDir, entry);
      let st;
      try {
        st = lstatSync(fullPath);
      } catch {
        diagnostics.push({
          severity: 'warning',
          code: 'unreadable-file',
          message: 'Failed to inspect resource entry.',
          path: fullPath,
        });
        continue;
      }
      if (st.isSymbolicLink()) {
        diagnostics.push({
          severity: 'warning',
          code: 'symlink-skipped',
          message: 'Skipped symbolic link inside skill directory.',
          path: fullPath,
        });
        continue;
      }
      if (st.isDirectory()) {
        if (ignoreSet.has(entry)) continue;
        walk(fullPath, [...relParts, entry]);
        continue;
      }
      if (st.isFile()) {
        const relPath = [...relParts, entry].join('/');
        collected.push({
          path: relPath,
          kind: classifyResourceKind(relPath),
          bytes: st.size,
        });
      }
    }
  };

  walk(skillDir, []);
  collected.sort((a, b) => asciiCompare(a.path, b.path));
  if (collected.length > maxResources) {
    diagnostics.push({
      severity: 'warning',
      code: 'resources-truncated',
      message: `Resource inventory exceeded limit (${maxResources}); truncated.`,
      path: skillDir,
    });
    return { resources: collected.slice(0, maxResources), truncated: true };
  }
  return { resources: collected, truncated: false };
}

/** Parse one skill directory containing exact `"SKILL.md"` and enumerate its non-symlink resources (zero resource reads).
 *  Throws `400 invalid-skill` if `dirPath` itself is missing, not a directory, or a symlink. */
export function parseSkillDir(dirPath: string, options: ParseSkillDirOptions = {}): ParseSkillDirResult {
  if (typeof dirPath !== 'string' || dirPath.trim().length === 0) {
    throw new ServiceError('invalid-skill', 400, { path: dirPath });
  }
  const resolvedDir = resolve(dirPath);
  let dirStat;
  try {
    dirStat = lstatSync(resolvedDir);
  } catch {
    throw new ServiceError('invalid-skill', 400, { path: resolvedDir, reason: 'dir-not-found' });
  }
  if (dirStat.isSymbolicLink() || !dirStat.isDirectory()) {
    throw new ServiceError('invalid-skill', 400, { path: resolvedDir, reason: 'not-a-directory' });
  }

  let entries: string[];
  try {
    entries = readdirSync(resolvedDir);
  } catch {
    return {
      skill: null,
      diagnostics: [{
        severity: 'error',
        code: 'unreadable-file',
        message: 'Failed to read skill directory entries.',
        path: resolvedDir,
      }],
    };
  }

  // Exact case-sensitive entry name check (even on case-insensitive APFS / NTFS!).
  if (!entries.includes('SKILL.md')) {
    return {
      skill: null,
      diagnostics: [{
        severity: 'error',
        code: 'missing-skill-file',
        message: 'Skill directory does not contain an exact "SKILL.md" file.',
        path: resolvedDir,
      }],
    };
  }

  const filePath = join(resolvedDir, 'SKILL.md');
  let fileStat;
  try {
    fileStat = lstatSync(filePath);
  } catch {
    return {
      skill: null,
      diagnostics: [{
        severity: 'error',
        code: 'unreadable-file',
        message: 'Failed to stat SKILL.md.',
        path: filePath,
      }],
    };
  }
  if (fileStat.isSymbolicLink()) {
    return {
      skill: null,
      diagnostics: [{
        severity: 'error',
        code: 'symlink-skipped',
        message: 'SKILL.md must be a regular file, not a symbolic link.',
        path: filePath,
      }],
    };
  }
  if (!fileStat.isFile()) {
    return {
      skill: null,
      diagnostics: [{
        severity: 'error',
        code: 'unreadable-file',
        message: 'SKILL.md is not a regular file.',
        path: filePath,
      }],
    };
  }

  let raw: string;
  try {
    raw = readFileSync(filePath, 'utf8');
  } catch {
    return {
      skill: null,
      diagnostics: [{
        severity: 'error',
        code: 'unreadable-file',
        message: 'Failed to read SKILL.md.',
        path: filePath,
      }],
    };
  }

  const dirName = basename(resolvedDir);
  const parsed = parseSkillMarkdown(raw, {
    validation: options.validation,
    dirName,
    path: filePath,
  });
  const diagnostics: SkillDiscoveryDiagnostic[] = [...parsed.diagnostics];
  if (parsed.skill === null) {
    return { skill: null, diagnostics };
  }

  const maxResources = options.maxResourcesPerSkill ?? DEFAULT_MAX_RESOURCES_PER_SKILL;
  if (!Number.isSafeInteger(maxResources) || maxResources < 0) {
    throw new ServiceError('invalid-skill', 400, { field: 'maxResourcesPerSkill' });
  }
  const ignoreSet = new Set<string>(DEFAULT_IGNORE_DIRS);
  const { resources, truncated } = enumerateSkillResources(resolvedDir, ignoreSet, maxResources, diagnostics);
  const resolvedName = parsed.skill.name ?? dirName;
  const resolvedId = options.id ?? resolvedName;
  const sha256 = createHash('sha256').update(parsed.skill.body, 'utf8').digest('hex');

  const discovered: DiscoveredSkill = {
    id: resolvedId,
    name: resolvedName,
    description: parsed.skill.description,
    ...(parsed.skill.whenToUse === undefined ? {} : { whenToUse: parsed.skill.whenToUse }),
    body: parsed.skill.body,
    ...(parsed.skill.license === undefined ? {} : { license: parsed.skill.license }),
    ...(parsed.skill.compatibility === undefined ? {} : { compatibility: parsed.skill.compatibility }),
    ...(parsed.skill.metadata === undefined ? {} : { metadata: parsed.skill.metadata }),
    ...(parsed.skill.allowedTools === undefined ? {} : { allowedTools: parsed.skill.allowedTools }),
    resources,
    resourcesTruncated: truncated,
    sha256,
    rootDir: options.rootDir !== undefined ? resolve(options.rootDir) : dirname(resolvedDir),
    skillDir: resolvedDir,
    filePath,
  };

  return { skill: discovered, diagnostics };
}

/** Bounded, symlink-safe multi-root Agent Skills disk discovery.
 *  Throws `400 invalid-skill-id` ONLY when `options.idPrefix` is invalid; missing roots emit `root-not-found` warnings. */
export function discoverSkills(
  roots: string | readonly string[],
  options: DiscoverSkillsOptions = {},
): DiscoverSkillsResult {
  const rootList = typeof roots === 'string' ? [roots] : [...roots];
  const validation: SkillValidationMode = options.validation ?? 'lenient';
  const idStrategy = options.idStrategy ?? 'relative-path';
  const onDuplicate = options.onDuplicate ?? 'first-wins';
  const maxDepth = options.maxDepth ?? DEFAULT_MAX_DEPTH;
  const maxDirectories = options.maxDirectories ?? DEFAULT_MAX_DIRECTORIES;
  const maxResourcesPerSkill = options.maxResourcesPerSkill ?? DEFAULT_MAX_RESOURCES_PER_SKILL;
  const ignoreSet = new Set<string>(options.ignoreDirs ?? DEFAULT_IGNORE_DIRS);

  if (options.idPrefix !== undefined) {
    if (!isValidSkillId(options.idPrefix)) {
      throw new ServiceError('invalid-skill-id', 400, { idPrefix: options.idPrefix });
    }
  }
  if (!Number.isSafeInteger(maxDepth) || maxDepth < 0) {
    throw new ServiceError('invalid-skill', 400, { field: 'maxDepth' });
  }
  if (!Number.isSafeInteger(maxDirectories) || maxDirectories < 1) {
    throw new ServiceError('invalid-skill', 400, { field: 'maxDirectories' });
  }
  if (!Number.isSafeInteger(maxResourcesPerSkill) || maxResourcesPerSkill < 0) {
    throw new ServiceError('invalid-skill', 400, { field: 'maxResourcesPerSkill' });
  }

  const diagnostics: SkillDiscoveryDiagnostic[] = [];
  const byId = new Map<string, DiscoveredSkill>();
  const order: string[] = [];
  let visitedDirs = 0;
  let dirLimitWarned = false;

  const scanRoot = (rootInput: string): void => {
    const resolvedRoot = resolve(rootInput);
    let rootStat;
    try {
      rootStat = lstatSync(resolvedRoot);
    } catch {
      diagnostics.push({
        severity: 'warning',
        code: 'root-not-found',
        message: 'Skill discovery root does not exist.',
        path: resolvedRoot,
      });
      return;
    }
    if (rootStat.isSymbolicLink()) {
      diagnostics.push({
        severity: 'warning',
        code: 'symlink-skipped',
        message: 'Skipped symbolic link root directory.',
        path: resolvedRoot,
      });
      return;
    }
    if (!rootStat.isDirectory()) {
      diagnostics.push({
        severity: 'warning',
        code: 'root-not-found',
        message: 'Skill discovery root is not a directory.',
        path: resolvedRoot,
      });
      return;
    }

    let rootEntries: string[];
    try {
      rootEntries = readdirSync(resolvedRoot).sort(asciiCompare);
    } catch {
      diagnostics.push({
        severity: 'warning',
        code: 'unreadable-file',
        message: 'Failed to enumerate skill discovery root.',
        path: resolvedRoot,
      });
      return;
    }

    if (rootEntries.includes('SKILL.md')) {
      diagnostics.push({
        severity: 'warning',
        code: 'root-skill-ignored',
        message: 'Root-level SKILL.md is ignored; place skills in named subdirectories.',
        path: join(resolvedRoot, 'SKILL.md'),
      });
    }

    const walk = (absDir: string, relParts: readonly string[], depth: number): void => {
      let entries: string[];
      if (depth === 0) {
        entries = rootEntries;
      } else {
        try {
          entries = readdirSync(absDir).sort(asciiCompare);
        } catch {
          diagnostics.push({
            severity: 'warning',
            code: 'unreadable-file',
            message: 'Failed to enumerate directory during skill discovery.',
            path: absDir,
          });
          return;
        }
      }

      for (const entry of entries) {
        const childPath = join(absDir, entry);
        let st;
        try {
          st = lstatSync(childPath);
        } catch {
          diagnostics.push({
            severity: 'warning',
            code: 'unreadable-file',
            message: 'Failed to stat entry during skill discovery.',
            path: childPath,
          });
          continue;
        }
        if (st.isSymbolicLink()) {
          diagnostics.push({
            severity: 'warning',
            code: 'symlink-skipped',
            message: 'Skipped symbolic link during skill discovery.',
            path: childPath,
          });
          continue;
        }
        if (!st.isDirectory()) continue;
        if (ignoreSet.has(entry)) continue;

        const nextDepth = depth + 1;
        if (nextDepth > maxDepth) {
          diagnostics.push({
            severity: 'warning',
            code: 'scan-limit-reached',
            message: `Directory exceeds maxDepth (${maxDepth}).`,
            path: childPath,
          });
          continue;
        }
        if (visitedDirs >= maxDirectories) {
          if (!dirLimitWarned) {
            dirLimitWarned = true;
            diagnostics.push({
              severity: 'warning',
              code: 'scan-limit-reached',
              message: `Directory scan reached maxDirectories (${maxDirectories}).`,
              path: childPath,
            });
          }
          return;
        }
        visitedDirs += 1;

        let subEntries: string[];
        try {
          subEntries = readdirSync(childPath).sort(asciiCompare);
        } catch {
          diagnostics.push({
            severity: 'warning',
            code: 'unreadable-file',
            message: 'Failed to read subdirectory entries.',
            path: childPath,
          });
          continue;
        }

        const nextRelParts = [...relParts, entry];
        if (subEntries.includes('SKILL.md')) {
          // Stop descending once a directory contains exact `"SKILL.md"`!
          const parsedDir = parseSkillDir(childPath, {
            validation,
            rootDir: resolvedRoot,
            maxResourcesPerSkill,
          });
          if (parsedDir.skill === null) {
            diagnostics.push(...parsedDir.diagnostics);
            continue;
          }

          // Enforce non-empty body in BOTH lenient and strict modes inside `discoverSkills`.
          if (parsedDir.skill.body.trim().length === 0) {
            let upgraded = false;
            for (const diag of parsedDir.diagnostics) {
              if (diag.code === 'empty-skill-body') {
                diagnostics.push({ ...diag, severity: 'error' });
                upgraded = true;
              } else {
                diagnostics.push(diag);
              }
            }
            if (!upgraded) {
              diagnostics.push({
                severity: 'error',
                code: 'empty-skill-body',
                message: 'Discovered skill body must be non-empty.',
                path: parsedDir.skill.filePath,
              });
            }
            continue;
          }

          diagnostics.push(...parsedDir.diagnostics);

          const rawId = idStrategy === 'name' ? parsedDir.skill.name : nextRelParts.join('/');
          const derivedId = options.idPrefix !== undefined ? `${options.idPrefix}/${rawId}` : rawId;
          if (!isValidSkillId(derivedId)) {
            diagnostics.push({
              severity: 'error',
              code: 'invalid-skill-id',
              message: `Derived skill id "${derivedId}" is not a valid ASCII SKILL_ID.`,
              path: parsedDir.skill.filePath,
              skillId: derivedId,
            });
            continue;
          }

          const skillWithId: DiscoveredSkill = {
            ...parsedDir.skill,
            id: derivedId,
          };

          if (byId.has(derivedId)) {
            if (onDuplicate === 'first-wins') {
              diagnostics.push({
                severity: 'warning',
                code: 'duplicate-skill-id',
                message: `Duplicate skill id "${derivedId}" ignored (first-wins).`,
                path: skillWithId.filePath,
                skillId: derivedId,
              });
              continue;
            }
            if (onDuplicate === 'last-wins') {
              diagnostics.push({
                severity: 'warning',
                code: 'duplicate-skill-id',
                message: `Duplicate skill id "${derivedId}" replaced previous entry (last-wins).`,
                path: skillWithId.filePath,
                skillId: derivedId,
              });
              byId.set(derivedId, skillWithId);
              continue;
            }
            diagnostics.push({
              severity: 'error',
              code: 'duplicate-skill-id',
              message: `Duplicate skill id "${derivedId}" rejected (onDuplicate: error).`,
              path: skillWithId.filePath,
              skillId: derivedId,
            });
            continue;
          }

          byId.set(derivedId, skillWithId);
          order.push(derivedId);
          continue;
        }

        walk(childPath, nextRelParts, nextDepth);
      }
    };

    walk(resolvedRoot, [], 0);
  };

  for (const root of rootList) {
    scanRoot(root);
  }

  return {
    skills: order.map(id => byId.get(id)!),
    diagnostics,
  };
}
