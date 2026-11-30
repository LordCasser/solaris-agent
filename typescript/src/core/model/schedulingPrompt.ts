/** Static async-scheduling system text, rendered from the packaged prompt asset.

    This guidance is a session-wide static prefix: every round of one
    conversation repeats it byte for byte, so the provider's prompt-prefix
    cache keeps hitting and a frozen request replays exactly the bytes the
    model first saw. Keeping the text in a packaged asset (`base.md`) makes
    that prefix reviewable as prose and lets wording ship without touching
    scheduler code, with `{{limit}}` standing for the conversation's
    concurrency limit. */
import { readFileSync } from 'node:fs';
import { join } from 'node:path';

const SCHEDULING = join(import.meta.dirname, '..', 'prompts', 'scheduling');

/** Raw asset texts, one read per file per process. Keyed by asset, never by rendered variant. */
const assets = new Map<string, string>();

/** The trimmed text of one packaged asset, read at most once per process. */
function asset(name: string): string {
  const cached = assets.get(name);
  if (cached !== undefined) return cached;
  const text = readFileSync(join(SCHEDULING, name), 'utf8').trim();
  assets.set(name, text);
  return text;
}

/** One asset rendered for this conversation's limit. Pure: the same limit yields the same bytes. */
function rendered(name: string, limit: number): string {
  return asset(name).replaceAll('{{limit}}', String(limit));
}

/** The unified static scheduling prefix rendered for `limit`. */
export function schedulingGuidance(limit: number): string {
  return rendered('base.md', limit);
}
