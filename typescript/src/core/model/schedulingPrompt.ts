/** Static async-scheduling system text, assembled from the packaged prompt assets.

    This guidance is a session-wide static prefix: every round of one
    conversation repeats it byte for byte, so the provider's prompt-prefix
    cache keeps hitting and a frozen request replays exactly the bytes the
    model first saw. Keeping the text in packaged assets instead of TypeScript
    literals makes that prefix reviewable as prose, lets a wording change ship
    without touching scheduler code, and keeps the control tool's schema the
    single source for its own parameter names, types and argument example: the
    control supplement only says when to use an action, never how to spell it.

    The two capability tiers of the experiment each read their own asset, with
    `{{limit}}` standing for the conversation's concurrency limit:

    - `base.md` — the lightweight tier: concurrent overlap, one declaration
      batch, the meaning of an unfinished ACK and late-result delivery.
    - `control.md` — appended after `base.md` for the full tier: queue order,
      the transport barrier and when a single explicit wait is allowed. */
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import type { ToolSchedulingMode } from '../../definitions/interactiveChannel.js';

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

/** The static scheduling prefix of one capability tier: `overlap` renders the base asset,
    `control` appends the orchestration supplement after the same base text. */
export function schedulingGuidance(limit: number, mode: ToolSchedulingMode): string {
  const base = rendered('base.md', limit);
  return mode === 'overlap' ? base : `${base}\n\n${rendered('control.md', limit)}`;
}
