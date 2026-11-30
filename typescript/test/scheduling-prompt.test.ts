/** Packaged scheduling system text: `{{limit}}` rendering and the fixed byte budget.

    The unified async-scheduling guidance is the session-stable part of the
    system prefix, rendered from `scheduling/base.md` through
    [scheduleProjection.ts](../src/runtime/scheduler/scheduleProjection.ts). It states
    overlap concurrency, batching independent calls, interim ACKs, and automatic
    `tool_scheduling_results` delivery without injecting orchestration fields. */
import assert from 'node:assert/strict';
import test from 'node:test';
import { schedulingGuidance } from '../src/runtime/scheduler/scheduleProjection.js';

/** The repo's documented prompt-size proxy: 4 UTF-8 bytes per token. */
const BYTES_PER_TOKEN = 4;
/** Unified base asset budget: ≤80 tokens (320 UTF-8 bytes). */
const BASE_BYTES = 80 * BYTES_PER_TOKEN;

test('schedulingGuidance renders the limit and leaves no placeholder behind', () => {
  const text = schedulingGuidance(6);
  assert.ok(!text.includes('{{limit}}'), 'must render every placeholder');
  assert.ok(text.includes('capped at 6'), 'must carry the supplied limit');
});

test('unified guidance states overlap facts only and omits schema-injected control vocabulary', () => {
  const text = schedulingGuidance(4);
  for (const term of ['background_task', 'queue_id', 'force_serial', 'taskIds', 'wait']) {
    assert.ok(!text.includes(term), `unified guidance must not mention ${term}`);
  }
  assert.ok(!text.includes('{'), 'unified guidance must not carry a JSON example');
  assert.ok(text.includes('tool_scheduling_results'), 'unified guidance names the late-result message');
});

test('two consecutive calls render identical text and distinct limits differ', () => {
  assert.equal(schedulingGuidance(8), schedulingGuidance(8));
  assert.notEqual(schedulingGuidance(4), schedulingGuidance(8));
});

test('base asset stays inside its 80-token byte budget after substitution', () => {
  for (const limit of [1, 9]) {
    const text = schedulingGuidance(limit);
    assert.ok(Buffer.byteLength(text, 'utf8') <= BASE_BYTES, `base guidance must stay within ${BASE_BYTES} bytes`);
  }
});
