/** Layer 4: Indivisible ContextUnit derivation, deterministic CompactionPlan validation, and 0-call unit recall. */
import assert from 'node:assert/strict';
import test from 'node:test';
import { deriveContextUnits, projectEffectiveMessages } from '../src/runtime/context/units.js';
import { validateAndMaterializePlan } from '../src/runtime/context/compactionPlan.js';
import { executeRecallContext, parseRecallArguments } from '../src/runtime/context/recall.js';
import type { StoredMessage } from '../src/records/conversation.js';

function makeRawHistory(): StoredMessage[] {
  const t = '2026-11-29T00:00:00.000Z';
  return [
    { index: 0, role: 'user', content: 'A'.repeat(600), createdAt: t },
    {
      index: 1,
      role: 'assistant',
      content: 'Calling two tools',
      toolCalls: [
        { callRef: 'cr1', id: 'tc1', name: 'search', arguments: '{"q":"one"}' },
        { callRef: 'cr2', id: 'tc2', name: 'search', arguments: '{"q":"two"}' },
      ],
      createdAt: t,
    },
    { index: 2, role: 'tool', content: 'R1: ' + 'X'.repeat(500), callRef: 'cr1', callId: 'tc1', name: 'search', isError: false, createdAt: t },
    { index: 3, role: 'tool', content: 'R2: ' + 'Y'.repeat(500), callRef: 'cr2', callId: 'tc2', name: 'search', isError: false, createdAt: t },
    { index: 4, role: 'assistant', content: 'Final answer 1: ' + 'Z'.repeat(300), createdAt: t },
    { index: 5, role: 'user', content: 'Follow-up question', createdAt: t },
    { index: 6, role: 'assistant', content: 'Recent answer to keep verbatim', createdAt: t },
  ];
}

test('deriveContextUnits binds assistant(toolCalls) + all tool receipts into one indivisible tool_step and excludes open trailing calls', () => {
  const raw = makeRawHistory();
  const snap = deriveContextUnits(raw, null, i => i + 10);
  assert.equal(snap.units.length, 5);
  assert.deepEqual(snap.units.map(u => [u.unitId, u.kind, u.startMsgIndex, u.endMsgIndex]), [
    ['u_1', 'user_input', 0, 0],
    ['u_2', 'tool_step', 1, 3],
    ['u_3', 'assistant_reply', 4, 4],
    ['u_4', 'user_input', 5, 5],
    ['u_5', 'assistant_reply', 6, 6],
  ]);
  assert.equal(snap.snapshotMsgIndex, 6);
  assert.equal(snap.snapshotSeq, 16);

  // Add an unclosed trailing assistant(toolCalls) with only 1 of 2 receipts -> excluded from closed units!
  const withOpen: StoredMessage[] = [
    ...raw,
    {
      index: 7,
      role: 'assistant',
      content: '',
      toolCalls: [
        { callRef: 'cr3', id: 'tc3', name: 'search', arguments: '{}' },
        { callRef: 'cr4', id: 'tc4', name: 'search', arguments: '{}' },
      ],
      createdAt: '2026-11-29T00:00:01.000Z',
    },
    { index: 8, role: 'tool', content: 'partial', callRef: 'cr3', callId: 'tc3', name: 'search', isError: false, createdAt: '2026-11-29T00:00:01.000Z' },
  ];
  const snapOpen = deriveContextUnits(withOpen, null, i => i + 10);
  assert.equal(snapOpen.units.length, 5);
  assert.equal(snapOpen.snapshotMsgIndex, 6);
});

test('validateAndMaterializePlan enforces exact contiguous partition, >=1 compact span, non-empty summary, and net token reduction', () => {
  const raw = makeRawHistory();
  const snap = deriveContextUnits(raw, null, i => i + 10);
  const base = {
    conversationId: 'main',
    branchId: 'b1',
    units: snap.units,
    coveredThroughSeq: snap.snapshotSeq,
    parentViewId: null,
  };

  // Rejects gap (u_2 missing)
  assert.equal(
    validateAndMaterializePlan({
      ...base,
      candidatePlan: {
        spans: [
          { action: 'compact', startUnitId: 'u_1', endUnitId: 'u_1', summary: 's' },
          { action: 'keep', startUnitId: 'u_3', endUnitId: 'u_5' },
        ],
      },
    }).ok,
    false,
  );

  // Rejects overlap (u_2 covered twice)
  assert.equal(
    validateAndMaterializePlan({
      ...base,
      candidatePlan: {
        spans: [
          { action: 'compact', startUnitId: 'u_1', endUnitId: 'u_2', summary: 's' },
          { action: 'keep', startUnitId: 'u_2', endUnitId: 'u_5' },
        ],
      },
    }).ok,
    false,
  );

  // Rejects all-keep (zero compact spans)
  assert.equal(
    validateAndMaterializePlan({
      ...base,
      candidatePlan: { spans: [{ action: 'keep', startUnitId: 'u_1', endUnitId: 'u_5' }] },
    }).ok,
    false,
  );

  // Rejects empty summary
  assert.equal(
    validateAndMaterializePlan({
      ...base,
      candidatePlan: {
        spans: [
          { action: 'compact', startUnitId: 'u_1', endUnitId: 'u_3', summary: '   ' },
          { action: 'keep', startUnitId: 'u_4', endUnitId: 'u_5' },
        ],
      },
    }).ok,
    false,
  );

  // Rejects non-reducing bloated summary (afterTokens >= beforeTokens)
  assert.equal(
    validateAndMaterializePlan({
      ...base,
      candidatePlan: {
        spans: [
          { action: 'compact', startUnitId: 'u_1', endUnitId: 'u_3', summary: 'BLOAT'.repeat(1000) },
          { action: 'keep', startUnitId: 'u_4', endUnitId: 'u_5' },
        ],
      },
    }).ok,
    false,
  );

  // Accepts valid selective plan (compact u_1..u_3, keep u_4..u_5)
  const valid = validateAndMaterializePlan({
    ...base,
    candidatePlan: {
      spans: [
        { action: 'compact', startUnitId: 'u_1', endUnitId: 'u_3', summary: 'Searched one & two; summarized result.', preservedRefs: ['cr1'] },
        { action: 'keep', startUnitId: 'u_4', endUnitId: 'u_5' },
      ],
    },
  });
  assert.equal(valid.ok, true);
  if (!valid.ok) return;
  assert.ok(valid.view.afterTokens < valid.view.beforeTokens);
  assert.equal(valid.view.coveredThroughMsgIndex, 6);

  // Lock-free tail splicing: new messages appended after coveredThroughMsgIndex appear verbatim at tail!
  // Compacted summary projects as a single native `role: 'event'` (`compacted_context_anchor`, zero mid-history `role: 'system'`!).
  const extended: StoredMessage[] = [
    ...raw,
    { index: 7, role: 'user', content: 'Concurrent tail user msg', createdAt: '2026-11-29T00:00:05.000Z' },
  ];
  const projected = projectEffectiveMessages(extended, valid.view);
  assert.equal(projected.length, 4); // [event(compacted_context_anchor u_1..u_3), msg5, msg6, msg7]
  assert.equal(projected.some(m => m.role === 'system'), false, 'MUST NOT emit mid-history role: system');
  assert.equal(projected[0]!.role, 'event');
  assert.equal(projected[0]!.event, 'compacted_context_anchor');
  assert.ok(projected[0]!.content.includes('<compacted_context unit="c_1" units="u_1..u_3"'));
  assert.ok(projected[0]!.content.includes('scope="replaced_history_only"'));
  assert.equal(projected[1]!.content, 'Follow-up question');
  assert.equal(projected[2]!.content, 'Recent answer to keep verbatim');
  assert.equal(projected[3]!.content, 'Concurrent tail user msg');

  // Exact coordinate recall (`u_1..u_3`) and sub-unit recall (`u_2..u_2`) restore exact underlying verbatim messages without any model call
  const recalledRes = executeRecallContext({
    conversationId: 'main',
    rawMessages: extended,
    activeView: valid.view,
    args: parseRecallArguments({ startUnitId: 'u_1', endUnitId: 'u_3', detail: 'full' }),
    effectiveRecallBudget: 16384,
  }).result;
  assert.equal(recalledRes.mode, 'range');
  if (recalledRes.mode === 'range') {
    const recalledMsgs = recalledRes.units.flatMap(u => u.status === 'compacted' ? u.messages : []);
    assert.equal(recalledMsgs.length, 5);
    assert.ok(recalledMsgs.some(m => m.index === 2 && m.content.startsWith('R1:')));
    assert.ok(recalledMsgs.some(m => m.index === 3 && m.content.startsWith('R2:')));
  }

  const subRecalledRes = executeRecallContext({
    conversationId: 'main',
    rawMessages: extended,
    activeView: valid.view,
    args: parseRecallArguments({ startUnitId: 'u_2', endUnitId: 'u_2', detail: 'full' }),
    effectiveRecallBudget: 16384,
  }).result;
  assert.equal(subRecalledRes.mode, 'range');
  if (subRecalledRes.mode === 'range') {
    const subMsgs = subRecalledRes.units.flatMap(u => u.status === 'compacted' ? u.messages : []);
    assert.deepEqual(subMsgs.map(m => m.index), [1, 2, 3]);
  }

  // Second-generation unit derivation separates compacted summary anchors (`c_1`) from atomic monotonic IDs (`u_4, u_5, u_6`):
  const gen2 = deriveContextUnits(extended, valid.view, i => i + 10);
  assert.deepEqual(gen2.units.map(u => [u.unitId, u.kind]), [
    ['c_1', 'compacted_summary'],
    ['u_4', 'user_input'],
    ['u_5', 'assistant_reply'],
    ['u_6', 'user_input'],
  ]);
  assert.equal(gen2.nextUnitOrdinal, 7);
  assert.equal(gen2.nextSummaryOrdinal, 2);

  // P0-B Counterexample 1: Gen 2 keeps `c_1` (msgs 0..4) and compacts `u_4..u_6` (msgs 5..7) into `c_2`.
  // Recalling `u_4..u_6` MUST return ONLY msgs 5..7 with ZERO cross-bleed from `c_1` (msgs 0..4)!
  const gen2KeepSummary = validateAndMaterializePlan({
    conversationId: 'main',
    branchId: 'b1',
    units: gen2.units,
    coveredThroughSeq: gen2.snapshotSeq,
    parentViewId: valid.view.viewId,
    nextUnitOrdinal: gen2.nextUnitOrdinal,
    nextSummaryOrdinal: gen2.nextSummaryOrdinal,
    requireNetReduction: false,
    candidatePlan: {
      spans: [
        { action: 'keep', startUnitId: 'c_1', endUnitId: 'c_1' },
        { action: 'compact', startUnitId: 'u_4', endUnitId: 'u_6', summary: 'Gen2 tail summary' },
      ],
    },
  });
  assert.equal(gen2KeepSummary.ok, true);
  if (gen2KeepSummary.ok) {
    const tailRecall = executeRecallContext({
      conversationId: 'main',
      rawMessages: extended,
      activeView: gen2KeepSummary.view,
      args: parseRecallArguments({ startUnitId: 'u_4', endUnitId: 'u_6', detail: 'full' }),
      effectiveRecallBudget: 16384,
    }).result;
    assert.equal(tailRecall.mode, 'range');
    if (tailRecall.mode === 'range') {
      const tailMsgs = tailRecall.units.flatMap(u => u.status === 'compacted' ? u.messages : []);
      assert.deepEqual(tailMsgs.map(m => m.index), [5, 6, 7], 'MUST NOT bleed c_1 (msgs 0..4) into u_4..u_6');
    }
  }

  // P0-B Counterexample 2: Gen 2 compacts `[c_1, u_4, u_5]` (startUnitId: 'c_1', endUnitId: 'u_5') and keeps `u_6`.
  // Calling recall_context with the self-printed `{ startUnitId: "c_1", endUnitId: "u_5" }` MUST succeed and return msgs 0..6!
  const gen2FoldSummary = validateAndMaterializePlan({
    conversationId: 'main',
    branchId: 'b1',
    units: gen2.units,
    coveredThroughSeq: gen2.snapshotSeq,
    parentViewId: valid.view.viewId,
    nextUnitOrdinal: gen2.nextUnitOrdinal,
    nextSummaryOrdinal: gen2.nextSummaryOrdinal,
    requireNetReduction: false,
    candidatePlan: {
      spans: [
        { action: 'compact', startUnitId: 'c_1', endUnitId: 'u_5', summary: 'Gen2 folded summary' },
        { action: 'keep', startUnitId: 'u_6', endUnitId: 'u_6' },
      ],
    },
  });
  assert.equal(gen2FoldSummary.ok, true);
  if (gen2FoldSummary.ok) {
    const foldedRecall = executeRecallContext({
      conversationId: 'main',
      rawMessages: extended,
      activeView: gen2FoldSummary.view,
      args: parseRecallArguments({ startUnitId: 'c_1', endUnitId: 'u_5', detail: 'full' }),
      effectiveRecallBudget: 16384,
    }).result;
    assert.equal(foldedRecall.mode, 'range');
    if (foldedRecall.mode === 'range') {
      const foldedMsgs = foldedRecall.units.flatMap(u => u.status === 'compacted' ? u.messages : []);
      assert.deepEqual(foldedMsgs.map(m => m.index), [0, 1, 2, 3, 4, 5, 6]);
    }
    // Inverted physical order (`u_5` -> `c_1`) MUST throw 400 invalid-arguments!
    assert.throws(() => executeRecallContext({
      conversationId: 'main',
      rawMessages: extended,
      activeView: gen2FoldSummary.view,
      args: parseRecallArguments({ startUnitId: 'u_5', endUnitId: 'c_1' }),
      effectiveRecallBudget: 16384,
    }));
    // Nested atomic Gen 1 sub-unit (`u_2..u_2`) remains directly recallable even after folding `c_1` into `c_2`!
    const nestedGen1 = executeRecallContext({
      conversationId: 'main',
      rawMessages: extended,
      activeView: gen2FoldSummary.view,
      args: parseRecallArguments({ startUnitId: 'u_2', endUnitId: 'u_2', detail: 'full' }),
      effectiveRecallBudget: 16384,
    }).result;
    assert.equal(nestedGen1.mode, 'range');
    if (nestedGen1.mode === 'range') {
      const nestedMsgs = nestedGen1.units.flatMap(u => u.status === 'compacted' ? u.messages : []);
      assert.deepEqual(nestedMsgs.map(m => m.index), [1, 2, 3]);
    }
  }
});
