import assert from 'node:assert/strict';
import {RecoveryView} from '../dashboard/static/recovery.js';

const elements = new Map();
const element = id => {
  if (!elements.has(id)) elements.set(id, {hidden: false, textContent: '', dataset: {}});
  return elements.get(id);
};
globalThis.document = {getElementById: element};
const view = new RecoveryView();
const state = {simulation_phase: 'running', recovery: {status: 'waiting_majority', message: 'Waiting for majority.', timing: null}};
view.update(state);
assert.equal(element('recovery-panel').hidden, false);
assert.equal(element('recovery-panel').dataset.status, 'waiting_majority');
assert.equal(element('recovery-status').textContent, 'Waiting for majority.');
assert.equal(element('recovery-times').hidden, true);
state.recovery = {status: 'synchronizing', message: 'Synchronizing after recovery.', timing: {
  majority_seconds: 0, commit_seconds: 1.234, tile_seconds: null, catch_up_seconds: null, unfinished_at_restore: true,
}};
view.update(state);
assert.equal(element('recovery-majority').textContent, '0.00 s');
assert.equal(element('recovery-commit').textContent, '1.23 s');
assert.equal(element('recovery-tile').textContent, 'Not observed yet');
assert.equal(element('recovery-catch-up').textContent, 'Not observed yet');
state.recovery.timing.unfinished_at_restore = false;
view.update(state);
assert.equal(element('recovery-tile').textContent, 'No unfinished job');
view.update({simulation_phase: 'starting'});
assert.equal(element('recovery-panel').hidden, true);
console.log('Recovery states, missing measurements and fresh-run reset passed.');
