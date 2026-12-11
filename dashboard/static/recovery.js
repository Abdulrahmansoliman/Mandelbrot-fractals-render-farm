import {byId} from './api.js';

export class RecoveryView {
  update(state) {
    const recovery = state.recovery;
    const panel = byId('recovery-panel');
    panel.hidden = !recovery || state.simulation_phase !== 'running';
    if (panel.hidden) return;
    panel.dataset.status = recovery.status;
    const status = byId('recovery-status');
    if (status.textContent !== recovery.message) status.textContent = recovery.message;
    const timing = recovery.timing;
    byId('recovery-times').hidden = !timing;
    byId('recovery-note').hidden = !timing;
    if (!timing) return;
    for (const [id, key] of [['recovery-majority', 'majority_seconds'], ['recovery-commit', 'commit_seconds'],
      ['recovery-tile', 'tile_seconds'], ['recovery-catch-up', 'catch_up_seconds']]) {
      const value = timing[key];
      byId(id).textContent = value == null
        ? key === 'tile_seconds' && timing.unfinished_at_restore === false ? 'No unfinished job' : 'Not observed yet'
        : `${value.toFixed(2)} s`;
    }
  }
}
