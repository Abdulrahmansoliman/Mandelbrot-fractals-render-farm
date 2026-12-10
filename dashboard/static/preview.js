import {byId, request} from './api.js';

export class TilePreview {
  constructor(onSelect) {
    this.onSelect = onSelect;
    this.jobKey = null;
    this.snapshot = null;
    this.source = null;
    this.painted = new Set();
    this.loading = false;
    this.actualSize = false;
    this.selected = null;
    byId('tile-overlay').addEventListener('click', event => {
      if (!this.snapshot) return;
      const rect = event.target.getBoundingClientRect();
      const x = (event.clientX - rect.left) * this.snapshot.job.width / rect.width;
      const y = (event.clientY - rect.top) * this.snapshot.job.height / rect.height;
      const tile = this.snapshot.tasks.find(task => x >= task.col_start && x < task.col_end && y >= task.row_start && y < task.row_end);
      if (tile) this.select(tile.task_id);
    });
    byId('task-selection').addEventListener('input', event => {
      if (event.target.value !== '') this.select(Number(event.target.value));
    });
    for (const id of ['image-size', 'expanded-size']) {
      byId(id).addEventListener('click', () => { this.actualSize = !this.actualSize; this.resize(); });
    }
    byId('expand-image').addEventListener('click', () => {
      byId('expanded-home').append(byId('preview-frame'));
      byId('image-dialog').showModal();
      this.resize();
    });
    byId('close-image').addEventListener('click', () => byId('image-dialog').close());
    byId('image-dialog').addEventListener('close', () => {
      byId('preview-home').append(byId('preview-frame'));
      this.resize();
    });
  }

  reset() {
    this.jobKey = null;
    this.snapshot = null;
    this.source = null;
    this.painted.clear();
    this.selected = null;
    for (const id of ['image-canvas', 'tile-overlay']) {
      const canvas = byId(id);
      canvas.getContext('2d').clearRect(0, 0, canvas.width, canvas.height);
    }
    byId('preview-empty').hidden = false;
    byId('image-caption').textContent = 'Start a simulation to begin rendering.';
    byId('progress').value = 0;
    byId('progress-label').textContent = 'No job';
    byId('task-counts').textContent = 'Pending 0 · Running 0 · Completed 0 · Failed 0';
    byId('task-selection').value = '';
    byId('tile-detail').firstChild.textContent = 'Select a tile, or use ';
    for (const id of ['download', 'expand-image', 'image-size']) byId(id).disabled = true;
  }

  resize() {
    const wrap = byId('canvas-wrap');
    if (this.snapshot) {
      const ratio = this.snapshot.job.width / this.snapshot.job.height;
      const fitWidth = byId('image-dialog').open ? `min(100%, ${68 * ratio}vh)`
        : '100%';
      wrap.style.width = this.actualSize ? `${this.snapshot.job.width}px` : fitWidth;
    }
    wrap.style.margin = 'auto';
    byId('preview-frame').classList.toggle('actual-size', this.actualSize);
    byId('image-size').textContent = this.actualSize ? 'Fit to window' : 'Actual size';
    byId('expanded-size').textContent = byId('image-size').textContent;
  }

  update(state) {
    const next = state.preview;
    if (!next?.job) {
      this.source = null;
      byId('download').disabled = true;
      byId('preview-source').textContent = this.snapshot ? 'No current snapshot available. Keeping previously observed pixels.' : 'Completed pixels appear after acceptance. Raft previews use locally committed results.';
      return;
    }
    const key = `${state.run_id}/${next.job_id}`;
    if (this.jobKey !== key) {
      this.jobKey = key;
      this.painted.clear();
      this.selected = null;
      for (const id of ['image-canvas', 'tile-overlay']) {
        byId(id).width = next.job.width;
        byId(id).height = next.job.height;
      }
      byId('canvas-wrap').style.aspectRatio = `${next.job.width}/${next.job.height}`;
      const context = byId('image-canvas').getContext('2d');
      context.fillStyle = '#e4eaf2';
      context.fillRect(0, 0, next.job.width, next.job.height);
    }
    this.snapshot = next;
    this.source = state.preview_source;
    this.resize();
    byId('preview-empty').hidden = true;
    byId('expand-image').disabled = false;
    byId('image-size').disabled = false;
    byId('image-caption').textContent = `${next.job.width} × ${next.job.height} pixels · ${next.tasks.length} tiles`;
    byId('progress').max = next.tasks.length || 1;
    byId('progress').value = next.counts.COMPLETED;
    byId('progress-label').textContent = `${next.counts.COMPLETED} / ${next.tasks.length} tiles`;
    byId('task-counts').textContent = `Pending ${next.counts.PENDING} · Running ${next.counts.RUNNING} · Completed ${next.counts.COMPLETED} · Failed ${next.counts.FAILED}`;
    const ready = next.tasks.length > 0 && next.counts.COMPLETED === next.tasks.length;
    if (!byId('download').dataset.busy) byId('download').disabled = !ready || !state.leader_id || state.mode !== 'raft';
    byId('preview-source').textContent = `Observed on ${this.source}. ${state.mode === 'raft' ? 'Only locally committed results are displayed.' : 'Single-coordinator results are not replicated.'}`;
    this.drawOverlay();
    if (this.selected !== null) this.describeSelection();
  }

  async loadTiles() {
    if (this.loading || !this.snapshot || !this.source) return;
    this.loading = true;
    const key = this.jobKey;
    const jobId = this.snapshot.job_id;
    const source = this.source;
    const tiles = this.snapshot.tasks.filter(task => task.status === 'COMPLETED' && !this.painted.has(task.task_id)).slice(0, 12);
    try {
      for (let i = 0; i < tiles.length; i += 3) {
        await Promise.all(tiles.slice(i, i + 3).map(async task => {
          try {
            const query = new URLSearchParams({job_id: jobId, node_id: source});
            const response = await request(`/dashboard/tiles/${task.task_id}?${query}`);
            const bitmap = await createImageBitmap(await response.blob());
            if (this.jobKey === key) {
              byId('image-canvas').getContext('2d').drawImage(bitmap, task.col_start, task.row_start);
              this.painted.add(task.task_id);
            }
            bitmap.close();
          } catch {
            if (this.jobKey === key) byId('preview-source').textContent = 'Some tile pixels could not be fetched. Retrying from the next available snapshot.';
          }
        }));
        if (this.jobKey !== key) break;
      }
    } finally { this.loading = false; }
  }

  drawOverlay() {
    const canvas = byId('tile-overlay');
    const context = canvas.getContext('2d');
    context.clearRect(0, 0, canvas.width, canvas.height);
    for (const task of this.snapshot.tasks) {
      const width = task.col_end - task.col_start, height = task.row_end - task.row_start;
      if (task.status === 'FAILED') {
        context.fillStyle = '#af293933';
        context.fillRect(task.col_start, task.row_start, width, height);
      }
      context.strokeStyle = task.task_id === this.selected ? '#2454ad' : task.status === 'RUNNING' ? '#b67500' : task.status === 'FAILED' ? '#af2939' : '#8298b055';
      context.lineWidth = task.task_id === this.selected ? 4 : task.status === 'RUNNING' ? 3 : 1;
      context.strokeRect(task.col_start + 1, task.row_start + 1, width - 2, height - 2);
    }
  }

  select(id) {
    this.selected = id;
    byId('task-selection').value = id;
    this.describeSelection();
    if (this.snapshot) this.drawOverlay();
    this.onSelect(id);
  }

  describeSelection() {
    const task = this.snapshot?.tasks.find(task => task.task_id === this.selected);
    byId('tile-detail').firstChild.textContent = task
      ? `Task ${task.task_id}: ${task.status.toLowerCase()}, attempt ${task.attempt}${task.worker_id || task.completed_by ? `, ${task.worker_id || task.completed_by}` : ''}. `
      : 'Task not found in the current snapshot. ';
  }
}
