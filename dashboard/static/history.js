import {byId, escapeHTML, getJSON} from './api.js';

export class HistoryView {
  constructor(currentSimulation) {
    this.currentSimulation = currentSimulation;
    this.snapshot = null;
    this.offset = 0;
    this.limit = 200;
    this.generation = 0;
    this.filters = new URLSearchParams();
    byId('open-history').addEventListener('click', () => this.open());
    byId('finished-history').addEventListener('click', () => this.open());
    byId('close-history').addEventListener('click', () => byId('history-dialog').close());
    byId('history-dialog').addEventListener('close', () => { this.generation++; });
    byId('history-simulation').addEventListener('change', () => {
      byId('history-filters').reset();
      this.filters = new URLSearchParams();
      this.load(true);
    });
    byId('refresh-history').addEventListener('click', () => this.open(byId('history-simulation').value));
    byId('history-filters').addEventListener('submit', event => {
      event.preventDefault();
      this.filters = new URLSearchParams([...new FormData(event.target)].filter(([, value]) => value !== ''));
      this.offset = 0;
      this.load();
    });
    byId('history-previous').addEventListener('click', () => { this.offset -= this.limit; this.load(); });
    byId('history-next').addEventListener('click', () => { this.offset += this.limit; this.load(); });
  }

  async open(preferred = this.currentSimulation()) {
    if (!byId('history-dialog').open) byId('history-dialog').showModal();
    if (preferred !== byId('history-simulation').value) {
      byId('history-filters').reset();
      this.filters = new URLSearchParams();
    }
    const generation = ++this.generation;
    this.setBusy(true);
    byId('history-status').textContent = 'Loading saved simulations...';
    try {
      const {simulations} = await getJSON('/dashboard/history');
      if (generation !== this.generation) return;
      const options = simulations.map(item => {
        const job = item.job;
        const label = `${new Date(item.started_at).toLocaleString()} · ${item.mode} · ${item.worker_count} workers`
          + (job ? ` · ${job.width} × ${job.height}` : '') + ` · ${item.simulation_id.slice(0, 8)}`;
        return new Option(label, item.simulation_id);
      });
      byId('history-simulation').replaceChildren(...options);
      if (!simulations.length) {
        byId('history-list').innerHTML = '';
        byId('history-description').textContent = '';
        byId('history-warning').hidden = true;
        byId('history-status').textContent = 'No saved simulations yet. Start a simulation to record its history.';
        this.setBusy(false);
        return;
      }
      if (simulations.some(item => item.simulation_id === preferred)) byId('history-simulation').value = preferred;
      await this.load(true);
    } catch (error) {
      if (generation === this.generation) {
        if (error.status === 404) {
          error.message = 'The running dashboard server has not loaded the history API. Stop python main.py with Ctrl+C, run it again, and refresh this page. Stop simulation only stops the nodes, not the dashboard server.';
        }
        this.fail(error);
      }
    }
  }

  setBusy(busy) {
    byId('history-list').setAttribute('aria-busy', String(busy));
    for (const control of byId('history-filters').elements) control.disabled = busy;
    byId('history-simulation').disabled = busy;
    byId('refresh-history').disabled = busy;
    byId('history-previous').disabled = true;
    byId('history-next').disabled = true;
    byId('history-downloads').hidden = true;
  }

  fail(error) {
    this.setBusy(false);
    byId('history-list').innerHTML = '';
    byId('history-status').textContent = `Could not load history: ${error.message} Use Refresh saved events to retry.`;
  }

  async load(refresh = false) {
    const identifier = byId('history-simulation').value;
    if (!identifier) return;
    if (refresh) { this.snapshot = null; this.offset = 0; }
    const generation = ++this.generation;
    this.setBusy(true);
    byId('history-status').textContent = 'Reading saved events...';
    const params = new URLSearchParams(this.filters);
    params.set('offset', this.offset);
    params.set('limit', this.limit);
    if (this.snapshot !== null) params.set('snapshot', this.snapshot);
    try {
      const page = await getJSON(`/dashboard/history/${identifier}/events?${params}`);
      if (generation !== this.generation) return;
      this.snapshot = page.snapshot;
      this.setBusy(false);
      this.render(page, identifier);
    } catch (error) {
      if (generation === this.generation) this.fail(error);
    }
  }

  render(page, identifier) {
    byId('history-description').textContent = `${page.simulation.sessions.length} saved session(s). Simulation ${identifier}.`;
    byId('history-status').textContent = page.total
      ? `Events ${page.offset + 1}–${page.offset + page.events.length} of ${page.total.toLocaleString()} matching events. Oldest first.`
      : 'No saved events match these filters.';
    byId('history-warning').hidden = !page.warnings.length;
    byId('history-warning').textContent = page.warnings.join(' ');
    byId('history-list').innerHTML = page.events.map(event => {
      const tone = ['WARNING', 'ERROR'].includes(event.level) ? 'warning' : '';
      return `<li class="${tone}"><time>${escapeHTML(event.timestamp.replace('T', ' ').replace('+00:00', ' UTC'))}</time>`
        + `<div><p><strong>${escapeHTML(event.node_id)}</strong> ${escapeHTML(event.message)}</p>`
        + `<details><summary>${escapeHTML(event.event_type)} · Event details</summary>`
        + `<pre>${escapeHTML(JSON.stringify(event, null, 2))}</pre></details></div></li>`;
    }).join('') || '<li class="empty">Try All events or clear the search fields.</li>';
    byId('history-list').scrollTop = 0;
    byId('history-previous').disabled = page.offset === 0;
    byId('history-next').disabled = !page.has_more;
    byId('history-downloads').hidden = false;
    for (const [id, format] of [['history-text', 'txt'], ['history-json', 'jsonl']]) {
      byId(id).href = `/dashboard/history/${identifier}/export?format=${format}&snapshot=${page.snapshot}`;
    }
  }
}
