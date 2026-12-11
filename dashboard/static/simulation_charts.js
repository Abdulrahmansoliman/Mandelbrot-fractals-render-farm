import {byId, getJSON} from './api.js';
import {simulationCharts} from './simulation_plot.js?v=simple-graphs-22';

export class SimulationCharts {
  constructor() {
    this.key = null;
    this.generation = 0;
    this.loading = false;
    byId('refresh-simulation-graphs').addEventListener('click', () => this.load());
    byId('finished-graphs').addEventListener('click', () => this.open());
    byId('open-graphs').addEventListener('click', () => this.open());
    byId('close-simulation-graphs').addEventListener('click', () => byId('simulation-graphs').close());
    byId('simulation-graphs').addEventListener('close', () => {
      this.generation++;
      this.loading = false;
      byId('refresh-simulation-graphs').disabled = false;
    });
  }

  update(info, state) {
    const counts = state?.preview?.counts;
    const finished = counts && counts.PENDING + counts.RUNNING === 0 && counts.COMPLETED + counts.FAILED > 0;
    const key = info?.simulation_id || null;
    if (key !== this.key) {
      this.key = key;
      this.generation++;
      this.loading = false;
      if (byId('simulation-graphs').open) byId('simulation-graphs').close();
      byId('simulation-graphs-content').innerHTML = '';
      byId('simulation-graphs-status').textContent = '';
      byId('refresh-simulation-graphs').disabled = false;
    }
    this.id = info?.simulation_id;
    byId('finished-graphs').hidden = !key || !finished;
    byId('open-graphs').disabled = !key;
  }

  open() {
    if (!this.id) return;
    if (!byId('simulation-graphs').open) byId('simulation-graphs').showModal();
    return this.load();
  }

  async load() {
    if (!this.key || this.loading || !byId('simulation-graphs').open) return;
    const generation = this.generation;
    this.loading = true;
    byId('refresh-simulation-graphs').disabled = true;
    byId('simulation-graphs-status').textContent = 'Reading saved simulation events…';
    try {
      const data = await getJSON(`/dashboard/summary/${this.id}`);
      if (generation !== this.generation) return;
      const html = simulationCharts(data, 'finished-simulation');
      if (byId('simulation-graphs-content').innerHTML !== html) byId('simulation-graphs-content').innerHTML = html;
      byId('simulation-graphs-status').textContent = `${data.outcome}. ${(data.warnings || []).join(' ')}`;
    } catch (error) {
      if (generation !== this.generation) return;
      byId('simulation-graphs-status').textContent = `Could not load graphs: ${error.message}. Use Refresh graphs to retry.`;
    } finally {
      if (generation === this.generation) {
        this.loading = false;
        byId('refresh-simulation-graphs').disabled = false;
      }
    }
  }
}
