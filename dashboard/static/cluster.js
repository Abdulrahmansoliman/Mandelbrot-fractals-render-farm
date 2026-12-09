import {byId, escapeHTML} from './api.js';

export class ClusterView {
  constructor(onSelect) {
    this.onSelect = onSelect;
    this.cards = new Map();
    this.messages = new Map();
    this.state = null;
    this.selected = null;
    new ResizeObserver(() => this.drawTraffic()).observe(byId('cluster-stage'));
    setInterval(() => this.drawTraffic(), 500);
  }

  card(id, kind) {
    if (this.cards.has(id)) return this.cards.get(id);
    const card = document.createElement('article');
    card.className = kind === 'nodes' ? 'node-card' : 'worker-card';
    card.dataset.endpoint = id;
    card.innerHTML = `<button class="entity-name"></button><span class="role"></span>
      <p class="facts"></p><div class="entity-actions">
      <button class="danger" data-action="kill">Kill</button><button data-action="restart">Restart</button></div>`;
    const title = card.querySelector('.entity-name');
    title.textContent = id;
    title.addEventListener('click', () => {
      this.selected = this.selected === id ? null : id;
      this.onSelect(this.selected || '');
      this.render(this.state);
    });
    for (const button of card.querySelectorAll('[data-action]')) {
      button.dataset.kind = kind;
      button.dataset.id = id;
      button.setAttribute('aria-label', `${button.textContent} ${id}`);
    }
    byId(kind).append(card);
    this.cards.set(id, card);
    return card;
  }

  updateCard(card, alive, role, facts) {
    card.classList.toggle('stopped', !alive);
    card.classList.toggle('leader', role === 'Leader');
    card.classList.toggle('selected', card.dataset.endpoint === this.selected);
    card.querySelector('.role').textContent = role;
    card.querySelector('.facts').textContent = facts;
    for (const button of card.querySelectorAll('[data-action]')) {
      if (!button.dataset.busy) button.disabled = (this.state.simulation_phase && this.state.simulation_phase !== 'running')
        || (button.dataset.action === 'kill' ? !alive : alive);
    }
  }

  render(state) {
    if (!state) return;
    this.state = state;
    const ids = new Set([...state.nodes.map(node => node.node_id), ...Object.keys(state.workers)]);
    for (const [id, card] of this.cards) {
      if (!ids.has(id)) { card.remove(); this.cards.delete(id); }
    }
    for (const node of state.nodes) {
      const local = node.state;
      const role = local?.role || (node.alive ? 'No status reply' : 'Stopped');
      const facts = local ? `Term ${local.term ?? '—'}\nLog ${local.log_length ?? '—'} · Commit ${local.commit_length ?? '—'}\nApplied ${local.applied_length ?? '—'}` : node.error;
      this.updateCard(this.card(node.node_id, 'nodes'), node.alive, role, facts);
    }
    for (const [id, process] of Object.entries(state.workers)) {
      const task = state.preview?.tasks.find(task => task.status === 'RUNNING' && task.worker_id === id);
      const finished = process.exit_code === 0 && state.preview?.tasks.length > 0
        && state.preview.counts.PENDING === 0 && state.preview.counts.RUNNING === 0;
      const role = process.alive ? (task ? 'Assigned' : 'Running process') : finished ? 'Finished' : `Stopped (${process.exit_code ?? '—'})`;
      this.updateCard(this.card(id, 'workers'), process.alive, role,
        task ? `Task ${task.task_id} · attempt ${task.attempt}` : 'No observed active assignment');
    }
    const responding = state.nodes.filter(node => node.reachable).length;
    byId('cluster-summary').textContent = `${responding}/${state.nodes.length} responding to the monitor. Observed leader: ${state.leader_id || 'none'}.`;
    const health = byId('cluster-health');
    const alive = state.nodes.filter(node => node.alive).length;
    health.hidden = false;
    health.textContent = !state.nodes.length ? 'No processes started. Choose your settings above, then start a simulation.'
      : state.simulation_phase === 'stopped' ? 'Simulation stopped. Use Restart saved simulation to recover this work, or Start new simulation for a fresh job.'
      : alive < Math.floor(state.nodes.length / 2) + 1 ? 'A majority of coordinators is stopped. Restart nodes to allow Raft to commit work.'
      : !state.leader_id ? 'Waiting for an elected leader. Watch the election events below.'
      : state.preview?.tasks.length && state.preview.counts.COMPLETED === state.preview.tasks.length
        ? 'Image finished. Coordinators keep running; start a new simulation to render another image.' : '';
    health.hidden = !health.textContent;
    const killLeader = byId('kill-leader');
    if (!killLeader.dataset.busy) killLeader.disabled = !state.leader_id;
    this.renderInspector();
    this.drawTraffic();
  }

  renderInspector() {
    const panel = byId('inspector');
    const node = this.state.nodes.find(node => node.node_id === this.selected);
    let title = 'Inspect a node or worker';
    let detail = 'Select its name to see local state and filter the timeline.';
    if (node) {
      title = node.node_id;
      detail = node.state
        ? `${node.state.role}, term ${node.state.term ?? '—'}. Local leader: ${node.state.leader_id || 'unknown'}.\nSaved ${node.state.log_length ?? '—'} entries; committed ${node.state.commit_length ?? '—'}; applied ${node.state.applied_length ?? '—'}.\nQueue: ${Object.entries(node.state.counts).map(([name, count]) => `${count} ${name.toLowerCase()}`).join(', ')}.\nObserved ${new Date(node.state.observed_at).toLocaleTimeString()}.`
        : node.error;
    } else if (this.selected && this.state.workers[this.selected]) {
      title = this.selected;
      const worker = this.state.workers[this.selected];
      const task = this.state.preview?.tasks.find(task => task.status === 'RUNNING' && task.worker_id === this.selected);
      detail = `Process ${worker.pid}: ${worker.alive ? 'running' : 'stopped'}.\n` +
        (task ? `Assigned task ${task.task_id}, attempt ${task.attempt}. The assignment remains until completion or committed expiry.` : 'No active assignment in the latest observed queue.');
    }
    panel.querySelector('h3').textContent = title;
    panel.querySelector('p').textContent = detail;
  }

  recordEvents(events) {
    for (const event of events) {
      if (!event.event_type.startsWith('network.') || !event.message_id) continue;
      if (Date.now() - Date.parse(event.timestamp) > 5000) continue;
      const previous = this.messages.get(event.message_id);
      if (!previous && !['network.send_started', 'network.message_received'].includes(event.event_type)) continue;
      const message = {...previous, ...event, shownAt: previous?.shownAt || Date.now()};
      message.received = previous?.received || event.event_type === 'network.message_received';
      if (previous?.event_type === 'network.message_received' && event.event_type === 'network.send_started') continue;
      this.messages.set(event.message_id, message);
    }
    this.drawTraffic();
  }

  endpoint(value) {
    if (this.cards.has(value)) return this.cards.get(value);
    const node = this.state?.nodes.find(node => node.url.replace(/\/$/, '') === value?.replace(/\/$/, ''));
    return node ? this.cards.get(node.node_id) : null;
  }

  drawTraffic() {
    for (const [id, event] of this.messages) {
      if (Date.now() - event.shownAt > 3000) this.messages.delete(id);
    }
    const svg = byId('traffic');
    const bounds = byId('cluster-stage').getBoundingClientRect();
    svg.setAttribute('viewBox', `0 0 ${bounds.width} ${bounds.height}`);
    let markup = '<defs>';
    for (const [name, color] of Object.entries({sent: '#2454ad', received: '#167044', uncertain: '#925700'})) {
      markup += `<marker id="arrow-${name}" markerWidth="7" markerHeight="7" refX="6" refY="3" orient="auto"><path d="M0,0 L6,3 L0,6" fill="${color}"/></marker>`;
    }
    markup += '</defs>';
    const paths = new Set();
    for (const event of [...this.messages.values()].reverse()) {
      const from = this.endpoint(event.sender);
      const to = this.endpoint(event.receiver);
      if (!from || !to || from === to) continue;
      const key = [from.dataset.endpoint, to.dataset.endpoint].sort().join(':');
      if (paths.has(key) || paths.size >= 6) continue;
      paths.add(key);
      const a = from.getBoundingClientRect(), b = to.getBoundingClientRect();
      const x1 = a.left - bounds.left + a.width / 2, x2 = b.left - bounds.left + b.width / 2;
      const peers = Math.abs(a.top - b.top) < 10;
      const y1 = (peers || a.top > b.top ? a.top : a.bottom) - bounds.top - (peers ? 3 : 0);
      const y2 = (peers || b.top > a.top ? b.top : b.bottom) - bounds.top - (peers ? 3 : 0);
      const bend = peers ? Math.min(y1, y2) - 48 : (y1 + y2) / 2;
      const status = event.event_type === 'network.send_failed' ? 'uncertain'
        : event.received ? 'received' : 'sent';
      const color = {sent: '#2454ad', received: '#167044', uncertain: '#925700'}[status];
      const names = {AppendEntries: 'Replicate', AppendEntriesResult: 'Log ACK', RequestVote: 'Vote request',
        RequestVoteResult: 'Vote reply', TaskRequest: 'Task request', TaskCompletion: 'Result',
        '/tasks/request': 'Task request', '/tasks/complete': 'Result'};
      const type = event.heartbeat ? 'Heartbeat' : (names[event.message_type || event.path] || event.message_type || 'HTTP');
      markup += `<path class="message" d="M${x1},${y1} C${x1},${bend} ${x2},${bend} ${x2},${y2}" stroke="${color}" ${status === 'uncertain' ? 'stroke-dasharray="5 4"' : ''} marker-end="url(#arrow-${status})"/>`;
      const labelX = peers ? (x1 + x2) / 2 : x1 * 0.75 + x2 * 0.25;
      markup += `<text x="${labelX}" y="${peers ? bend+9 : bend+12}" text-anchor="middle" fill="${color}">${escapeHTML(type)}${status === 'uncertain' ? ' · no reply' : ''}</text>`;
    }
    svg.innerHTML = markup;
  }
}
