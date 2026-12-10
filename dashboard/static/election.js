import {byId, escapeHTML} from './api.js';

const electionLabels = {
  'raft.election_started': 'Election started',
  'raft.vote_decided': 'Vote decided',
  'raft.vote_counted': 'Vote counted',
  'raft.stepped_down': 'Stepped down',
  'raft.leader_elected': 'Leader elected',
  'raft.leader_followed': 'Leader followed',
};
const byCursor = (a, b) => a.cursor - b.cursor;

export class ElectionTrail {
  constructor() {
    this.summary = byId('election-summary');
    this.list = byId('election-list');
    this.reset();
  }

  reset() {
    this.events = [];
    this.firstLeader = null;
    this.render();
  }

  add(events) {
    const retained = new Map(this.events.map(event => [event.event_id, event]));
    let changed = false;
    for (const event of events) {
      if (!Object.hasOwn(electionLabels, event.event_type) || event.event_id == null
          || event.term == null || !Number.isFinite(Number(event.term)) || retained.has(event.event_id)) continue;
      if (this.firstLeader && Number(event.term) > Number(this.firstLeader.term)) continue;
      retained.set(event.event_id, event);
      changed = true;
      if (event.event_type === 'raft.leader_elected' && (!this.firstLeader
          || Number(event.term) < Number(this.firstLeader.term)
          || (Number(event.term) === Number(this.firstLeader.term) && event.cursor < this.firstLeader.cursor))) {
        this.firstLeader = event;
      }
    }
    if (!changed) return;
    const ordered = [...retained.values()]
      .filter(event => !this.firstLeader || Number(event.term) <= Number(this.firstLeader.term))
      .sort(byCursor);
    this.events = ordered.slice(0, 60);
    if (this.firstLeader && !this.events.some(event => event.event_id === this.firstLeader.event_id)) {
      this.events = [...this.events.slice(0, 59), this.firstLeader].sort(byCursor);
    }
    this.render();
  }

  render() {
    const started = this.events.find(event => event.event_type === 'raft.election_started');
    this.summary.textContent = this.firstLeader
      ? `${this.firstLeader.node_id} elected leader in term ${this.firstLeader.term}`
      : started ? `${started.node_id} started an election in term ${started.term}`
        : this.events.length ? 'First election evidence received' : 'Waiting for the first election';
    this.list.innerHTML = this.events.map(event => {
      const time = new Date(event.timestamp).toLocaleTimeString([], {hour12: false});
      const tone = event.event_type === 'raft.leader_elected' ? 'election-leader' : '';
      return `<li class="${tone}" data-event="${escapeHTML(event.event_id)}"><time datetime="${escapeHTML(event.timestamp)}">${escapeHTML(time)}</time><div><p><strong>${escapeHTML(event.node_id)}</strong> ${escapeHTML(event.message)}</p><small>Term ${escapeHTML(event.term)} &middot; ${electionLabels[event.event_type]}</small></div></li>`;
    }).join('') || '<li class="empty">The first election will be kept here as it happens.</li>';
  }
}
