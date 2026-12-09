import {byId, escapeHTML} from './api.js';

export class Timeline {
  constructor() {
    this.events = [];
    this.keyEvents = [];
    this.signature = '';
    for (const id of ['event-kind', 'event-actor', 'event-task']) byId(id).addEventListener('input', () => this.render());
    byId('clear-filter').addEventListener('click', () => {
      byId('event-kind').value = 'important';
      byId('event-actor').value = '';
      byId('event-task').value = '';
      this.render();
    });
  }

  reset() {
    this.events = [];
    this.keyEvents = [];
    this.signature = null;
    byId('event-actor').value = '';
    byId('event-task').value = '';
    this.render();
  }

  setActors(ids) {
    const select = byId('event-actor');
    const wanted = ['', 'manager', ...ids];
    if (JSON.stringify([...select.options].map(option => option.value)) === JSON.stringify(wanted)) return;
    const selected = select.value;
    select.replaceChildren(...wanted.map(id => new Option(id || 'All processes', id)));
    if (wanted.includes(selected)) select.value = selected;
  }

  selectActor(id) { byId('event-actor').value = id; this.render(); }
  selectTask(id) { byId('event-task').value = id; this.render(); }

  add(events) {
    const known = new Set([...this.events, ...this.keyEvents].map(event => event.event_id));
    const fresh = events.filter(event => !known.has(event.event_id));
    this.events.push(...fresh);
    this.events = this.events.slice(-500);
    this.keyEvents.push(...fresh.filter(event => event.level !== 'DEBUG'));
    this.keyEvents = this.keyEvents.slice(-300);
    this.render();
  }

  matches(event) {
    const kind = byId('event-kind').value;
    const actor = byId('event-actor').value;
    const task = byId('event-task').value;
    if (actor && ![event.node_id, event.sender, event.receiver, event.worker_id, event.process_id].includes(actor)) return false;
    if (task !== '' && event.task_id !== Number(task)) return false;
    if (kind === 'important') return event.level !== 'DEBUG';
    if (kind === 'queue') return /^(queue\.|task\.|job\.|worker\.)/.test(event.event_type);
    return kind === 'all' || event.event_type.startsWith(kind + '.');
  }

  render() {
    const unique = new Map([...this.events, ...this.keyEvents].map(event => [event.event_id, event]));
    const visible = [...unique.values()].sort((a, b) => a.cursor - b.cursor)
      .filter(event => this.matches(event)).slice(-60).reverse();
    byId('event-count').textContent = `${visible.length} shown · ${this.keyEvents.length} key events retained`;
    const signature = visible.map(event => event.event_id).join(',');
    if (signature === this.signature) return;
    this.signature = signature;
    const opened = new Set([...byId('event-list').querySelectorAll('details[open]')].map(detail => detail.closest('li').dataset.event));
    byId('event-list').innerHTML = visible.map(event => {
      const tone = ['WARNING', 'ERROR'].includes(event.level) ? 'warning' : event.event_type === 'raft.entries_committed' ? 'commit' : '';
      const time = new Date(event.timestamp).toLocaleTimeString([], {hour12: false});
      const details = ['event_type', 'message_id', 'reply_to', 'term', 'log_index', 'task_id', 'attempt', 'replay']
        .filter(key => event[key] != null).map(key => `${key}: ${event[key]}`).join(' · ');
      return `<li class="${tone}" data-event="${escapeHTML(event.event_id)}"><time datetime="${escapeHTML(event.timestamp)}">${escapeHTML(time)}</time><div><p><strong>${escapeHTML(event.node_id)}</strong> ${escapeHTML(event.message)}</p><details ${opened.has(event.event_id) ? 'open' : ''}><summary>Event details</summary>${escapeHTML(details)}</details></div></li>`;
    }).join('') || '<li class="empty">No events match these filters yet.</li>';
  }
}
