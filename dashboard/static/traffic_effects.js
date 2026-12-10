export class TrafficEffects {
  constructor(svg) {
    this.svg = svg;
    this.active = new Map();
    this.seen = new Map();
    this.cooldowns = new Map();
    this.frame = null;
    this.speedFactor = 1;
    this.reducedMotion = globalThis.matchMedia?.('(prefers-reduced-motion: reduce)').matches || false;
    svg.innerHTML = '<defs>' + Object.entries({sent: '#2454ad', received: '#167044', uncertain: '#925700', blocked: '#af2939'})
      .map(([name, color]) => `<marker id="arrow-${name}" markerUnits="userSpaceOnUse" markerWidth="12" markerHeight="12" refX="10" refY="6" orient="auto"><path d="M0,1 L10,6 L0,11 Z" fill="${color}"/></marker>`).join('') + '</defs>';
  }

  sync(items) {
    const now = Date.now();
    const visible = new Set(items.map(item => item.key));
    for (const [key, pulse] of this.active) {
      if (!visible.has(key)) {
        pulse.group.remove();
        this.active.delete(key);
      }
    }
    for (const [id, seenAt] of this.seen) {
      if (now - seenAt > 20000) this.seen.delete(id);
    }
    for (const [key, until] of this.cooldowns) {
      if (until < now) this.cooldowns.delete(key);
    }
    for (const item of items) {
      const current = this.active.get(item.key);
      if (current?.id === item.id) {
        this.update(current, item);
        continue;
      }
      if (this.seen.has(item.id)) continue;
      this.seen.set(item.id, now);
      if (current || this.cooldowns.has(item.key) || now - item.shownAt > 1500) continue;
      const group = document.createElementNS('http://www.w3.org/2000/svg', 'g');
      group.setAttribute('class', 'message-pulse');
      group.style.opacity = '0';
      this.svg.append(group);
      const pulse = {id: item.id, group, startedAt: now, speedFactor: this.speedFactor};
      this.update(pulse, item);
      this.active.set(item.key, pulse);
    }
    if (this.active.size && this.frame === null) this.frame = requestAnimationFrame(() => this.tick());
  }

  update(pulse, item) {
    pulse.received = item.received;
    pulse.blocked = item.blocked;
    if (pulse.markup === item.markup) return;
    pulse.markup = item.markup;
    pulse.group.innerHTML = item.markup;
    pulse.path = pulse.group.querySelector('path.message');
    pulse.dot = pulse.group.querySelector('.message-dot');
    pulse.length = pulse.path.getTotalLength();
  }

  tick() {
    this.frame = null;
    if (document.hidden) { this.clear(); return; }
    const now = Date.now();
    for (const [key, pulse] of this.active) {
      const age = (now - pulse.startedAt) / pulse.speedFactor;
      if (age >= 850) {
        pulse.group.remove();
        this.active.delete(key);
        this.cooldowns.set(key, now + 100);
        continue;
      }
      pulse.group.style.opacity = String(Math.min(1, age / 80, (850 - age) / 300));
      pulse.dot.style.display = this.reducedMotion ? 'none' : '';
      const destination = pulse.received ? 1 : pulse.blocked ? 0.4 : 0.65;
      const point = pulse.path.getPointAtLength(pulse.length * destination * Math.min(1, age / 500));
      pulse.dot.setAttribute('cx', point.x);
      pulse.dot.setAttribute('cy', point.y);
    }
    if (this.active.size) this.frame = requestAnimationFrame(() => this.tick());
  }

  clear(forget = false) {
    if (this.frame !== null) cancelAnimationFrame(this.frame);
    this.frame = null;
    for (const pulse of this.active.values()) pulse.group.remove();
    this.active.clear();
    if (forget) { this.seen.clear(); this.cooldowns.clear(); }
  }
}
