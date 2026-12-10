import assert from 'node:assert/strict';
import {TrafficEffects} from '../dashboard/static/traffic_effects.js';

class SvgElement {
  constructor() {
    this.children = [];
    this.style = {};
    this.attributes = {};
    this.markupWrites = 0;
  }

  set innerHTML(markup) {
    this.markup = markup;
    this.markupWrites += 1;
    this.path = {
      getTotalLength: () => 100,
      getPointAtLength: length => ({x: length, y: 0}),
    };
    this.dot = new SvgElement();
  }

  get innerHTML() { return this.markup; }
  setAttribute(name, value) { this.attributes[name] = value; }
  querySelector(selector) { return selector === 'path.message' ? this.path : this.dot; }

  append(child) {
    child.parent = this;
    this.children.push(child);
  }

  remove() {
    this.parent.children = this.parent.children.filter(child => child !== this);
  }
}

function scenario(check, reducedMotion = false) {
  const saved = new Map(['document', 'matchMedia', 'requestAnimationFrame', 'cancelAnimationFrame']
    .map(name => [name, Object.getOwnPropertyDescriptor(globalThis, name)]));
  const realNow = Date.now;
  let now = 10000;
  let nextFrame = 0;
  const callbacks = new Map();
  const cancelled = [];
  Date.now = () => now;
  globalThis.document = {hidden: false, createElementNS: () => new SvgElement()};
  globalThis.matchMedia = () => ({matches: reducedMotion});
  globalThis.requestAnimationFrame = callback => {
    callbacks.set(++nextFrame, callback);
    return nextFrame;
  };
  globalThis.cancelAnimationFrame = id => {
    cancelled.push(id);
    callbacks.delete(id);
  };
  const svg = new SvgElement();
  const effects = new TrafficEffects(svg);
  const item = (id, changes = {}) => ({
    id, key: 'node_1:node_2', shownAt: now, received: false, blocked: false,
    markup: '<path class="message"/><circle class="message-dot"/>', ...changes,
  });
  const advance = elapsed => {
    now += elapsed;
    const pending = [...callbacks.values()];
    callbacks.clear();
    for (const callback of pending) callback();
  };
  try {
    check({svg, effects, item, advance, callbacks, cancelled});
  } finally {
    Date.now = realNow;
    for (const [name, descriptor] of saved) {
      if (descriptor) Object.defineProperty(globalThis, name, descriptor);
      else delete globalThis[name];
    }
  }
}

scenario(({svg, effects, item, advance, callbacks}) => {
  const sent = item('message-1');
  effects.sync([sent]);
  const group = svg.children[0];
  assert.equal(svg.children.length, 1);
  advance(80);
  assert.equal(Number(group.style.opacity), 1, 'A message becomes clearly visible');

  const writes = group.markupWrites;
  effects.sync([sent]);
  effects.sync([sent]);
  assert.equal(group.markupWrites, writes, 'Repeated polling must preserve the existing SVG children');

  advance(420);
  effects.sync([item('message-1', {received: true, markup: '<path class="message received"/><circle class="message-dot"/>'})]);
  assert.equal(svg.children[0], group, 'Receiving an acknowledgement updates the same pulse');
  assert.equal(group.markupWrites, writes + 1);
  advance(349);
  assert.equal(svg.children.length, 1, 'The pulse remains until its original lifetime expires');
  assert.equal(Number(group.dot.attributes.cx), 100, 'A received message reaches its destination');
  advance(1);
  assert.equal(svg.children.length, 0, 'Receiving the message must not restart its 850 ms lifetime');
  assert.equal(callbacks.size, 0, 'An idle diagram must stop requesting animation frames');

  advance(101);
  effects.sync([item('message-1', {received: true})]);
  assert.equal(svg.children.length, 0, 'An already displayed message must not replay during polling');
  effects.sync([item('message-2')]);
  assert.equal(svg.children.length, 1, 'A new message can appear after the route cooldown');
  assert.notEqual(svg.children[0], group);
});

scenario(({svg, effects, item, advance}) => {
  effects.sync([item('first')]);
  const firstGroup = svg.children[0];
  advance(200);
  effects.sync([item('busy-route-message')]);
  assert.deepEqual(svg.children, [firstGroup], 'Busy routes retain one pulse instead of piling up arrows');
  advance(650);
  effects.sync([item('during-cooldown')]);
  assert.equal(svg.children.length, 0, 'A route has a short quiet interval between pulses');
  advance(101);
  effects.sync([item('busy-route-message'), item('during-cooldown')]);
  assert.equal(svg.children.length, 0, 'Coalesced messages must not become delayed animation backlogs');
  effects.sync([item('fresh-message')]);
  assert.equal(svg.children.length, 1);
  advance(850);
  effects.clear(true);
  effects.sync([item('fresh-message')]);
  assert.equal(svg.children.length, 1, 'A full reset clears the previous run\'s route cooldown too');
});

scenario(({svg, effects, item, callbacks, cancelled}) => {
  effects.sync([item('same-id')]);
  assert.equal(callbacks.size, 1);
  effects.clear();
  assert.equal(svg.children.length, 0);
  assert.equal(callbacks.size, 0, 'Clearing the diagram cancels its pending frame');
  assert.equal(cancelled.length, 1);
  effects.sync([item('same-id')]);
  assert.equal(svg.children.length, 0, 'Clearing visuals alone preserves replay protection');
  effects.clear(true);
  effects.sync([item('same-id')]);
  assert.equal(svg.children.length, 1, 'A new simulation can reuse message identifiers after a full reset');
});

scenario(({svg, effects, item, advance}) => {
  effects.sync([item('reduced-motion')]);
  advance(80);
  assert.equal(svg.children[0].dot.style.display, 'none', 'Reduced motion hides the travelling dot');
  assert.ok(Number(svg.children[0].style.opacity) > 0, 'The message itself remains visible');
  advance(770);
  assert.equal(svg.children.length, 0);
}, true);

scenario(({svg, effects, item, advance}) => {
  const oldMessage = item('history-message');
  advance(1501);
  effects.sync([oldMessage]);
  assert.equal(svg.children.length, 0, 'Loading older history must not replay old traffic as live messages');
});

scenario(({svg, effects, item, advance}) => {
  effects.speedFactor = 3;
  effects.sync([item('slow-message', {received: true})]);
  advance(850);
  assert.equal(svg.children.length, 1, 'Slow demo keeps its pulse visible longer than normal');
  const group = svg.children[0];
  advance(650);
  assert.equal(Number(group.dot.attributes.cx), 100);
  advance(1049);
  assert.equal(svg.children.length, 1);
  advance(1);
  assert.equal(svg.children.length, 0, 'Slow demo still expires each pulse instead of leaving permanent links');
});

console.log('Traffic effects checks passed: bounded pulses, stable updates, replay protection, route coalescing, cleanup and reduced motion.');
