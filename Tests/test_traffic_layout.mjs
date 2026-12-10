import assert from 'node:assert/strict';
import {raftTrafficPath, trafficPath, workerTrafficPath} from '../dashboard/static/traffic.js';

const bounds = {left: 40, top: 30};

function pointAt({start, control1, control2, end}, t) {
  const u = 1 - t;
  return {
    x: u ** 3 * start.x + 3 * u ** 2 * t * control1.x + 3 * u * t ** 2 * control2.x + t ** 3 * end.x,
    y: u ** 3 * start.y + 3 * u ** 2 * t * control1.y + 3 * u * t ** 2 * control2.y + t ** 3 * end.y,
  };
}

function inside(point, card) {
  return point.x >= card.left - bounds.left && point.x <= card.left - bounds.left + card.width
    && point.y >= card.top - bounds.top && point.y <= card.top - bounds.top + card.height;
}

function checkCurve(path, cards) {
  assert.match(path.d, /^M[-\d.]+,[-\d.]+ C/);
  assert.doesNotMatch(path.d, /NaN|undefined|Infinity|[LQ]/);
  assert.equal(path.angle, 0, 'Labels are horizontal');
  assert.ok(cards.every(card => !inside(path.label, card)), 'Labels stay outside cards');
  for (const segment of path.segments) {
    for (let step = 0; step <= 100; step++) {
      const point = pointAt(segment, step / 100);
      assert.ok(Number.isFinite(point.x) && Number.isFinite(point.y));
      assert.ok(cards.every(card => !inside(point, card)), 'Curves do not pass through cards');
    }
  }
}

for (const stageWidth of [540, 720, 960]) {
  const width = (stageWidth - 40) / 3;
  const cards = Array.from({length: 3}, (_, index) => ({
    left: bounds.left + index * (width + 20), top: bounds.top + 132, width, height: 110,
  }));
  const paths = new Map();
  for (let from = 0; from < cards.length; from++) {
    for (let to = 0; to < cards.length; to++) {
      const path = raftTrafficPath(cards[from], cards[to], bounds, from, to);
      if (from === to) {
        assert.equal(path, null);
        continue;
      }
      paths.set(`${from}:${to}`, path);
      checkCurve(path, cards);
      assert.equal(path.start.y, 124, 'Top ports leave an 8px gap');
      assert.equal(path.end.y, 124);
      assert.ok(path.label.y > 12 && path.label.y < 124, 'The arch fits the top routing band');
      assert.equal(path.label.y, path.start.y - 0.75 * path.bend);
    }
  }
  for (const [pair, path] of paths) {
    const [from, to] = pair.split(':');
    const reverse = paths.get(`${to}:${from}`);
    assert.notEqual(path.d, reverse.d);
    assert.equal(Math.abs(path.start.x - reverse.end.x), 16, 'Opposite directions use different ports');
    assert.equal(Math.abs(path.label.y - reverse.label.y), 27, 'Opposite arch labels remain separated');
  }
  assert.ok(paths.get('0:2').label.y < paths.get('0:1').label.y);
  assert.ok(paths.get('2:0').label.y < paths.get('1:0').label.y);
}

for (const stageWidth of [540, 720, 960]) {
  for (const workerCount of [3, 7]) {
    const area = {...bounds, width: stageWidth};
    const nodeWidth = (stageWidth - 40) / 3;
    const nodeRow = {left: bounds.left, top: bounds.top + 132, width: stageWidth, height: 110};
    const node = {...nodeRow, left: bounds.left + nodeWidth + 20, width: nodeWidth};
    const columns = Math.min(4, workerCount);
    const workerWidth = (stageWidth - 12 * (columns - 1)) / columns;
    const workerRow = {left: bounds.left, top: nodeRow.top + nodeRow.height + 112,
      width: stageWidth, height: 212};
    const workers = Array.from({length: workerCount}, (_, index) => ({
      left: bounds.left + (index % columns) * (workerWidth + 12),
      top: workerRow.top + Math.floor(index / columns) * 112,
      width: workerWidth, height: 100,
    }));
    for (const [index, worker] of workers.entries()) {
      const request = workerTrafficPath(worker, node, area, true, workerRow, nodeRow, index % 3, 3);
      const response = workerTrafficPath(node, worker, area, false, workerRow, nodeRow, index % 3, 3);
      checkCurve(request, [node, ...workers]);
      checkCurve(response, [node, ...workers]);
      assert.notEqual(request.d, response.d);
      assert.equal(Math.abs(request.end.x - response.start.x), 16);
      assert.equal(request.start.y, worker.top - bounds.top - 8);
      assert.equal(request.end.y, node.top - bounds.top + node.height + 8);
      assert.ok(request.label.y > request.bandTop && request.label.y < request.bandBottom);
      assert.ok(response.label.y > response.bandTop && response.label.y < response.bandBottom);
      assert.ok(Math.abs(request.label.y - response.label.y) >= 20,
        'Opposite worker messages use different positions along their curves');
      assert.equal(request.viaGutter, index >= columns);
      assert.equal(request.segments.length, index >= columns ? 3 : 1,
        'First-row workers use one direct curve; lower workers go through a gutter');
    }
  }
}

assert.equal(trafficPath({left: 0, top: 0, width: 100, height: 100},
  {left: 0, top: 0, width: 100, height: 100}, {left: 0, top: 0}), null);
console.log('Traffic curve checks passed: smooth arches, separate directions, card clearance, and lower-worker gutters.');
