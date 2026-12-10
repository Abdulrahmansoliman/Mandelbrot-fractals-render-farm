export function trafficPath(from, to, bounds, fromCircular = false, toCircular = false) {
  const center = box => ({x: box.left - bounds.left + box.width / 2,
    y: box.top - bounds.top + box.height / 2});
  const a = center(from), b = center(to);
  const dx = b.x - a.x, dy = b.y - a.y;
  const distance = Math.hypot(dx, dy);
  if (!distance) return null;

  const bend = 58;
  const control = {x: (a.x + b.x) / 2 - dy / distance * bend,
    y: (a.y + b.y) / 2 + dx / distance * bend};
  const edge = (point, box, circular) => {
    const vx = control.x - point.x, vy = control.y - point.y;
    const length = Math.hypot(vx, vy);
    const radius = circular ? box.width / 2
      : Math.min(box.width / 2 / (Math.abs(vx) / length || 1e-6),
        box.height / 2 / (Math.abs(vy) / length || 1e-6));
    return {x: point.x + vx / length * (radius + 10),
      y: point.y + vy / length * (radius + 10)};
  };
  const start = edge(a, from, fromCircular), end = edge(b, to, toCircular);
  const label = {x: (start.x + 2 * control.x + end.x) / 4,
    y: (start.y + 2 * control.y + end.y) / 4};
  let angle = Math.atan2(end.y - start.y, end.x - start.x) * 180 / Math.PI;
  if (angle > 90) angle -= 180;
  if (angle < -90) angle += 180;
  return {d: `M${start.x},${start.y} Q${control.x},${control.y} ${end.x},${end.y}`,
    label, angle};
}

export function raftTrafficPath(from, to, bounds, fromIndex, toIndex) {
  if (fromIndex === toIndex) return null;

  const forward = fromIndex < toIndex;
  const outer = Math.abs(fromIndex - toIndex) === 2;
  const bend = outer ? (forward ? 100 : 136) : (forward ? 48 : 84);
  const port = box => ({
    x: box.left - bounds.left + box.width / 2 + (forward ? -8 : 8),
    y: box.top - bounds.top - 8,
  });
  const start = port(from), end = port(to);
  const bendY = Math.min(start.y, end.y) - bend;
  const segment = {start, end,
    control1: {x: start.x, y: bendY}, control2: {x: end.x, y: bendY}};
  const label = cubicPoint(segment, 0.5);
  return {d: cubicPath([segment]), label, angle: 0, start, end, outer, bend,
    segments: [segment], laneY: label.y,
    horizontal: {left: Math.min(start.x, end.x), right: Math.max(start.x, end.x)}};
}

export function workerTrafficPath(from, to, bounds, workerFrom, workerRowBox, nodeRowBox, laneIndex, laneCount) {
  const worker = workerFrom ? from : to;
  const node = workerFrom ? to : from;
  const portOffset = workerFrom ? -8 : 8;
  const nodePoint = {
    x: node.left - bounds.left + node.width / 2 + portOffset,
    y: node.top - bounds.top + node.height + 8,
  };
  const workerPoint = {
    x: worker.left - bounds.left + worker.width / 2 + portOffset,
    y: worker.top - bounds.top - 8,
  };
  const bandTop = nodeRowBox.top - bounds.top + nodeRowBox.height + 8;
  const bandBottom = workerRowBox.top - bounds.top - 8;
  const viaGutter = worker.top > workerRowBox.top + 1;
  const entrance = viaGutter
    ? {x: worker.left - bounds.left - 6, y: bandBottom} : workerPoint;
  const middleY = (nodePoint.y + entrance.y) / 2;
  const segments = [{start: nodePoint, end: entrance,
    control1: {x: nodePoint.x, y: middleY}, control2: {x: entrance.x, y: middleY}}];
  const label = cubicPoint(segments[0], workerFrom ? 0.65 : 0.35);
  if (viaGutter) {
    const corner = {x: entrance.x, y: worker.top - bounds.top - 6};
    segments.push({start: entrance, end: corner,
      control1: {x: entrance.x, y: entrance.y + (corner.y - entrance.y) / 3},
      control2: {x: entrance.x, y: entrance.y + 2 * (corner.y - entrance.y) / 3}});
    segments.push({start: corner, end: workerPoint, control1: corner,
      control2: {x: workerPoint.x, y: workerPoint.y - 2}});
  }
  const route = workerFrom ? segments.toReversed().map(segment => ({
    start: segment.end, end: segment.start,
    control1: segment.control2, control2: segment.control1,
  })) : segments;
  const points = [route[0].start, ...route.map(segment => segment.end)];

  return {d: cubicPath(route), label, angle: 0, labelWidth: 95,
    start: points[0], end: points.at(-1), points, segments: route, viaGutter, bandTop, bandBottom,
    horizontal: {left: label.x - 47.5, right: label.x + 47.5}};
}

function cubicPath(segments) {
  const start = segments[0].start;
  return `M${start.x},${start.y}` + segments.map(({control1, control2, end}) =>
    ` C${control1.x},${control1.y} ${control2.x},${control2.y} ${end.x},${end.y}`).join('');
}

function cubicPoint({start, control1, control2, end}, t) {
  const u = 1 - t;
  return {
    x: u ** 3 * start.x + 3 * u ** 2 * t * control1.x + 3 * u * t ** 2 * control2.x + t ** 3 * end.x,
    y: u ** 3 * start.y + 3 * u ** 2 * t * control1.y + 3 * u * t ** 2 * control2.y + t ** 3 * end.y,
  };
}
