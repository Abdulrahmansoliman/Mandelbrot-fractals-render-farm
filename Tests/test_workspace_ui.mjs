import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';

const elements = new Map();
function element(id) {
  if (!elements.has(id)) elements.set(id, {
    open: false, hidden: true, listeners: {}, textContent: '',
    classList: {toggle(name, value) { this[name] = value; }},
    addEventListener(name, callback) { this.listeners[name] = callback; },
    setAttribute(name, value) { this[name] = value; },
    showModal() { this.open = true; },
    close() { this.open = false; this.listeners.close?.(); },
    focus() { this.focused = true; },
  });
  return elements.get(id);
}
globalThis.document = {getElementById: element};
const {setupWorkspace, showWorkspaceNotice} = await import('../dashboard/static/workspace.js');
setupWorkspace();

for (const [dialog, open, close] of [
  ['settings-dialog', 'open-settings', 'close-settings'],
]) {
  element(open).listeners.click();
  assert.equal(element(dialog).open, true);
  showWorkspaceNotice('The operation failed. Try again.', true);
  assert.equal(element(`${dialog}-feedback`).hidden, false, 'Errors must be visible inside the active modal');
  assert.equal(element(`${dialog}-feedback`).classList.error, true);
  element(close).listeners.click();
  assert.equal(element(dialog).open, false);
  assert.equal(element(open).focused, true, 'Closing a modal must return keyboard focus to its opener');
  element(open).listeners.click();
  assert.equal(element(`${dialog}-feedback`).hidden, true, 'Reopening must clear old feedback');
  element(dialog).close();
}

element('open-failures').listeners.click();
assert.equal(element('live-controls-content').hidden, false);
assert.equal(element('open-failures')['aria-expanded'], 'true');
assert.equal(element('live-controls-content').open, false, 'Live controls must not open a modal');
showWorkspaceNotice('Connection restored.', false);
assert.equal(element('live-controls-feedback').hidden, false);
assert.equal(element('live-controls-feedback').textContent, 'Connection restored.');
showWorkspaceNotice('Could not apply the rule.', true);
assert.equal(element('live-controls-feedback').classList.error, true);
element('open-failures').listeners.click();
assert.equal(element('live-controls-content').hidden, true);
assert.equal(element('open-failures')['aria-expanded'], 'false');
element('open-failures').listeners.click();
assert.equal(element('live-controls-feedback').textContent, 'Could not apply the rule.', 'Collapsing controls must preserve feedback and inputs');

const html = readFileSync(new URL('../dashboard/static/index.html', import.meta.url), 'utf8');
const ids = [...html.matchAll(/\bid="([^"]+)"/g)].map(match => match[1]);
assert.equal(ids.length, new Set(ids).size, 'Controls must keep unique IDs after being moved into dialogs');
const main = html.slice(html.indexOf('<main'), html.indexOf('</main>'));
assert.ok(main.includes('id="cluster-summary"') && main.includes('id="cluster-health"'));
assert.ok(main.includes('id="simulation-status"'), 'Run status must remain visible outside settings');
assert.ok(!main.includes('id="job-form"'));
assert.ok(main.includes('id="network-fault-form"'));
assert.ok(main.indexOf('id="live-controls-content"') < main.indexOf('class="workspace"'), 'Live controls belong above Compute and Output');
assert.ok(!html.includes('id="failure-dialog"'));
console.log('Workspace checks passed: inline live controls, accessible toggle, visible errors, settings dialog, and persistent live status.');
