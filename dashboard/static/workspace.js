import {byId} from './api.js';

export function setupWorkspace() {
  for (const [dialogId, openId, closeId] of [
    ['settings-dialog', 'open-settings', 'close-settings'],
  ]) {
    const dialog = byId(dialogId);
    const opener = byId(openId);
    opener.addEventListener('click', () => {
      byId(`${dialogId}-feedback`).hidden = true;
      if (!dialog.open) dialog.showModal();
    });
    byId(closeId).addEventListener('click', () => dialog.close());
    dialog.addEventListener('close', () => opener.focus());
  }

  const toggle = byId('open-failures');
  const controls = byId('live-controls-content');
  toggle.addEventListener('click', () => {
    controls.hidden = !controls.hidden;
    toggle.setAttribute('aria-expanded', String(!controls.hidden));
  });
}

export function showWorkspaceNotice(message, error) {
  for (const id of ['settings-dialog']) {
    const feedback = byId(`${id}-feedback`);
    feedback.hidden = !byId(id).open;
    feedback.textContent = message;
    feedback.classList.toggle('error', error);
  }
  const feedback = byId('live-controls-feedback');
  feedback.hidden = byId('live-controls-content').hidden;
  feedback.textContent = message;
  feedback.classList.toggle('error', error);
}
