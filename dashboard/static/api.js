export async function request(path, options = {}) {
  const response = await fetch(path, {signal: AbortSignal.timeout(25000), ...options});
  if (!response.ok) {
    const body = await response.json().catch(() => ({}));
    const detail = body.detail;
    const message = typeof detail === 'string' ? detail : detail?.message;
    const error = new Error(message || `Request failed (${response.status}). Check the current state and retry.`);
    error.status = response.status;
    throw error;
  }
  return response;
}

export async function getJSON(path) {
  return (await request(path, {cache: 'no-store'})).json();
}

export async function post(path, body, options = {}) {
  return (await request(path, {method: 'POST', headers: {'Content-Type': 'application/json'},
    ...(body === undefined ? {} : {body: JSON.stringify(body)}), ...options})).json();
}

export const byId = id => document.getElementById(id);
export const escapeHTML = value => String(value ?? '').replace(/[&<>"']/g,
  char => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'}[char]));
