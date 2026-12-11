import assert from 'node:assert/strict';
import {request} from '../dashboard/static/api.js';

globalThis.fetch = async () => { throw new TypeError('Failed to fetch'); };
await assert.rejects(request('/dashboard/history'), /Could not reach.*refreshing/);
await assert.rejects(request('/simulation/chaos/cancel', {method: 'POST'}), /may still have run/);
globalThis.fetch = async () => ({ok: false, status: 422, json: async () => ({detail: [{msg: 'Choose 1 to 3 workers'}]})});
await assert.rejects(request('/simulation/new', {method: 'POST'}), /Choose 1 to 3 workers/);
console.log('Network errors explain retry safety and validation errors preserve the server message.');
