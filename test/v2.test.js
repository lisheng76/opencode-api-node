'use strict';

// Smoke tests for the opencode v2 API path against a mock v2 backend.
// Run: npm test
// The v1 mock suite lives in test/api.test.js.

const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const http = require('node:http');
const net = require('node:net');
const { spawn } = require('node:child_process');
const path = require('node:path');

const SERVER_JS = path.join(__dirname, '..', 'server.js');
const API_KEY = 'test-secret-key';
const BACKEND_PASSWORD = 'backend-secret';

function getFreePort() {
  return new Promise((resolve, reject) => {
    const s = net.createServer();
    s.once('error', reject);
    s.listen(0, '127.0.0.1', () => {
      const { port } = s.address();
      s.close(() => resolve(port));
    });
  });
}

function readJson(req) {
  return new Promise((resolve, reject) => {
    let raw = '';
    req.on('data', (c) => { raw += c; });
    req.on('end', () => {
      try {
        resolve(raw ? JSON.parse(raw) : {});
      } catch (e) {
        reject(e);
      }
    });
    req.on('error', reject);
  });
}

// ---- mock opencode v2 backend ----
const backendCalls = { synthetic: [], prompt: [], modelSwitch: [] };
const sessions = new Map();

function makeSession(id) {
  return {
    id,
    projectID: 'proj',
    title: 'mock',
    model: { id: 'mock-model', providerID: 'opencode' },
    cost: 0,
    tokens: { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
    time: { created: Date.now(), updated: Date.now() },
    location: { directory: '/' },
    messages: [],
  };
}

const backend = http.createServer(async (req, res) => {
  const send = (code, obj) => {
    res.writeHead(code, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify(obj));
  };
  const url = (req.url || '').split('?')[0];
  const auth = req.headers.authorization || '';
  if (auth !== `Basic ${Buffer.from(`opencode:${BACKEND_PASSWORD}`).toString('base64')}`) {
    return send(401, { _tag: 'UnauthorizedError', message: 'Authentication required' });
  }

  if (req.method === 'GET' && url === '/api/info') {
    return send(200, { version: '2.4.1', pid: 1, hostname: 'mock' });
  }
  if (req.method === 'GET' && url === '/api/model') {
    return send(200, {
      data: [
        { id: 'mock-model', modelID: 'mock-model', providerID: 'opencode', type: 'chat', name: 'Mock', enabled: true, capabilities: { input: ['text', 'image'] } },
        { id: 'other-model', modelID: 'other-model', providerID: 'otherprov', type: 'chat', name: 'Other', enabled: true, capabilities: { input: ['text'] } },
        { id: 'mock-model', modelID: 'mock-model', providerID: 'otherprov', type: 'chat', name: 'Dup', enabled: true, capabilities: { input: ['text'] } },
      ],
    });
  }
  if (req.method === 'GET' && url === '/api/event') {
    res.writeHead(200, {
      'Content-Type': 'text/event-stream',
      'Cache-Control': 'no-cache',
      Connection: 'keep-alive',
    });
    const frame = (obj) => `data: ${JSON.stringify(obj)}\n\n`;
    res.write(frame({ type: 'server.connected', data: {} }));
    // Replay the run of whichever session just got a prompt.
    const poll = setInterval(() => {
      const pending = pendingRuns.shift();
      if (!pending) return;
      const { sessionID, text, reasoning } = pending;
      const data = { sessionID, assistantMessageID: 'msg_1', ordinal: 0 };
      if (reasoning) {
        res.write(frame({ type: 'session.reasoning.delta', data: { ...data, delta: reasoning } }));
      }
      res.write(frame({ type: 'session.text.delta', data: { ...data, delta: text } }));
      res.write(frame({ type: 'session.execution.succeeded', data: { sessionID } }));
    }, 20);
    req.on('close', () => clearInterval(poll));
    return;
  }
  if (req.method === 'POST' && url === '/api/session') {
    const body = await readJson(req);
    const id = 'ses_mock_v2';
    const session = makeSession(id);
    if (body.model) session.model = body.model;
    sessions.set(id, session);
    return send(200, { data: session });
  }
  const m = req.method === 'GET' && /^\/api\/session\/([^/]+)(\/message)?$/.exec(url);
  if (m) {
    const session = sessions.get(m[1]);
    if (!session) return send(404, { _tag: 'SessionNotFoundError', message: 'session not found' });
    if (m[2] === '/message') {
      return send(200, { data: session.messages, cursor: { previous: null, next: null } });
    }
    return send(200, { data: session });
  }
  const synth = req.method === 'POST' && /^\/api\/session\/([^/]+)\/synthetic$/.exec(url);
  if (synth) {
    const body = await readJson(req);
    backendCalls.synthetic.push({ sessionID: synth[1], body });
    return send(200, { data: { id: 'msg_syn', type: 'synthetic', text: body.text } });
  }
  const modelSwitch = req.method === 'POST' && /^\/api\/session\/([^/]+)\/model$/.exec(url);
  if (modelSwitch) {
    const body = await readJson(req);
    backendCalls.modelSwitch.push({ sessionID: modelSwitch[1], body });
    const session = sessions.get(modelSwitch[1]);
    if (session) session.model = body.model;
    res.writeHead(204);
    return res.end();
  }
  const prompt = req.method === 'POST' && /^\/api\/session\/([^/]+)\/prompt$/.exec(url);
  if (prompt) {
    const body = await readJson(req);
    backendCalls.prompt.push({ sessionID: prompt[1], body });
    const session = sessions.get(prompt[1]);
    if (!session) return send(404, { _tag: 'SessionNotFoundError', message: 'session not found' });
    session.messages.unshift({
      id: 'msg_user',
      time: { created: Date.now() },
      text: body.text,
      type: 'user',
    });
    const reply = body.text.includes('think') ? 'mock reply with thinking' : 'mock reply';
    const reasoning = body.text.includes('think') ? 'mock thought' : '';
    session.messages.unshift({
      id: 'msg_1',
      time: { created: Date.now(), completed: Date.now() },
      type: 'assistant',
      agent: 'build',
      model: session.model,
      content: [
        ...(reasoning ? [{ type: 'reasoning', text: reasoning }] : []),
        { type: 'text', text: reply },
      ],
      finish: 'stop',
      tokens: { input: 3, output: 4, reasoning: reasoning ? 2 : 0, cache: { read: 0, write: 0 } },
    });
    session.messages.unshift({ id: 'msg_idle', time: { created: Date.now() }, type: 'idle', outcome: 'succeeded' });
    pendingRuns.push({ sessionID: prompt[1], text: reply, reasoning });
    return send(200, { data: { id: 'msg_user', type: 'user', payload: { text: body.text } } });
  }
  return send(404, { _tag: 'NotFound', message: 'not found' });
});

const pendingRuns = [];

// ---- server under test ----
let base;
let child;

async function waitForHealth(url) {
  for (let i = 0; i < 50; i++) {
    try {
      const r = await fetch(`${url}/health`);
      if (r.ok) return;
    } catch { /* retry */ }
    await new Promise((r) => setTimeout(r, 200));
  }
  throw new Error(`server never became healthy: ${url}`);
}

before(async () => {
  await new Promise((resolve) => backend.listen(0, '127.0.0.1', resolve));
  const backendPort = backend.address().port;
  const frontendPort = await getFreePort();
  base = `http://127.0.0.1:${frontendPort}`;
  child = spawn(process.execPath, [SERVER_JS], {
    env: {
      ...process.env,
      PORT: String(frontendPort),
      OPENCODE_URL: `http://127.0.0.1:${backendPort}`,
      OPENCODE_API_VERSION: 'v2',
      OPENCODE_SERVER_PASSWORD: BACKEND_PASSWORD,
      API_KEY,
    },
    stdio: 'pipe',
  });
  child.stderr.on('data', (d) => process.stderr.write(`[server] ${d}`));
  await waitForHealth(base);
});

after(() => {
  child && child.kill();
  backend.close();
});

const auth = { Authorization: `Bearer ${API_KEY}` };

test('GET /health reports ok against the v2 backend', async () => {
  const r = await fetch(`${base}/health`);
  assert.equal(r.status, 200);
  assert.deepEqual(await r.json(), { status: 'ok', opencode: true });
});

test('GET /v1/models lists the v2 catalog', async () => {
  const r = await fetch(`${base}/v1/models`, { headers: auth });
  assert.equal(r.status, 200);
  const body = await r.json();
  assert.equal(body.object, 'list');
  const ids = body.data.map((m) => m.id).sort();
  assert.deepEqual(ids, ['mock-model', 'otherprov/mock-model', 'otherprov/other-model']);
});

test('POST /v1/chat/completions (non-stream) uses the v2 prompt flow', async () => {
  backendCalls.synthetic.length = 0;
  backendCalls.prompt.length = 0;
  const r = await fetch(`${base}/v1/chat/completions`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', ...auth },
    body: JSON.stringify({
      model: 'mock-model',
      messages: [
        { role: 'system', content: 'sys prompt' },
        { role: 'user', content: 'first' },
        { role: 'assistant', content: 'prior answer' },
        { role: 'user', content: 'second' },
      ],
    }),
  });
  assert.equal(r.status, 200);
  const body = await r.json();
  assert.equal(body.object, 'chat.completion');
  assert.equal(body.model, 'mock-model');
  assert.equal(body.choices[0].message.content, 'mock reply');
  assert.equal(body.choices[0].finish_reason, 'stop');
  assert.deepEqual(body.usage, {
    prompt_tokens: 3,
    completion_tokens: 4,
    total_tokens: 7,
    completion_tokens_details: { reasoning_tokens: 0 },
  });
  assert.ok(body.session_id.startsWith('ses_'));

  // History replay goes through /synthetic, the live turn through /prompt.
  assert.equal(backendCalls.synthetic.length, 1);
  assert.match(backendCalls.synthetic[0].body.text, /sys prompt/);
  assert.match(backendCalls.synthetic[0].body.text, /User: first/);
  assert.match(backendCalls.synthetic[0].body.text, /Assistant: prior answer/);
  assert.equal(backendCalls.prompt.length, 1);
  assert.equal(backendCalls.prompt[0].body.text, 'second');
});

test('POST /v1/chat/completions (stream) forwards v2 deltas', async () => {
  const r = await fetch(`${base}/v1/chat/completions`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', ...auth },
    body: JSON.stringify({
      model: 'mock-model',
      messages: [{ role: 'user', content: 'second' }],
      stream: true,
      stream_options: { include_usage: true },
    }),
  });
  assert.equal(r.status, 200);
  const text = await r.text();
  assert.match(text, /"content":"mock reply"/);
  assert.match(text, /"finish_reason":"stop"/);
  assert.match(text, /"usage":\{/);
  assert.match(text, /\[DONE\]/);
});

test('POST /v1/chat/completions (stream) forwards reasoning when asked', async () => {
  const r = await fetch(`${base}/v1/chat/completions`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', ...auth },
    body: JSON.stringify({
      model: 'mock-model',
      messages: [{ role: 'user', content: 'think about it' }],
      stream: true,
      include_reasoning: true,
    }),
  });
  const text = await r.text();
  assert.match(text, /"reasoning_content":"mock thought"/);
});

test('POST /v1/chat/completions reuses session_id and switches model', async () => {
  backendCalls.modelSwitch.length = 0;
  const first = await fetch(`${base}/v1/chat/completions`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', ...auth },
    body: JSON.stringify({
      model: 'mock-model',
      messages: [{ role: 'user', content: 'first' }],
    }),
  });
  const firstBody = await first.json();
  const sessionId = firstBody.session_id;

  const second = await fetch(`${base}/v1/chat/completions`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', ...auth },
    body: JSON.stringify({
      model: 'otherprov/other-model',
      session_id: sessionId,
      messages: [{ role: 'user', content: 'second' }],
    }),
  });
  const secondBody = await second.json();
  assert.equal(secondBody.session_id, sessionId);
  assert.equal(backendCalls.modelSwitch.length, 1);
  assert.deepEqual(backendCalls.modelSwitch[0].body.model, {
    id: 'other-model',
    providerID: 'otherprov',
  });
});

test('POST /v1/chat/completions rejects an unknown session_id', async () => {
  const r = await fetch(`${base}/v1/chat/completions`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', ...auth },
    body: JSON.stringify({
      model: 'mock-model',
      session_id: 'ses_missing',
      messages: [{ role: 'user', content: 'hi' }],
    }),
  });
  assert.equal(r.status, 404);
  const body = await r.json();
  assert.equal(body.error.code, 'session_not_found');
});

test('POST /v1/completions (non-stream) works against v2', async () => {
  const r = await fetch(`${base}/v1/completions`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', ...auth },
    body: JSON.stringify({ model: 'mock-model', prompt: 'hello' }),
  });
  assert.equal(r.status, 200);
  const body = await r.json();
  assert.equal(body.object, 'text_completion');
  assert.equal(body.choices[0].text, 'mock reply');
});
