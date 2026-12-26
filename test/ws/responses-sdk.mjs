// Standalone consumer: no Pi or companion imports. Pass a relay and a directory with openai and ws installed.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { createRequire } from 'node:module';
import { resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';

const [relay, root] = process.argv.slice(2);
assert.ok(relay && root, 'pass a relay executable and SDK directory');
const require = createRequire(resolve(root, 'package.json'));
const { OpenAI } = require('openai');
const { ResponsesWS } = require('openai/resources/responses/ws');
const { WebSocketServer, WebSocket } = require('ws');
const host = '127.0.0.1';
const origin = new WebSocketServer({ host, port: 0, perMessageDeflate: false });
await once(origin, 'listening');
const child = spawn(relay, [], { env: {
  LISTEN_ADDR: `${host}:0`, UPSTREAM_URL: `http://${host}:${origin.address().port}`,
  WS_PING_INTERVAL: '2s', WS_PING_TIMEOUT: '1s', WS_RESPONSES_KEEPALIVE: 'true',
}, stdio: ['ignore', 'ignore', 'pipe'] });
const ready = Promise.withResolvers();
createInterface({ input: child.stderr }).on('line', line => {
  const match = line.match(/listening on 127\.0\.0\.1:(\d+)/);
  if (match) ready.resolve(`${host}:${match[1]}`);
});
child.once('exit', () => ready.reject(new Error('relay exited before readiness')));
const heartbeat = { type: 'keepalive' };
const created = { type: 'response.created', response: { id: 'resp_test', status: 'in_progress' } };
const delta = { type: 'response.output_text.delta', delta: 'ok', sequence_number: 2 };
const done = { type: 'response.completed', response: { id: 'resp_test', status: 'completed' } };
const error = { type: 'error', status: 504, error: { type: 'server_error', message: 'late rejection' } };
const expected = {
  raw: [heartbeat, created, done], startup: [heartbeat, created, done], mid: [created, heartbeat, delta, done],
  late: [heartbeat, error], lateMid: [created, heartbeat, delta, error], cancel: [done], reuse: [done, heartbeat, done],
};
let connections = 0, creates = 0, cancels = 0;
origin.on('connection', socket => {
  connections++;
  let turn = 0, mode;
  const send = event => socket.send(JSON.stringify(event));
  socket.on('message', (bytes, binary) => {
    assert.ok(!binary);
    const request = JSON.parse(bytes);
    if (request.type === 'response.cancel') {
      assert.equal(mode, 'cancel');
      cancels++;
      return;
    }
    assert.equal(request.type, 'response.create');
    mode ??= request.model;
    assert.equal(request.model, mode);
    creates++;
    if (++turn === 1 && mode === 'reuse') return send(done);
    const mid = mode === 'mid' || mode === 'lateMid';
    if (mid) send(created);
    setTimeout(() => {
      if (mode === 'startup' || mode === 'raw') send(created);
      if (mid) send(delta);
      send(mode.startsWith('late') ? error : done);
    }, 26500);
  });
});

const sockets = [];
try {
  const address = await Promise.race([ready.promise, delay(5000, null, { ref: false })]);
  assert.ok(address, 'relay did not start');
  const client = new OpenAI({ apiKey: 'synthetic', baseURL: `http://${address}`, maxRetries: 0 });
  await Promise.all(Object.entries(expected).map(async ([model, events]) => {
    const request = { type: 'response.create', model, input: [] };
    const received = [], errors = [];
    const terminal = Promise.withResolvers();
    const record = event => {
      received.push(event);
      if (model === 'reuse' && received.length === 1) socket.send(request);
      else if (event.type === 'error' || event.type === done.type) terminal.resolve(true);
    };
    const raw = model === 'raw';
    const socket = raw ? new WebSocket(`ws://${address}/responses`) : new ResponsesWS(client, { reconnect: null });
    sockets.push(socket);
    if (raw) {
      socket.on('message', (data, binary) => {
        assert.ok(!binary);
        if (!received.length) assert.equal(String(data), JSON.stringify(heartbeat));
        record(JSON.parse(data));
      });
      await once(socket, 'open');
      socket.send(JSON.stringify(request));
    } else {
      socket.on('event', record);
      socket.on('error', e => errors.push(e.error));
      socket.send(request);
      if (model === 'cancel') {
        await delay(1000);
        socket.send({ type: 'response.cancel' });
      }
    }
    assert.ok(await Promise.race([terminal.promise, delay(34000, false, { ref: false })]), `${model}: timeout`);
    await delay(150);
    assert.deepEqual(received, events, `${model}: unexpected event sequence`);
    assert.deepEqual(errors, events.includes(error) ? [error] : [], `${model}: unexpected SDK errors`);
  }));
  assert.deepEqual({ connections, creates, cancels }, { connections: 7, creates: 8, cancels: 1 });
  console.log({ passed: Object.keys(expected).length, connections, creates, cancels });
} finally {
  for (const socket of sockets) socket.close();
  child.kill();
  for (const socket of origin.clients) socket.terminate();
  origin.close();
}
