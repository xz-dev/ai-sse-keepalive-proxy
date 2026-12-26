// Pass the relay binary and unchanged companion checkouts with their own Pi SDKs.
import { createServer } from "node:http";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { setTimeout as delay } from "node:timers/promises";
import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";
import { createInterface } from "node:readline";
const [relay, ...roots] = process.argv.slice(2);
assert.ok(relay && roots.length, "pass the relay executable and one or more prepared companion directories");
const { WebSocketServer } = await import(pathToFileURL(roots[0] + "/node_modules/ws/wrapper.mjs"));
const providers = await Promise.all(
  roots.map(async (root) => ({
    provider: (await import(pathToFileURL(root + "/index.ts"))).createOpenAIApiProvider(),
    close: (await import(pathToFileURL(root + "/src/responses-websocket-fetch.ts"))).closeResponsesWebSockets,
  })),
);
const host = "127.0.0.1",
  ms = 26500,
  enabled = process.env.WS_RESPONSES_KEEPALIVE === "true";
const cases = new Map();
let connections = 0,
  extra = 0,
  http = 0;
const server = createServer((_, res) => {
  http++;
  res.writeHead(404).end();
});
const wss = new WebSocketServer({ server, perMessageDeflate: true });
wss.on("connection", (ws) => {
  const socket = ++connections;
  ws.on("message", (data) => {
    const request = JSON.parse(data);
    const item = cases.get(request.model);
    if (!item || request.type !== "response.create") {
      extra++;
      return;
    }
    item.sockets.push(socket);
    const index = item.sockets.length;
    const id = `resp_${socket}_${index}`;
    const text = "ok";
    const msg = {
      id: "msg_" + id,
      type: "message",
      role: "assistant",
      status: "completed",
      content: [{ type: "output_text", text, annotations: [] }],
    };
    let seq = 0;
    const send = (event) => {
      if (ws.readyState === 1) ws.send(JSON.stringify({ ...event, sequence_number: seq++ }));
    };
    const begin = () =>
      send({ type: "response.created", response: { id, status: "in_progress", output: [] } });
    const end = () => {
      send({ type: "response.output_item.added", output_index: 0, item: msg });
      send({ type: "response.output_text.delta", output_index: 0, content_index: 0, delta: text });
      send({ type: "response.output_item.done", output_index: 0, item: msg });
      send({
        type: "response.completed",
        response: {
          id,
          status: "completed",
          output: [msg],
          usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 },
        },
      });
    };
    if (index === 2) {
      begin();
      end();
      return;
    }
    if (item.kind === "mid") begin();
    if (item.kind === "cancel") {
      ws.once("close", () => {
        item.cancelled = true;
      });
      setTimeout(() => item.controller.abort(), ms);
      return;
    }
    setTimeout(() => {
      if (item.kind === "late")
        return send({
          type: "error",
          status: 504,
          error: { code: "gateway_timeout", type: "server_error", message: "fixture late rejection" },
        });
      if (item.kind === "startup") begin();
      end();
    }, ms);
  });
});
server.listen(0, host);
await once(server, "listening");
const port = createServer();
port.listen(0, host);
await once(port, "listening");
const addr = host + ":" + port.address().port;
await new Promise((r) => port.close(r));
const child = spawn(relay, [], {
  env: {
    LISTEN_ADDR: addr,
    UPSTREAM_URL: `http://${host}:${server.address().port}`,
    WS_PING_INTERVAL: "5s",
    WS_PING_TIMEOUT: "2s",
    WS_RESPONSES_KEEPALIVE: String(enabled),
    GOMEMLIMIT: "96MiB",
  },
  stdio: ["ignore", "ignore", "pipe"],
});
const stats = [];
createInterface({ input: child.stderr }).on("line", (line) => {
  const m = line.match(/keepalives=(\d+) pings=(\d+) pongs=(\d+) missed=(\d+)/);
  if (m) stats.push(m.slice(1).map(Number));
});
try {
  for (let n = 0; n < 80; n++) {
    if (
      await fetch(`http://${addr}/healthz`).then(
        (r) => r.ok,
        () => false,
      )
    )
      break;
    assert.ok(child.exitCode === null && n < 79, "relay did not start");
    await delay(25);
  }
  const runs = [];
  for (const [i, { provider }] of providers.entries())
    for (const method of ["stream", "streamSimple"])
      for (const kind of ["startup", "mid", "late", "cancel"]) {
        const name = `test-${i}-${method}-${kind}`;
        const state = { kind, sockets: [], controller: new AbortController() };
        cases.set(name, state);
        const model = {
          id: name,
          name,
          provider: "openai-api-extension",
          api: "openai-responses",
          baseUrl: `http://${addr}/v1`,
          reasoning: false,
          input: ["text"],
          cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
          contextWindow: 128000,
          maxTokens: 1000,
        };
        const ask = (messages) =>
          provider[method](
            model,
            { messages },
            {
              apiKey: "synthetic",
              transport: "websocket-cached",
              sessionId: name,
              maxRetries: 0,
              signal: AbortSignal.any([state.controller.signal, AbortSignal.timeout(ms + 12500)]),
            },
          ).result();
        runs.push(
          (async () => {
            const first = { role: "user", content: "one", timestamp: 1 };
            const out = await ask([first]);
            state.stop = out.stopReason;
            if (kind === "late") {
              state.ok = out.stopReason === "error" && /504/.test(out.errorMessage ?? "");
              return;
            }
            if (kind === "cancel") {
              state.ok = out.stopReason === "aborted";
              return;
            }
            const valid = (o) =>
              o.stopReason === "stop" &&
              o.content.length === 1 &&
              o.content[0].text === "ok" &&
              o.usage.totalTokens === 2;
            state.ok = valid(out);
            if (state.ok && kind === "startup")
              state.ok = valid(await ask([first, out, { role: "user", content: "two", timestamp: 2 }]));
          })(),
        );
      }
  await Promise.allSettled(runs);
  await delay(600);
  const cancelledBeforeTeardown = [...cases.values()].filter(
    (s) => s.kind === "cancel" && s.cancelled,
  ).length;
  for (const entry of providers) entry.close();
  await delay(450);
  let fails = 0;
  for (const [name, s] of cases) {
    const ok =
      s.ok &&
      s.sockets.length === (s.kind === "startup" ? 2 : 1) &&
      new Set(s.sockets).size === 1 &&
      (s.kind !== "cancel" || s.cancelled);
    if (!ok) {
      console.log("failed", name, s.stop, s.sockets.length, !!s.cancelled);
      fails++;
    }
  }
  console.log({
    enabled,
    ms,
    cases: cases.size,
    failed: fails,
    cancelledBeforeTeardown,
    connections,
    creates: [...cases.values()].reduce((n, s) => n + s.sockets.length, 0),
    extra,
    http,
    closed: stats.length,
    heartbeat: stats.reduce((n, s) => n + s[0], 0),
    ping: stats.reduce((n, s) => n + s[1], 0),
    pong: stats.reduce((n, s) => n + s[2], 0),
  });
  assert.equal(cancelledBeforeTeardown, providers.length * 2);
  assert.equal(fails + extra + http, 0);
  assert.equal(connections, cases.size);
  assert.equal(stats.length, cases.size);
  assert.ok(stats.every(([k, p, q, m]) => k === Number(enabled) && m === 0 && p === q && p > 0));
} finally {
  child.kill();
  for (const ws of wss.clients) ws.terminate();
  wss.close();
  server.closeAllConnections();
  server.close();
}
