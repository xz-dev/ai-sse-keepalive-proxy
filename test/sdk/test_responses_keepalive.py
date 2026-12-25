"""Real OpenAI Python SDK regression for Responses SSE heartbeats.

Builds the proxy from this checkout, runs it with short HEADER_WAIT and
IDLE_INTERVAL in front of a controlled upstream that emits one valid
Responses stream after configurable silence, and consumes it with
AsyncOpenAI ``responses.stream(...).get_final_response()``.

    python -B -m unittest discover -s test/sdk -v
"""

import asyncio
import http.server
import json
import os
import pathlib
import socket
import subprocess
import tempfile
import threading
import time
import unittest
import urllib.request

from openai import AsyncOpenAI

ROOT = pathlib.Path(__file__).resolve().parents[2]
HEADER_WAIT = 0.2
IDLE_INTERVAL = 0.2


def frame(event):
    return f"event: {event['type']}\ndata: {json.dumps(event)}\n\n".encode()


RESPONSE = {
    "id": "resp_keepalive",
    "object": "response",
    "created_at": 1,
    "model": "test-model",
    "parallel_tool_calls": True,
    "tool_choice": "auto",
    "tools": [],
}
TEXT = {"type": "output_text", "text": "pong", "annotations": []}
MESSAGE = {"id": "msg_1", "type": "message", "role": "assistant", "status": "completed", "content": [TEXT]}
CREATED = frame({"type": "response.created", "sequence_number": 0, "response": {**RESPONSE, "status": "in_progress", "output": []}})
REST = b"".join(
    frame(event)
    for event in [
        {"type": "response.output_item.added", "sequence_number": 1, "output_index": 0, "item": {**MESSAGE, "status": "in_progress", "content": []}},
        {"type": "response.content_part.added", "sequence_number": 2, "item_id": "msg_1", "output_index": 0, "content_index": 0, "part": {**TEXT, "text": ""}},
        {"type": "response.output_text.delta", "sequence_number": 3, "item_id": "msg_1", "output_index": 0, "content_index": 0, "delta": "pong", "logprobs": []},
        {"type": "response.output_item.done", "sequence_number": 4, "output_index": 0, "item": MESSAGE},
        {"type": "response.completed", "sequence_number": 5, "response": {**RESPONSE, "status": "completed", "output": [MESSAGE]}},
    ]
)


class Upstream(http.server.BaseHTTPRequestHandler):
    """HTTP/1.0 SSE upstream: silence, real creation, silence, the rest."""

    def do_POST(self):
        self.rfile.read(int(self.headers["Content-Length"]))
        self.server.paths.append(self.path)
        time.sleep(self.server.startup_delay)
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        if self.server.truncate:
            self.send_header("Content-Length", str(len(self.server.created) + 1))
        self.end_headers()
        created = self.server.created
        split = self.server.split_at
        self.wfile.write(created[:split])
        time.sleep(self.server.idle_delay)
        if not self.server.truncate:
            self.wfile.write(created[split:] + REST)

    def log_message(self, *args):
        pass


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class ResponsesKeepaliveSDKTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        binary = os.path.join(cls.tmp.name, "proxy")
        subprocess.run(["go", "build", "-o", binary, "."], cwd=ROOT, check=True)
        cls.upstream = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Upstream)
        cls.upstream.daemon_threads = True
        threading.Thread(target=cls.upstream.serve_forever, daemon=True).start()
        listen = f"127.0.0.1:{free_port()}"
        env = dict(
            os.environ,
            UPSTREAM_URL=f"http://127.0.0.1:{cls.upstream.server_port}",
            LISTEN_ADDR=listen,
            HEADER_WAIT=f"{int(HEADER_WAIT * 1000)}ms",
            IDLE_INTERVAL=f"{int(IDLE_INTERVAL * 1000)}ms",
        )
        cls.proxy = subprocess.Popen([binary], env=env)
        cls.url = f"http://{listen}"
        deadline = time.monotonic() + 10
        while True:
            try:
                urllib.request.urlopen(cls.url + "/healthz", timeout=1).close()
                break
            except OSError:
                if time.monotonic() > deadline or cls.proxy.poll() is not None:
                    raise
                time.sleep(0.05)

    @classmethod
    def tearDownClass(cls):
        cls.proxy.terminate()
        cls.proxy.wait(timeout=10)
        cls.upstream.shutdown()
        cls.upstream.server_close()
        cls.tmp.cleanup()

    def setUp(self):
        self.upstream.startup_delay = 0.0
        self.upstream.idle_delay = 0.0
        self.upstream.created = CREATED
        self.upstream.truncate = False
        self.upstream.split_at = len(CREATED)
        self.upstream.paths = []

    def raw(self):
        """Proxied bytes for the same request, to prove heartbeats occur."""
        body = b'{"model":"test-model","input":"ping","stream":true}'
        request = urllib.request.Request(self.url + "/v1/responses", data=body, headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.read()

    def assert_sdk_completes(self, base_path, upstream_path):
        async def consume():
            async with AsyncOpenAI(base_url=self.url + base_path, api_key="test-key", max_retries=0, timeout=10) as client:
                async with client.responses.stream(model="test-model", input="ping") as stream:
                    return await stream.get_final_response()

        self.upstream.paths = []
        final = asyncio.run(consume())
        self.assertEqual((final.id, final.status, final.output_text), ("resp_keepalive", "completed", "pong"))
        self.assertEqual(self.upstream.paths, [upstream_path])  # exactly one generation attempt

    def test_valid_stream_without_heartbeat(self):
        self.assertEqual(self.raw(), CREATED + REST)
        self.assert_sdk_completes("/v1", "/v1/responses")

    def test_startup_silence_then_valid_stream(self):
        self.upstream.startup_delay = 2.5 * HEADER_WAIT
        raw = self.raw()
        self.assertTrue(raw.endswith(CREATED + REST) and len(raw) > len(CREATED + REST), raw)
        for base_path, upstream_path in [("/v1", "/v1/responses"), ("", "/responses"), ("/backend-api/codex", "/backend-api/codex/responses")]:
            with self.subTest(upstream_path):
                self.assert_sdk_completes(base_path, upstream_path)

    def test_startup_comment_before_bom_and_data_only_creation(self):
        data = CREATED.split(b"\n", 1)[1]
        self.upstream.created = b"\xef\xbb\xbf" + data
        self.assertEqual(self.raw(), self.upstream.created + REST)
        self.upstream.startup_delay = 2.5 * HEADER_WAIT
        self.upstream.split_at = 2
        self.upstream.idle_delay = 0.5 * IDLE_INTERVAL
        raw = self.raw()
        self.assertTrue(raw.startswith(b": keepalive\n\n") and raw.endswith(data + REST))
        self.assertNotIn(b"\xef\xbb\xbf", raw)
        self.assert_sdk_completes("/v1", "/v1/responses")

    def test_idle_inside_creation_json(self):
        self.upstream.split_at = CREATED.index(b'"response.created"')
        self.upstream.idle_delay = 2.5 * IDLE_INTERVAL
        self.assert_sdk_completes("/v1", "/v1/responses")

    def test_read_failure_after_comment(self):
        async def consume():
            async with AsyncOpenAI(base_url=self.url + "/v1", api_key="test-key", max_retries=0, timeout=10) as client:
                stream = await client.responses.create(model="test-model", input="ping", stream=True)
                return [event.type async for event in stream]

        self.upstream.truncate = True
        cases = [
            (b": checkpoint", 0, 1.5 * IDLE_INTERVAL),
            (b"event: response.completed\n: checkpoint", 0, 1.5 * IDLE_INTERVAL),
            (b"data:\n: checkpoint\n", 1.5 * HEADER_WAIT, 0),
        ]
        for suffix, startup_delay, idle_delay in cases:
            with self.subTest(suffix):
                self.upstream.startup_delay = startup_delay
                self.upstream.idle_delay = idle_delay
                self.upstream.created = CREATED + suffix
                self.upstream.split_at = len(self.upstream.created)
                self.assertEqual(asyncio.run(consume()), ["response.created", "error"])
        self.assertEqual(self.upstream.paths, ["/v1/responses"] * len(cases))

    def test_post_creation_idle_then_completion(self):
        self.upstream.idle_delay = 3.5 * IDLE_INTERVAL
        raw = self.raw()
        self.assertTrue(raw.startswith(CREATED) and raw.endswith(REST), raw)
        self.assertGreaterEqual(raw[len(CREATED) : -len(REST)].count(b"\n\n"), 2, raw)
        self.assert_sdk_completes("/v1", "/v1/responses")


if __name__ == "__main__":
    unittest.main()
