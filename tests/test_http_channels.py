# Copyright 2026 Küstenlogik
# SPDX-License-Identifier: Apache-2.0
"""Duplex channels over the HTTP/SSE transport, with two hosts on one
sidecar: a channel's frames reach only the session that opened it, and a
session that ends closes its channels and leaves the others open
(Kuestenlogik/Bowire#1014)."""
from __future__ import annotations

import json
import queue
import threading
import urllib.request

import pytest

from bowire_plugin import BowirePlugin
from bowire_plugin._http import _HttpServer
from bowire_plugin._runtime import ERR_CHANNEL_CLOSED


class _Chat(BowirePlugin):
    id = "chat"

    def __init__(self) -> None:
        self.closed: queue.Queue[str] = queue.Queue()

    def open_channel(self, server_url, service, method, metadata, settings, channel):
        channel.on_message(lambda message: channel.send(f"echo:{message}"))
        channel.on_close(lambda: self.closed.put(channel.id))


class _Server:
    def __init__(self) -> None:
        self.plugin = _Chat()
        self.server = _HttpServer(self.plugin, host="127.0.0.1", port=0)
        self.port = self.server.port
        self.session_ended: queue.Queue[str | None] = queue.Queue()
        end_session = self.server._dispatcher.end_session

        def watched(session):
            end_session(session)
            self.session_ended.put(session)

        self.server._dispatcher.end_session = watched
        self._thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self.server.shutdown()
        self._thread.join(timeout=5)

    def sse(self, session: str):
        req = urllib.request.Request(f"http://127.0.0.1:{self.port}/",
                                     headers={"Bowire-Session": session})
        return urllib.request.urlopen(req, timeout=5)

    def call(self, method: str, params: dict, session: str) -> dict:
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}/",
            data=json.dumps({"jsonrpc": "2.0", "id": 1, "method": method,
                             "params": params}).encode(),
            headers={"Content-Type": "application/json", "Bowire-Session": session},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=5) as resp:
            return json.loads(resp.read())


@pytest.fixture
def sidecar():
    running = _Server()
    yield running
    running.stop()


def _next_note(sse) -> dict:
    for raw in sse:
        line = raw.decode().strip()
        if line.startswith("data:"):
            return json.loads(line[5:].strip())
    raise AssertionError("the SSE stream ended")


def _data(channel_id: str, message: str) -> dict:
    return {"jsonrpc": "2.0", "method": "$/channel/data",
            "params": {"channelId": channel_id, "message": message}}


def _closed(channel_id: str) -> dict:
    return {"jsonrpc": "2.0", "method": "$/channel/closed", "params": {"channelId": channel_id}}


def test_a_channels_frames_reach_only_the_session_that_opened_it(sidecar):
    host_a, host_b = sidecar.sse("host-a"), sidecar.sse("host-b")
    try:
        # Both hosts mint the same id; the session tells the channels apart.
        for session in ("host-a", "host-b"):
            opened = sidecar.call("openChannel", {"channelId": "c"}, session)
            assert opened["result"] == {"channelId": "c"}

        # Each read is the next thing on that host's stream: a frame that
        # had leaked across would be sitting there first.
        assert sidecar.call("channel.send", {"channelId": "c", "message": "b1"}, "host-b")["result"] == {}
        assert _next_note(host_b) == _data("c", "echo:b1")
        sidecar.call("channel.send", {"channelId": "c", "message": "a1"}, "host-a")
        assert _next_note(host_a) == _data("c", "echo:a1")

        sidecar.call("channel.close", {"channelId": "c"}, "host-a")
        assert _next_note(host_a) == _closed("c")
        # host-b's channel of the same id is still open.
        sidecar.call("channel.send", {"channelId": "c", "message": "b2"}, "host-b")
        assert _next_note(host_b) == _data("c", "echo:b2")
    finally:
        host_a.close()
        host_b.close()


def test_another_sessions_channel_cannot_be_reached(sidecar):
    host_a = sidecar.sse("host-a")
    try:
        sidecar.call("openChannel", {"channelId": "mine"}, "host-a")
        for method in ("channel.send", "channel.close"):
            reply = sidecar.call(method, {"channelId": "mine", "message": "x"}, "host-b")
            assert reply["error"]["code"] == ERR_CHANNEL_CLOSED
        sidecar.call("channel.send", {"channelId": "mine", "message": "ok"}, "host-a")
        assert _next_note(host_a) == _data("mine", "echo:ok")
    finally:
        host_a.close()


def test_a_session_that_ends_closes_its_channels_and_leaves_the_others_open(sidecar):
    host_a, host_b = sidecar.sse("host-a"), sidecar.sse("host-b")
    try:
        sidecar.call("openChannel", {"channelId": "a"}, "host-a")
        sidecar.call("openChannel", {"channelId": "b"}, "host-b")

        # host-a's last SSE stream closes: that is its session ending.
        host_a.close()
        assert sidecar.session_ended.get(timeout=5) == "host-a"
        assert sidecar.plugin.closed.get(timeout=5) == "a"

        reply = sidecar.call("channel.send", {"channelId": "a", "message": "x"}, "host-a")
        assert reply["error"]["code"] == ERR_CHANNEL_CLOSED
        sidecar.call("channel.send", {"channelId": "b", "message": "still"}, "host-b")
        assert _next_note(host_b) == _data("b", "echo:still")
        assert sidecar.plugin.closed.empty()
    finally:
        host_b.close()


def test_a_hosts_shutdown_closes_its_channels(sidecar):
    host_a = sidecar.sse("host-a")
    try:
        sidecar.call("openChannel", {"channelId": "a"}, "host-a")
        assert sidecar.call("shutdown", {}, "host-a")["result"] is True
        assert _next_note(host_a) == _closed("a")
        assert sidecar.plugin.closed.get(timeout=5) == "a"
    finally:
        host_a.close()
