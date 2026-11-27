# Copyright 2026 Küstenlogik
# SPDX-License-Identifier: Apache-2.0
"""Duplex channels in the dispatcher, without a transport: routing by the
host's id, closing exactly once from either side, sessions, and stopping.
``tests/test_http_channels.py`` holds the session rules over real sockets."""
from __future__ import annotations

import io
import json
import threading

from bowire_plugin import BowirePlugin, ChannelHandle, PluginSetting, Settings, run
from bowire_plugin._runtime import ERR_CHANNEL_CLOSED, ERR_INVALID_PARAMS, _Dispatcher


class _Chat(BowirePlugin):
    """Echoes every frame back as ``<method>:<frame>``; a frame ``close``
    closes the channel from the plugin's side, and ``on_close`` says bye."""

    id = "chat"

    def __init__(self) -> None:
        self.handles: dict[str, ChannelHandle] = {}
        self.closes: dict[str, int] = {}
        self.refuse = False
        self.settings_seen: Settings | None = None
        self.shutdown_saw_open: list[str] | None = None

    def settings(self) -> list[PluginSetting]:
        return [PluginSetting("mode", "Mode", type="string", default_value="plain")]

    def open_channel(self, server_url, service, method, metadata, settings, channel):
        if self.refuse:
            raise RuntimeError("no channels today")
        self.settings_seen = settings
        self.handles[channel.id] = channel
        self.closes.setdefault(channel.id, 0)

        def on_message(message: str) -> None:
            if message == "close":
                channel.close()
            else:
                channel.send(f"{method}:{message}")

        def on_close() -> None:
            self.closes[channel.id] += 1
            channel.send("bye")

        channel.on_message(on_message)
        channel.on_close(on_close)

    def shutdown(self) -> None:
        self.shutdown_saw_open = [cid for cid, h in self.handles.items() if not h.closed]


class _Recorder:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.notes: list[tuple[dict, str | None]] = []

    def emit(self, envelope: dict, session: str | None) -> None:
        with self.lock:
            self.notes.append((envelope, session))

    def frames(self, channel_id: str, session: str | None = None) -> list[str]:
        out = []
        with self.lock:
            for envelope, s in self.notes:
                if s != session or envelope["params"].get("channelId") != channel_id:
                    continue
                if envelope["method"] == "$/channel/data":
                    out.append("data:" + envelope["params"]["message"])
                elif envelope["method"] == "$/channel/closed":
                    out.append("closed")
        return out


def _setup(*, host_owned: bool = True) -> tuple[_Chat, _Dispatcher, _Recorder]:
    plugin, rec = _Chat(), _Recorder()
    return plugin, _Dispatcher(plugin, rec.emit, host_owned=host_owned), rec


def _call(d: _Dispatcher, method: str, params: dict, session: str | None = None) -> dict:
    reply, post = d.handle(method, 1, params, session)
    assert post is None
    assert reply is not None
    return reply


def _open(d: _Dispatcher, channel_id: str, session: str | None = None, **params) -> None:
    reply = _call(d, "openChannel", {"channelId": channel_id, "service": "S", "method": "M",
                                     **params}, session)
    assert reply.get("result") == {"channelId": channel_id}, reply


def _send(d: _Dispatcher, channel_id: str, message, session: str | None = None) -> dict:
    return _call(d, "channel.send", {"channelId": channel_id, "message": message}, session)


def _close(d: _Dispatcher, channel_id: str, session: str | None = None) -> dict:
    return _call(d, "channel.close", {"channelId": channel_id}, session)


def _code(reply: dict) -> int | None:
    return reply.get("error", {}).get("code")


def test_capabilities_say_channels_only_for_a_plugin_that_opens_them():
    _, d, _ = _setup()
    assert _call(d, "initialize", {})["result"]["capabilities"]["channels"] is True

    class _NoChannels(BowirePlugin):
        id = "none"

    plain = _Dispatcher(_NoChannels(), lambda *_: None)
    assert _call(plain, "initialize", {})["result"]["capabilities"]["channels"] is False
    assert _code(_call(plain, "openChannel", {"channelId": "x"})) == -32601


def test_open_send_both_ways_and_close_from_the_host():
    plugin, d, rec = _setup()
    _open(d, "ab12", settings={"mode": "loud"})
    assert plugin.settings_seen is not None and plugin.settings_seen.get_str("mode") == "loud"

    assert _send(d, "ab12", "hello")["result"] == {}
    assert "result" in _send(d, "ab12", {"n": 1})  # not a string: passed on as its JSON
    assert plugin.handles["ab12"].send("pushed") is True
    assert _close(d, "ab12")["result"] == {}

    assert rec.frames("ab12") == ["data:M:hello", 'data:M:{"n": 1}', "data:pushed", "data:bye",
                                  "closed"]
    assert plugin.closes["ab12"] == 1
    # Afterwards: the host's send and close are refused with the error it
    # reads as "not sent", and the plugin's send reports the closed channel.
    assert _code(_send(d, "ab12", "late")) == ERR_CHANNEL_CLOSED
    assert _code(_close(d, "ab12")) == ERR_CHANNEL_CLOSED
    assert plugin.handles["ab12"].send("late") is False
    assert rec.frames("ab12")[-1] == "closed"


def test_close_from_the_plugin_ends_the_host_stream_once():
    plugin, d, rec = _setup()
    _open(d, "c1")
    _send(d, "c1", "ping")
    _send(d, "c1", "close")
    assert rec.frames("c1") == ["data:M:ping", "data:bye", "closed"]
    assert _code(_send(d, "c1", "anyone?")) == ERR_CHANNEL_CLOSED
    assert plugin.closes["c1"] == 1


def test_several_channels_do_not_cross_frames():
    _, d, rec = _setup()
    _open(d, "one")
    _open(d, "two")
    _send(d, "one", "a")
    _send(d, "two", "b")
    _close(d, "one")
    _send(d, "two", "c")
    assert rec.frames("one") == ["data:M:a", "data:bye", "closed"]
    assert rec.frames("two") == ["data:M:b", "data:M:c"]


def _close_by_plugin(start: threading.Barrier, handle: ChannelHandle) -> None:
    start.wait()
    handle.close()


def _close_by_host(start: threading.Barrier, d: _Dispatcher) -> None:
    start.wait()
    d.handle("channel.close", 2, {"channelId": "race"}, None)


def test_a_close_from_both_sides_at_once_happens_once():
    for _ in range(50):
        plugin, d, rec = _setup()
        _open(d, "race")
        start = threading.Barrier(2)
        threads = [threading.Thread(target=_close_by_plugin, args=(start, plugin.handles["race"])),
                   threading.Thread(target=_close_by_host, args=(start, d))]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert rec.frames("race").count("closed") == 1
        assert plugin.closes["race"] == 1


def test_a_refused_open_leaves_nothing_behind():
    plugin, d, rec = _setup()
    plugin.refuse = True
    reply = _call(d, "openChannel", {"channelId": "no"})
    assert _code(reply) == -32000 and "no channels today" in reply["error"]["message"]
    assert d._channels.size() == 0 and rec.frames("no") == []
    plugin.refuse = False
    _open(d, "no")  # the id is free again


def test_an_id_still_open_in_the_same_session_is_refused():
    _, d, _ = _setup()
    _open(d, "dup")
    assert _code(_call(d, "openChannel", {"channelId": "dup"})) == ERR_INVALID_PARAMS
    assert _code(_call(d, "openChannel", {})) == ERR_INVALID_PARAMS  # no id at all


def test_a_channel_belongs_to_the_session_that_opened_it():
    _, d, rec = _setup(host_owned=False)
    _open(d, "c", "host-a")
    _open(d, "c", "host-b")  # two hosts may pick the same id

    _send(d, "c", "from-a", "host-a")
    _send(d, "c", "from-b", "host-b")
    assert rec.frames("c", "host-a") == ["data:M:from-a"]
    assert rec.frames("c", "host-b") == ["data:M:from-b"]
    # Another session's channel is as absent as one never opened.
    _open(d, "only-a", "host-a")
    assert _code(_send(d, "only-a", "x", "host-b")) == ERR_CHANNEL_CLOSED
    assert _code(_close(d, "only-a", "host-b")) == ERR_CHANNEL_CLOSED
    assert _code(_send(d, "only-a", "x", None)) == ERR_CHANNEL_CLOSED


def test_a_session_that_ends_closes_its_channels_and_no_others():
    plugin, d, rec = _setup(host_owned=False)
    _open(d, "a1", "host-a")
    _open(d, "a2", "host-a")
    _open(d, "b1", "host-b")

    assert _call(d, "shutdown", {}, "host-a")["result"] is True
    assert rec.frames("a1", "host-a") == ["data:bye", "closed"]
    assert rec.frames("a2", "host-a") == ["data:bye", "closed"]
    assert rec.frames("b1", "host-b") == []
    _send(d, "b1", "still here", "host-b")
    assert rec.frames("b1", "host-b") == ["data:M:still here"]
    assert plugin.shutdown_saw_open is None  # a host leaving is not the sidecar stopping


def test_stopping_closes_every_channel_before_the_shutdown_hook():
    plugin, d, rec = _setup()
    _open(d, "s1")
    _open(d, "s2")
    assert _call(d, "shutdown", {})["result"] is True
    assert rec.frames("s1") == ["data:bye", "closed"]
    assert rec.frames("s2") == ["data:bye", "closed"]
    assert plugin.shutdown_saw_open == []
    assert _code(_call(d, "openChannel", {"channelId": "late"})) == ERR_INVALID_PARAMS


def test_an_on_close_that_raises_still_ends_the_host_stream():
    plugin, d, rec = _setup()
    _open(d, "bad")

    def boom() -> None:
        raise RuntimeError("boom")

    plugin.handles["bad"].on_close(boom)
    reply = _close(d, "bad")
    assert _code(reply) == -32000 and "boom" in reply["error"]["message"]
    assert rec.frames("bad") == ["data:bye", "closed"]


def test_over_stdio_frames_interleave_with_replies_and_eof_closes_what_is_open():
    requests = [
        {"jsonrpc": "2.0", "id": 1, "method": "openChannel",
         "params": {"channelId": "io", "method": "M"}},
        {"jsonrpc": "2.0", "id": 2, "method": "channel.send",
         "params": {"channelId": "io", "message": "hi"}},
        {"jsonrpc": "2.0", "id": 3, "method": "openChannel",
         "params": {"channelId": "left-open", "method": "M"}},
    ]
    stdin = io.StringIO("".join(json.dumps(r) + "\n" for r in requests))
    stdout = io.StringIO()
    plugin = _Chat()
    run(plugin, stdin=stdin, stdout=stdout)

    lines = []
    for line in stdout.getvalue().splitlines():
        msg = json.loads(line)
        lines.append(f"{msg['method']} {msg['params']['channelId']}" if "method" in msg
                     else f"reply {msg['id']}")
    assert lines[:4] == ["reply 1", "$/channel/data io", "reply 2", "reply 3"]
    # stdin closed: both channels end, each with its goodbye and one closed,
    # before the plugin's shutdown hook runs.
    assert sorted(lines[4:]) == sorted(["$/channel/data io", "$/channel/closed io",
                                        "$/channel/data left-open",
                                        "$/channel/closed left-open"])
    assert plugin.shutdown_saw_open == []
