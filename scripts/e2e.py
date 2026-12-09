# Copyright 2026 Küstenlogik
# SPDX-License-Identifier: Apache-2.0
"""Install the echo example into a real Bowire host and ask it to answer.

Every contract defect this SDK carried — a discover reply the host reads as
"no services", parameter names nothing sends, a manifest the installer
rejects, an ``executable`` that only resolved on Unix — was invisible to a
suite that only ever talked to itself. This script does what an operator
does: zip the example, install it as a sidecar plugin, and discover through
the host. ``bowire discover`` exits 0 only when a plugin actually returned a
service, so its exit code is the assertion.

Then the settings round trip (Kuestenlogik/Bowire#693), which the CLI cannot
show — plugin setting values are stored per workspace, and only the
workbench serves one. The script starts the workbench, calls the example
once with its declared defaults, sets its three settings through the same
endpoint the Settings dialog uses, and calls again: the second answer has to
carry the new values, from the same sidecar process, without a restart.

Then the duplex channel (#11), which no CLI command drives: the example's
``chat`` method is opened over the workbench's channel WebSocket
(``bowire.invoke.v1``), frames go both ways with the settings applied, and it
is closed once by the host and once by the plugin; when the plugin closes, the
host ends the call by itself.

Calls go through ``bowire.invoke.v1`` (Bowire >= 2.14): ``POST /api/v1/invoke``,
``POST /api/v1/invoke:stream`` (line-delimited JSON) and the WebSocket at
``/api/v1/channel``. The script stays on the standard library, so the
WebSocket is a minimal RFC 6455 client of its own (text frames, ping, close).

It is Python rather than shell so the same steps run on Linux and Windows:
the manifest names its interpreter, and a manifest that only works on one
platform is the failure this exists to catch.

    python scripts/e2e.py --bowire <path-to-bowire> --work <empty-temp-dir> [--transport http]

The interpreter the host spawns is whatever ``python`` the caller's ``PATH``
resolves — the SDK has to be installed there, the way a plugin author
installs it.

With ``--transport http`` (#8) the host does not spawn the sidecar: this
script starts the example in HTTP mode on a port the OS picks, installs a zip
whose manifest says ``"transport": "http"`` and points ``"url"`` at it, and
runs the same checks. The sidecar is the script's to stop, not the host's;
it is stopped while the host is still connected, and has to exit cleanly.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import re
import signal
import socket
import subprocess
import sys
import threading
import urllib.parse
import urllib.request
import zipfile
from collections.abc import Iterator
from pathlib import Path
from typing import IO, Any

_REPO = Path(__file__).resolve().parent.parent
_EXAMPLE = _REPO / "examples" / "echo"
_PLUGIN_FILES = ("sidecar.json", "echo_plugin.py")
_SERVER_URL = "echo@http://localhost:1"
_BANNER = re.compile(r"Bowire is running at:\s+(\S+)")
_LISTENING = re.compile(r"listening on (http://\S+)")

# Loopback only; a proxy from the runner's environment has no business here.
_HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def _package(work: Path) -> Path:
    # The zip's root has to carry sidecar.json — that is what marks the
    # archive as a sidecar plugin.
    archive = work / "echo-python.zip"
    with zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED) as zf:
        for name in _PLUGIN_FILES:
            zf.write(_EXAMPLE / name, arcname=name)
    print(f"packaged {archive}: {', '.join(_PLUGIN_FILES)}", flush=True)
    return archive


def _start_http_sidecar() -> tuple[subprocess.Popen[str], str]:
    """Start the example as an http sidecar and return it with its URL.

    The example prints its URL once the socket accepts connections, so
    reading its stdout up to that line is the readiness handshake, and
    ``:0`` lets the OS pick the port.
    """
    cmd = [sys.executable, str(_EXAMPLE / "echo_plugin.py"), "--http", "127.0.0.1:0"]
    print("$ " + " ".join(cmd), flush=True)
    proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, text=True,
                            encoding="utf-8", errors="replace")
    assert proc.stdout is not None
    for line in proc.stdout:
        sys.stdout.write(line)
        match = _LISTENING.search(line)
        if match:
            threading.Thread(target=_drain, args=(proc.stdout,), daemon=True).start()
            return proc, match.group(1)
    raise SystemExit(f"the http sidecar exited ({proc.wait()}) before it was listening")


def _package_http(work: Path, url: str) -> Path:
    """A zip with nothing but a manifest: an http sidecar ships no code to
    the host, only where to reach it."""
    stdio = json.loads((_EXAMPLE / "sidecar.json").read_text(encoding="utf-8"))
    manifest = {k: v for k, v in stdio.items() if k not in ("executable", "args", "envPrefix")}
    manifest.update(packageId=stdio["packageId"] + ".Http", transport="http", url=url)
    archive = work / "echo-python-http.zip"
    with zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("sidecar.json", json.dumps(manifest, indent=2))
    print(f"packaged {archive}: sidecar.json -> {url}", flush=True)
    return archive


def _stop_http_sidecar(proc: subprocess.Popen[str]) -> None:
    """Stop the sidecar the way a container manager does, and require a
    clean exit. On Windows there is no such signal a process can handle,
    so there the exit is only awaited."""
    proc.send_signal(signal.SIGTERM)
    code = proc.wait()
    if os.name != "nt" and code != 0:
        raise SystemExit(f"the http sidecar did not stop cleanly: exit {code}")
    print(f"http sidecar: stopped with the host still connected (exit {code})", flush=True)


def _bowire(bowire: str, plugin_dir: Path, *args: str) -> str:
    cmd = [bowire, "--plugin-dir", str(plugin_dir), *args]
    print("$ " + " ".join(cmd), flush=True)
    # check=False: the output is printed before the exit code is judged, so a
    # failing step still shows what the host said.
    done = subprocess.run(cmd, check=False, capture_output=True,
                          text=True, encoding="utf-8", errors="replace")
    sys.stdout.write(done.stdout)
    sys.stderr.write(done.stderr)
    if done.returncode != 0:
        raise SystemExit(f"bowire {args[0]} exited {done.returncode}")
    return done.stdout


def _serve(bowire: str, plugin_dir: Path) -> tuple[subprocess.Popen[str], str]:
    """Start the workbench and return it with the URL it bound.

    The host prints its banner only once Kestrel reports the socket bound,
    so reading stdout up to that line is the readiness handshake: no port is
    guessed (``--port 0`` lets the OS pick) and nothing is retried.
    """
    cmd = [bowire, "--plugin-dir", str(plugin_dir), "--port", "0", "--no-browser"]
    print("$ " + " ".join(cmd), flush=True)
    # cwd outside the checkout: the workbench takes it as its content root.
    proc = subprocess.Popen(cmd, cwd=plugin_dir.parent, stdin=subprocess.DEVNULL,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                            encoding="utf-8", errors="replace")
    assert proc.stdout is not None
    for line in proc.stdout:
        sys.stdout.write(line)
        match = _BANNER.search(line)
        if match:
            # Keep draining, or a chatty host blocks on a full pipe.
            threading.Thread(target=_drain, args=(proc.stdout,), daemon=True).start()
            return proc, match.group(1).rstrip("/")
    raise SystemExit(f"the workbench exited ({proc.wait()}) before it was listening")


def _drain(stream: IO[str]) -> None:
    for line in stream:
        sys.stdout.write(line)


def _request(method: str, url: str, body: Any = None) -> bytes:
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    print(f"> {method} {url}", flush=True)
    with _HTTP.open(req, timeout=60) as resp:
        payload: bytes = resp.read()
    return payload


def _stream_frames(url: str, body: dict[str, Any]) -> Iterator[dict[str, Any]]:
    """Yield the frames of ``POST .../invoke:stream``: line-delimited JSON,
    a ``traceId`` line first, then one ``frame`` per line. A clean stream
    simply ends; a failure after frames ends with a google.rpc.Status line."""
    req = urllib.request.Request(url, data=json.dumps(body).encode(), method="POST",
                                 headers={"Content-Type": "application/json"})
    print(f"> POST {url}", flush=True)
    with _HTTP.open(req, timeout=60) as resp:
        lines = (json.loads(raw) for raw in resp if raw.strip())
        first = next(lines, None)
        if first is None or "traceId" not in first:
            raise SystemExit(f"the stream did not start with its traceId line: {first}")
        for line in lines:
            if "frame" not in line:
                raise SystemExit(f"stream failed: {line}")
            yield line["frame"]


_WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


class _WebSocket:
    """A minimal RFC 6455 client, just what the channel needs: text frames
    out (masked, as a client must), text and close frames in, pings
    answered. Blocking and single-threaded — the channel is a handshake of
    one message out, replies in."""

    def __init__(self, url: str) -> None:
        parts = urllib.parse.urlsplit(url)
        assert parts.hostname is not None and parts.port is not None
        print(f"> WebSocket {url}", flush=True)
        self._sock = socket.create_connection((parts.hostname, parts.port), timeout=60)
        self._in = self._sock.makefile("rb")
        key = base64.b64encode(os.urandom(16)).decode()
        target = parts.path + (f"?{parts.query}" if parts.query else "")
        self._sock.sendall((f"GET {target} HTTP/1.1\r\nHost: {parts.netloc}\r\n"
                            "Upgrade: websocket\r\nConnection: Upgrade\r\n"
                            f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n")
                           .encode())
        status = self._in.readline().decode("latin-1").strip()
        headers: dict[str, str] = {}
        while (line := self._in.readline()) not in (b"\r\n", b""):
            name, _, value = line.decode("latin-1").partition(":")
            headers[name.strip().lower()] = value.strip()
        accept = base64.b64encode(hashlib.sha1((key + _WS_GUID).encode()).digest()).decode()
        if status.split(" ")[1:2] != ["101"] or headers.get("sec-websocket-accept") != accept:
            raise SystemExit(f"the channel WebSocket was not accepted: {status}")

    def _exact(self, n: int) -> bytes:
        data = self._in.read(n)
        if len(data) != n:
            raise SystemExit("the channel WebSocket dropped without a close frame")
        return data

    def _write(self, opcode: int, payload: bytes) -> None:
        size = len(payload)
        if size < 126:
            header = bytes([0x80 | opcode, 0x80 | size])
        elif size < 1 << 16:
            header = bytes([0x80 | opcode, 0x80 | 126]) + size.to_bytes(2, "big")
        else:
            header = bytes([0x80 | opcode, 0x80 | 127]) + size.to_bytes(8, "big")
        mask = os.urandom(4)
        self._sock.sendall(header + mask + bytes(b ^ mask[i % 4] for i, b in enumerate(payload)))

    def send(self, message: dict[str, Any]) -> None:
        self._write(0x1, json.dumps(message).encode())

    def receive(self) -> dict[str, Any] | int:
        """The next text message as JSON, or the close code once the server
        closed — answered with a close frame, after which the socket is
        shut."""
        message = b""
        while True:
            head = self._exact(2)
            fin, opcode, size = head[0] & 0x80, head[0] & 0x0F, head[1] & 0x7F
            if head[1] & 0x80:
                raise SystemExit("the server masked a WebSocket frame")
            if size == 126:
                size = int.from_bytes(self._exact(2), "big")
            elif size == 127:
                size = int.from_bytes(self._exact(8), "big")
            payload = self._exact(size)
            if opcode == 0x8:
                code = int.from_bytes(payload[:2], "big") if len(payload) >= 2 else 1005
                self._write(0x8, payload[:2])
                self._sock.close()
                return code
            if opcode == 0x9:
                self._write(0xA, payload)
                continue
            if opcode in (0x1, 0x0):
                message += payload
                if fin:
                    parsed: dict[str, Any] = json.loads(message)
                    return parsed


def _manual_entry(base: str) -> None:
    """Kuestenlogik/Bowire#1003: the host serves the form the example
    declares."""
    body = json.loads(_request("GET", f"{base}/api/v1/manual-entry-forms?pageSize=200"))
    echo = next((f for f in body.get("forms", []) if f.get("protocol") == "echo"), None)
    if echo is None:
        raise SystemExit(f"the host serves no form for echo: {body}")
    kinds = [f"{k['id']}:{k['methodType']}" for k in echo.get("callKinds", [])]
    if kinds != ["echo:Unary", "ticker:ServerStreaming", "chat:Duplex"]:
        raise SystemExit(f"the echo form carries the wrong call kinds: {kinds}")
    print("manual entry: the declared form is served", flush=True)


class _Chat:
    """One channel as the workbench drives it: a WebSocket at
    ``/api/v1/channel``, opened by its first message. Every ``send`` is
    acknowledged with ``sent``; the plugin's answers arrive as ``frame``
    messages in between; the call ends with ``done`` and close code 1000
    once the plugin has ended its stream."""

    def __init__(self, base: str, scope: str) -> None:
        self._ws = _WebSocket("ws" + base.removeprefix("http") + f"/api/v1/channel?{scope}")
        self.frames: list[str] = []
        self._sent = 0
        call = {"serverUrl": _SERVER_URL, "protocol": "echo", "service": "Echo",
                "method": "Echo/chat"}
        self._ws.send({"open": {"call": call, "methodType": "Duplex"}})
        opened = self._next()
        if opened.get("opened") != {"clientStreaming": True, "serverStreaming": True}:
            raise SystemExit(f"the channel did not open as duplex: {opened}")

    def _next(self) -> dict[str, Any]:
        """The next message that is not a frame; frames are collected."""
        while True:
            message = self._ws.receive()
            if isinstance(message, int):
                raise SystemExit(f"the channel closed early with code {message}")
            if "code" in message:
                raise SystemExit(f"the channel failed: {message}")
            if "frame" not in message:
                print(f"< {message}", flush=True)
                return message
            self.frames.append(str(message["frame"].get("data")))

    def send(self, message: str) -> None:
        """Send a frame and wait for the host's acknowledgement."""
        self._ws.send({"send": message})
        self._sent += 1
        ack = self._next()
        if int(ack.get("sent", {}).get("sequence", 0)) != self._sent:
            raise SystemExit(f"send {self._sent} was not acknowledged: {ack}")

    def send_last(self, message: str) -> None:
        """Send a frame that makes the plugin close: the call may end before
        the host acknowledges it, so no ``sent`` is awaited."""
        self._ws.send({"send": message})

    def close(self) -> None:
        """Half-close: no more sends; the plugin's answers run out."""
        self._ws.send({"close": True})

    def done(self) -> list[str]:
        """The frames that came back, once the host has ended the call with
        ``done`` and close code 1000 — the channel is closed on both sides."""
        message = self._next()
        # The acknowledgement of a send_last frame, if it won the race.
        if message.get("sent", {}).get("sequence") == self._sent + 1:
            message = self._next()
        done = message.get("done")
        if done is None or int(done.get("sentCount", 0)) < self._sent:
            raise SystemExit(f"the channel did not end with done after {self._sent} sends")
        code = self._ws.receive()
        if code != 1000:
            raise SystemExit(f"the channel did not close normally: {code}")
        print(f"< {self.frames}", flush=True)
        return self.frames


def _chat(base: str, scope: str) -> None:
    """#11: a duplex method end to end, closed once from each side. The
    settings set before still apply, so openChannel received them too."""
    by_host = _Chat(base, scope)
    for text in ("hello", "again"):
        by_host.send(text)
    by_host.close()
    if by_host.done() != ["FROM-E2E: HELLO", "FROM-E2E: AGAIN"]:
        raise SystemExit("the chat frames did not come back in order with the settings applied")
    print("channels: open, send both ways, close from the host", flush=True)

    # The client never half-closes here: the plugin's close alone ends the
    # call, so the channel cannot outlive it and nothing can be sent into it.
    by_plugin = _Chat(base, scope)
    by_plugin.send("ping")
    by_plugin.send_last('{"close": true}')
    if by_plugin.done() != ["FROM-E2E: PING"]:
        raise SystemExit("closed from the plugin: the frame before the close did not come back")
    print("channels: closed from the plugin, the host ended the call", flush=True)


def _settings_round_trip(bowire: str, plugin_dir: Path, storage: Path,
                         sidecar: subprocess.Popen[str] | None) -> None:
    storage.mkdir(parents=True, exist_ok=True)
    proc, base = _serve(bowire, plugin_dir)
    try:
        # The workspace scope every per-workspace endpoint reads; an explicit
        # storage root keeps the values out of the runner's ~/.bowire.
        scope = urllib.parse.urlencode({"workspaceId": "e2e", "storageRoot": str(storage)})
        query = urllib.parse.urlencode({"serverUrl": _SERVER_URL}) + "&" + scope

        services = json.loads(_request("GET", f"{base}/api/services?{query}"))
        if not any(s.get("name") == "Echo" for s in services):
            raise SystemExit(f"workbench discovery found no Echo service: {services}")

        def call(method: str, message: str) -> dict[str, Any]:
            return {"serverUrl": _SERVER_URL, "protocol": "echo", "service": "Echo",
                    "method": method, "messages": [message]}

        def echo() -> str:
            reply = json.loads(_request("POST", f"{base}/api/v1/invoke?{scope}",
                                        call("Echo/echo", "ping")))
            print(f"< {reply.get('response')!r}", flush=True)
            return str(reply.get("response"))

        def ticks() -> int:
            frames = list(_stream_frames(f"{base}/api/v1/invoke:stream?{scope}",
                                         call("Echo/ticker", "{}")))
            # index 0 is a proto default and may be left out.
            if [int(f.get("index", 0)) for f in frames] != list(range(len(frames))):
                raise SystemExit(f"the stream's frames are not indexed in order: {frames}")
            print(f"< {len(frames)} ticks", flush=True)
            return len(frames)

        # Nobody has set anything yet: the declared defaults answer.
        if echo() != "echo: ping":
            raise SystemExit("before any setting was set, invoke did not use the defaults")
        if ticks() != 5:
            raise SystemExit("before any setting was set, the ticker did not stream 5 ticks")

        for key, value in (("prefix", "from-e2e"), ("letterCase", "upper"), ("ticks", "2")):
            _request("PUT", f"{base}/api/plugins/settings/echo/{key}?{scope}",
                     {"value": value})

        # Same sidecar process, new values: they travel with each call.
        if echo() != "FROM-E2E: PING":
            raise SystemExit("invoke did not see the settings set for it")
        if ticks() != 2:
            raise SystemExit("invokeStream did not see the settings set for it")

        _chat(base, scope)

        _manual_entry(base)
        if sidecar is not None:
            _stop_http_sidecar(sidecar)
    finally:
        proc.terminate()
        proc.wait()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--bowire", required=True, help="the bowire executable to drive")
    parser.add_argument("--work", required=True, type=Path,
                        help="an empty directory for the zip and the plugin tree")
    parser.add_argument("--transport", choices=("stdio", "http"), default="stdio",
                        help="spawned by the host (stdio) or running on its own (http)")
    opts = parser.parse_args()

    work: Path = opts.work.resolve()
    work.mkdir(parents=True, exist_ok=True)
    plugin_dir = work / "plugins"

    sidecar: subprocess.Popen[str] | None = None
    try:
        if opts.transport == "http":
            sidecar, url = _start_http_sidecar()
            archive = _package_http(work, url)
        else:
            archive = _package(work)
        _bowire(opts.bowire, plugin_dir, "plugin", "install", "--file", str(archive))
        _bowire(opts.bowire, plugin_dir, "plugin", "list", "--verbose")

        out = _bowire(opts.bowire, plugin_dir, "discover", "--url", "echo@http://localhost:1")
        if "Echo" not in out:
            raise SystemExit("discover succeeded but listed no Echo service")

        _settings_round_trip(opts.bowire, plugin_dir, work / "workspace", sidecar)
    finally:
        if sidecar is not None and sidecar.poll() is None:
            sidecar.kill()
            sidecar.wait()

    print(f"e2e: ok ({opts.transport})", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
