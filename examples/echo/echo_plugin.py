# Copyright 2026 Küstenlogik
# SPDX-License-Identifier: Apache-2.0
"""A minimal Bowire sidecar plugin in Python.

Discovers one "Echo" service with three methods:
  - echo   (Unary)           → echoes the request payload back
  - ticker (ServerStreaming) → streams a few ticks
  - chat   (Duplex)          → echoes every frame back; a frame of
                               ``{"close": true}`` ends the channel

Three settings shape the answers, one of each kind the dialog renders as
free input or a choice: ``prefix`` (string), ``letterCase`` (select) and
``ticks`` (number). Change one in Bowire's Settings dialog and the next call
uses it — no restart.

Run it standalone for a smoke test:
    echo '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}' | python echo_plugin.py

Or serve it over HTTP/SSE, on its own, for a manifest that says
``"transport": "http"`` and points ``"url"`` at it (port 0 lets the OS pick;
the line printed once it listens says which):
    python echo_plugin.py --http 127.0.0.1:0

Or package echo_plugin.py + sidecar.json into a zip and install:
    bowire plugin install --file echo-sidecar.zip
    bowire --url echo://demo

The manifest names the interpreter (``"executable": "python"``) and passes
this file as its argument, so the script needs no shebang and no executable
bit — it is a module the interpreter runs, on every platform alike.
"""
from __future__ import annotations

import json
import sys
from collections.abc import Iterator

from bowire_plugin import (
    BowirePlugin,
    ChannelHandle,
    InvokeResult,
    ManualCallKind,
    ManualEntryForm,
    MethodInfo,
    PluginSetting,
    ServiceInfo,
    SettingOption,
    Settings,
    run,
    run_http,
)


class EchoPlugin(BowirePlugin):
    id = "echo"
    name = "Echo (Python)"
    icon_svg = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.5" width="16" height="16"><path d="M4 12h6l3-8 4 16 3-8h0"/></svg>'

    def settings(self) -> list[PluginSetting]:
        return [
            PluginSetting(
                key="prefix",
                label="Reply prefix",
                description="Put in front of every echoed payload.",
                type="string",
                default_value="echo",
            ),
            PluginSetting(
                key="letterCase",
                label="Letter case",
                type="select",
                default_value="as-is",
                options=[
                    SettingOption("as-is", "As sent"),
                    SettingOption("upper", "Upper case"),
                ],
            ),
            PluginSetting(
                key="ticks",
                label="Ticker length",
                description="How many ticks the ticker streams.",
                type="number",
                default_value=5,
            ),
        ]

    def manual_entry(self) -> ManualEntryForm:
        # How the two methods are called by hand, without discovery
        # (Kuestenlogik/Bowire#1003): the workbench renders a form from this.
        return ManualEntryForm(
            call_kinds=[
                ManualCallKind("echo", "Unary", label="Echo", service="Echo", method="echo",
                               body_example='{"text": "hello"}'),
                ManualCallKind("ticker", "ServerStreaming", label="Ticker", service="Echo", method="ticker"),
                ManualCallKind("chat", "Duplex", label="Chat", service="Echo", method="chat",
                               body_example='"hello"'),
            ]
        )

    def discover(
        self, server_url: str, show_internal: bool, settings: Settings
    ) -> list[ServiceInfo]:
        return [
            ServiceInfo(
                name="Echo",
                package="echo",
                source="echo",
                origin_url=server_url,
                description="Demo Python sidecar plugin.",
                methods=[
                    MethodInfo("echo", full_name="Echo/echo", method_type="Unary"),
                    MethodInfo(
                        "ticker",
                        full_name="Echo/ticker",
                        method_type="ServerStreaming",
                        server_streaming=True,
                    ),
                    MethodInfo(
                        "chat",
                        full_name="Echo/chat",
                        method_type="Duplex",
                        client_streaming=True,
                        server_streaming=True,
                    ),
                ],
            )
        ]

    def invoke(
        self,
        server_url: str,
        service: str,
        method: str,
        json_messages: list[str],
        show_internal: bool,
        metadata: dict[str, str],
        settings: Settings,
    ) -> InvokeResult:
        payload = json_messages[0] if json_messages else ""
        return InvokeResult(
            response=_echo(payload, settings),
            status="OK",
            metadata={"service": service, "method": method},
        )

    def invoke_stream(
        self,
        server_url: str,
        service: str,
        method: str,
        json_messages: list[str],
        show_internal: bool,
        metadata: dict[str, str],
        settings: Settings,
    ) -> Iterator[str]:
        for i in range(1, max(settings.get_int("ticks"), 0) + 1):
            yield f'{{"tick":{i}}}'

    def open_channel(
        self,
        server_url: str,
        service: str,
        method: str,
        metadata: dict[str, str],
        settings: Settings,
        channel: ChannelHandle,
    ) -> None:
        # Duplex: register what happens to each frame and return. The handle
        # is all the plugin keeps; the SDK routes the host's frames to it.
        def on_message(message: str) -> None:
            if _wants_close(message):
                channel.close()
            else:
                channel.send(_echo(message, settings))

        channel.on_message(on_message)


def _echo(payload: str, settings: Settings) -> str:
    reply = f"{settings.get_str('prefix')}: {payload}"
    return reply.upper() if settings.get_str("letterCase") == "upper" else reply


def _wants_close(message: str) -> bool:
    try:
        frame = json.loads(message)
    except json.JSONDecodeError:
        return False
    return isinstance(frame, dict) and frame.get("close") is True


def _main(argv: list[str]) -> int:
    if not argv:
        return run(EchoPlugin())
    if len(argv) == 2 and argv[0] == "--http":
        host, _, port = argv[1].rpartition(":")
        return run_http(
            EchoPlugin(),
            host=host or "127.0.0.1",
            port=int(port),
            on_listening=lambda bound: print(f"listening on http://{host}:{bound}/", flush=True),
        )
    print("usage: echo_plugin.py [--http <host:port>]", file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(_main(sys.argv[1:]))
