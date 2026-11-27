# Copyright 2026 Küstenlogik
# SPDX-License-Identifier: Apache-2.0
"""Duplex channels: the handle a plugin gets from ``open_channel``, and the
registry of the channels open right now.

A channel is keyed by the session that opened it and the id the host minted.
The host subscribes to that id before it sends ``openChannel``, so every frame
carries it; a self-minted one would publish into a channel nobody reads. Over
http several hosts share one sidecar and each mints its own ids, so the
session is part of the key: two hosts may pick the same id, a request from
one session never reaches another session's channel, and a session that ends
closes its own channels and no others.

Closing runs the same way whichever side starts it: the plugin's ``on_close``
handlers run first (they may still :meth:`ChannelHandle.send` a last frame),
then ``$/channel/closed`` goes out and ends the host's read stream. A lock
and a state make that happen exactly once, even when both sides close at the
same moment.
"""
from __future__ import annotations

import sys
import threading
from collections.abc import Callable
from typing import Any

from ._sessions import SessionId

#: Where a channel's notifications go: a full envelope and the session it
#: belongs to.
ChannelEmit = Callable[[dict[str, Any], SessionId], None]

_OPEN, _CLOSING, _CLOSED = "open", "closing", "closed"


class ChannelHandle:
    """One duplex channel between the plugin and the workbench.

    :meth:`BowirePlugin.open_channel` receives one and keeps it; the runtime
    routes the host's frames to it, so the plugin tracks no ids. Several can
    be open at once.
    """

    def __init__(self, channel_id: str, session: SessionId, emit: ChannelEmit,
                 ended: Callable[[ChannelHandle], None]) -> None:
        self._id = channel_id
        self._session = session
        self._emit = emit
        self._ended = ended
        self._lock = threading.Lock()
        # Deliveries never overlap, so frames reach the plugin in the order
        # the host sent them even over http, where requests arrive on
        # threads of their own.
        self._deliver_lock = threading.Lock()
        self._state = _OPEN
        self._on_message: list[Callable[[str], None]] = []
        self._on_close: list[Callable[[], None]] = []

    @property
    def id(self) -> str:
        """The host's id for this channel."""
        return self._id

    @property
    def closed(self) -> bool:
        """``True`` once a close has started, from either side."""
        with self._lock:
            return self._state != _OPEN

    def send(self, message: str) -> bool:
        """Push a frame to the workbench as ``$/channel/data``. Safe from any
        thread. Frames are still accepted while the ``on_close`` handlers
        run, so a plugin can answer a close with a last word; after that the
        host has stopped reading and this returns ``False``."""
        with self._lock:
            if self._state == _CLOSED:
                return False
        self._emit({"jsonrpc": "2.0", "method": "$/channel/data",
                    "params": {"channelId": self._id, "message": message}}, self._session)
        return True

    def on_message(self, handler: Callable[[str], None]) -> None:
        """Register a handler for the frames the workbench sends. Handlers
        run in order, one frame at a time, on the thread that received the
        frame; a handler that does slow work hands it to a thread of its
        own."""
        with self._lock:
            self._on_message.append(handler)

    def on_close(self, handler: Callable[[], None]) -> None:
        """Register a handler run once when the channel closes, from either
        side."""
        with self._lock:
            self._on_close.append(handler)

    def close(self) -> None:
        """Close the channel from the plugin's side. Returns once
        ``$/channel/closed`` is out; a call while a close is already under
        way returns at once, which also keeps a ``close()`` from inside an
        ``on_close`` handler from waiting on itself."""
        self._end()

    # --- runtime side -------------------------------------------------------

    def _deliver(self, message: str) -> None:
        with self._deliver_lock:
            with self._lock:
                handlers = list(self._on_message)
            for handler in handlers:
                handler(message)

    def _end(self) -> None:
        with self._lock:
            if self._state != _OPEN:
                return
            self._state = _CLOSING
            handlers = list(self._on_close)
        try:
            # Every handler runs even when one raises; the first error is
            # raised once the host has been told.
            first: BaseException | None = None
            for handler in handlers:
                try:
                    handler()
                except Exception as ex:  # noqa: BLE001 — re-raised below
                    first = first or ex
            if first is not None:
                raise first
        finally:
            # Even when a handler raised: the host's read stream must end,
            # or it waits for a frame that never comes.
            with self._lock:
                self._state = _CLOSED
            self._ended(self)
            self._emit({"jsonrpc": "2.0", "method": "$/channel/closed",
                        "params": {"channelId": self._id}}, self._session)


class _ChannelRegistry:
    """The channels open right now, by ``(session, channel id)``."""

    def __init__(self, emit: ChannelEmit) -> None:
        self._emit = emit
        self._lock = threading.Lock()
        self._channels: dict[tuple[SessionId, str], ChannelHandle] = {}
        self._all_closed = False

    def open(self, session: SessionId, channel_id: str) -> ChannelHandle:
        """Register a channel. An id still open in the same session is
        refused rather than silently replacing the first; so is any open
        once the sidecar is stopping."""
        key = (session, channel_id)
        with self._lock:
            if self._all_closed:
                raise ChannelRefused("the sidecar is stopping")
            if key in self._channels:
                raise ChannelRefused(f"channel {channel_id} is already open")
            channel = ChannelHandle(channel_id, session, self._emit, self._forget)
            self._channels[key] = channel
        return channel

    def get(self, session: SessionId, channel_id: str) -> ChannelHandle | None:
        """A channel of the caller's own session. An id that belongs to
        another session is as absent as one that never existed."""
        with self._lock:
            return self._channels.get((session, channel_id))

    def discard(self, channel: ChannelHandle) -> None:
        """Drop a channel that never finished opening. No
        ``$/channel/closed``: the host got an error for the open and has
        already let the id go."""
        self._forget(channel)

    def size(self) -> int:
        with self._lock:
            return len(self._channels)

    def close_session(self, session: SessionId) -> None:
        """Close the channels of one session: its host has left."""
        self._close(lambda key: key[0] == session)

    def close_all(self) -> None:
        """Close every channel, and refuse every open from now on: the
        sidecar itself is stopping."""
        with self._lock:
            self._all_closed = True
        self._close(lambda _key: True)

    def _close(self, match: Callable[[tuple[SessionId, str]], bool]) -> None:
        with self._lock:
            closing = [c for key, c in self._channels.items() if match(key)]
        for channel in closing:
            try:
                channel._end()
            except Exception as ex:  # noqa: BLE001 — one plugin error must not keep the others open
                # Nobody is waiting for an answer here; stderr is where the
                # host's log picks a sidecar's complaints up.
                print(f"bowire_plugin: on_close of channel {channel.id} raised "
                      f"{type(ex).__name__}: {ex}", file=sys.stderr, flush=True)

    def _forget(self, channel: ChannelHandle) -> None:
        key = (channel._session, channel.id)
        with self._lock:
            if self._channels.get(key) is channel:
                del self._channels[key]


class ChannelRefused(Exception):
    """An ``openChannel`` the runtime refuses before asking the plugin."""
