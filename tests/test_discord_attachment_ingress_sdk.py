"""Inbound attachment admission through the pinned Hikari Gateway surface.

A Gateway message create carrying attachments reaches the adapter with
the attachment's native facts and a bounded byte source; the adapter
decides the transfer under the runtime attachment seam — permit-gated,
deadline-bounded, and capped at the configured per-attachment byte
ceiling — and admits the verified plaintext bytes with the canonical
event, or admits the descriptor-only event with the honest stable reason
when the policy, the ceiling, or the source refuses the transfer.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from medre.core.contracts import AdapterContext
from medre.core.ingress import (
    AttachmentPolicyState,
    AttachmentRuntimeSeam,
    AttachmentTransferPermits,
    StoredAttachmentContent,
)
from medre.core.ingress.types import AdmissionResult

from medre.adapters.discord.adapter import DiscordAdapter, NativeAttachment
from medre.adapters.discord.config import DiscordConfig

pytestmark = pytest.mark.sdk


def context(attachments=None):
    async def admit(event, provenance, *, attachment=None):
        return AdmissionResult(event.event_id, True, provenance, "pending")

    return AdapterContext(
        adapter_id="discord_bridge",
        publish_inbound=AsyncMock(),
        logger=logging.getLogger(__name__),
        clock=lambda: datetime.now(UTC),
        shutdown_event=asyncio.Event(),
        admit_inbound=AsyncMock(side_effect=admit),
        attachments=attachments,
    )


class _Retained:
    """Dictionary-backed stand-in for core's retained-content access."""

    def __init__(self, blobs: dict[str, bytes]) -> None:
        self.blobs = blobs
        self.loads: list[tuple[str, str]] = []

    async def load_for_event(
        self, event_id: str, content_ref: str
    ) -> StoredAttachmentContent:
        self.loads.append((event_id, content_ref))
        data = self.blobs[content_ref]
        return StoredAttachmentContent(
            content_ref=content_ref, size_bytes=len(data), data=data
        )


def attachment_seam(
    blobs: dict[str, bytes], *, max_concurrent: int = 2, **policy
) -> AttachmentRuntimeSeam:
    limits = {
        "max_attachment_bytes": 10_485_760,
        "transfer_timeout_seconds": 60.0,
        **policy,
    }
    return AttachmentRuntimeSeam(
        policy=AttachmentPolicyState(enabled=True, **limits),
        permits=AttachmentTransferPermits(
            max_concurrent=max_concurrent, acquire_timeout_seconds=0.5
        ),
        content=_Retained(blobs),
    )


def native_attachment(*, size=5, filename="hello.txt", data=b"hello", read=None):
    return NativeAttachment(
        native_id="77",
        filename=filename,
        mime_type="text/plain",
        size=size,
        width=None,
        height=None,
        duration_ms=None,
        read=read if read is not None else AsyncMock(return_value=data),
    )


def wire_attachment(*, read=None, size=5, **overrides):
    """One hikari-shaped message attachment carrying a fetchable body."""
    return SimpleNamespace(
        id=77,
        filename="hello.txt",
        title=None,
        description=None,
        media_type="text/plain",
        size=size,
        url="https://cdn.example/attachments/1/hello.txt",
        proxy_url="https://media.example/attachments/1/hello.txt",
        height=None,
        width=None,
        is_ephemeral=False,
        duration=None,
        waveform=None,
        read=read if read is not None else AsyncMock(return_value=b"hello"),
        **overrides,
    )


def hello_ref() -> str:
    return "sha256:" + hashlib.sha256(b"hello").hexdigest()


async def admit_attachment(adapter, ctx):
    await adapter._queue.join()
    ctx.admit_inbound.assert_awaited_once()
    return ctx.admit_inbound.await_args


@pytest.fixture
def gateway(monkeypatch):
    import hikari

    class Gateway:
        is_alive = False

        def __init__(self, token, **kwargs):
            self.listeners = {}
            self.rest = SimpleNamespace(
                fetch_channel=AsyncMock(
                    return_value=SimpleNamespace(type=hikari.ChannelType.GUILD_TEXT)
                ),
            )
            self.start_error = None

        def subscribe(self, event_type, listener):
            self.listeners[event_type] = listener

        async def start(self, *, check_for_updates):
            await self.listeners[hikari.StartedEvent](None)

        def get_me(self):
            return SimpleNamespace(id=99)

        async def close(self):
            pass

        async def join(self):
            await asyncio.Event().wait()

    bot = Gateway("placeholder")

    def make_bot(_token, **kwargs):
        return bot

    monkeypatch.setattr(hikari, "GatewayBot", make_bot)
    return bot


def incoming(channel="11", *, content="Example text", attachments=()):
    return SimpleNamespace(
        channel_id=int(channel),
        message_id=51,
        is_bot=False,
        is_webhook=False,
        content=content,
        guild_id=42,
        message=SimpleNamespace(
            timestamp=datetime.now(UTC),
            member=None,
            message_reference=None,
            referenced_message=None,
            attachments=attachments,
        ),
        author=SimpleNamespace(id=73, display_name="Example sender"),
    )


async def started_adapter(gateway, ctx):
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "example-secret"))
    await adapter.start(ctx)
    return adapter


async def test_gateway_admits_attachment_only_messages(gateway):
    import hikari

    ctx = context(attachments=attachment_seam({}))
    adapter = await started_adapter(gateway, ctx)
    try:
        listen = gateway.listeners[hikari.GuildMessageCreateEvent]
        body = wire_attachment()
        await listen(incoming(content=None, attachments=(body,)))
        args = await admit_attachment(adapter, ctx)
        event = args.args[0]
        assert event.event_kind == "message.file"
        declared = event.payload["attachment"]
        assert declared["filename"] == "hello.txt"
        assert declared["mime_type"] == "text/plain"
        assert declared["size_bytes"] == 5
        assert "content_ref" not in declared
        assert "unavailable_reason" not in declared
        assert "text" not in event.payload
        assert event.metadata.native.data["discord"]["attachment_id"] == "77"
        assert event.metadata.native.data["discord"]["attachment_count"] == 1
        carried = args.kwargs["attachment"]
        assert carried.data == b"hello"
        assert carried.declared_size == 5
        body.read.assert_awaited_once()
    finally:
        await adapter.stop()


async def test_gateway_admits_a_captioned_attachment(gateway):
    import hikari

    ctx = context(attachments=attachment_seam({}))
    adapter = await started_adapter(gateway, ctx)
    try:
        listen = gateway.listeners[hikari.GuildMessageCreateEvent]
        await listen(incoming(content="a caption", attachments=(wire_attachment(),)))
        args = await admit_attachment(adapter, ctx)
        event = args.args[0]
        assert event.event_kind == "message.file"
        assert event.payload["text"] == "a caption"
        assert args.kwargs["attachment"].data == b"hello"
    finally:
        await adapter.stop()


async def test_gateway_refuses_oversize_attachments_before_fetching(gateway):
    import hikari

    seam = attachment_seam({}, max_attachment_bytes=3)
    ctx = context(attachments=seam)
    adapter = await started_adapter(gateway, ctx)
    try:
        listen = gateway.listeners[hikari.GuildMessageCreateEvent]
        body = wire_attachment()
        await listen(incoming(content=None, attachments=(body,)))
        args = await admit_attachment(adapter, ctx)
        event = args.args[0]
        assert event.payload["attachment"]["unavailable_reason"] == "oversized"
        assert "content_ref" not in event.payload["attachment"]
        assert args.kwargs.get("attachment") is None
        body.read.assert_not_awaited()
    finally:
        await adapter.stop()


async def test_gateway_admits_descriptor_only_when_attachment_policy_is_off(gateway):
    import hikari

    ctx = context()
    adapter = await started_adapter(gateway, ctx)
    try:
        listen = gateway.listeners[hikari.GuildMessageCreateEvent]
        body = wire_attachment()
        await listen(incoming(content=None, attachments=(body,)))
        args = await admit_attachment(adapter, ctx)
        event = args.args[0]
        assert event.payload["attachment"]["unavailable_reason"] == "policy_disabled"
        assert args.kwargs.get("attachment") is None
        body.read.assert_not_awaited()
    finally:
        await adapter.stop()


async def test_gateway_refuses_oversize_measured_bodies_after_fetch(gateway):
    import hikari

    ctx = context(attachments=attachment_seam({}, max_attachment_bytes=3))
    adapter = await started_adapter(gateway, ctx)
    try:
        listen = gateway.listeners[hikari.GuildMessageCreateEvent]
        body = wire_attachment(read=AsyncMock(return_value=b"toolong"), size=3)
        await listen(incoming(content=None, attachments=(body,)))
        args = await admit_attachment(adapter, ctx)
        event = args.args[0]
        assert event.payload["attachment"]["unavailable_reason"] == "oversized"
        assert args.kwargs.get("attachment") is None
        body.read.assert_awaited_once()
    finally:
        await adapter.stop()


async def test_gateway_admits_fetch_exhausted_when_the_source_fails(gateway):
    import hikari

    ctx = context(attachments=attachment_seam({}))
    adapter = await started_adapter(gateway, ctx)
    try:
        listen = gateway.listeners[hikari.GuildMessageCreateEvent]
        body = wire_attachment(read=AsyncMock(side_effect=RuntimeError("cdn down")))
        await listen(incoming(content=None, attachments=(body,)))
        args = await admit_attachment(adapter, ctx)
        assert (
            args.args[0].payload["attachment"]["unavailable_reason"]
            == "fetch_exhausted"
        )
        assert args.kwargs.get("attachment") is None
    finally:
        await adapter.stop()


async def test_gateway_bounds_the_attachment_transfer_deadline(gateway):
    import hikari

    ctx = context(attachments=attachment_seam({}, transfer_timeout_seconds=0.05))
    adapter = await started_adapter(gateway, ctx)
    try:
        listen = gateway.listeners[hikari.GuildMessageCreateEvent]

        async def slow_read():
            await asyncio.sleep(1)
            return b"hello"

        body = wire_attachment(read=slow_read)
        await listen(incoming(content=None, attachments=(body,)))
        args = await admit_attachment(adapter, ctx)
        assert (
            args.args[0].payload["attachment"]["unavailable_reason"]
            == "fetch_exhausted"
        )
        assert args.kwargs.get("attachment") is None
    finally:
        await adapter.stop()


async def test_gateway_refuses_the_transfer_when_no_permit_is_free(gateway):
    import hikari

    seam = attachment_seam({}, max_concurrent=1)
    ctx = context(attachments=seam)
    adapter = await started_adapter(gateway, ctx)
    try:
        async with seam.permits.acquire():
            listen = gateway.listeners[hikari.GuildMessageCreateEvent]
            body = wire_attachment()
            await listen(incoming(content=None, attachments=(body,)))
            args = await admit_attachment(adapter, ctx)
            assert (
                args.args[0].payload["attachment"]["unavailable_reason"]
                == "fetch_exhausted"
            )
            assert args.kwargs.get("attachment") is None
            body.read.assert_not_awaited()
    finally:
        await adapter.stop()


async def test_text_only_messages_still_decode_as_text(gateway):
    import hikari

    ctx = context(attachments=attachment_seam({}))
    adapter = await started_adapter(gateway, ctx)
    try:
        listen = gateway.listeners[hikari.GuildMessageCreateEvent]
        await listen(incoming())
        await adapter._queue.join()
        args = ctx.admit_inbound.await_args
        assert args.args[0].event_kind == "message.text"
        assert args.args[0].payload == {"text": "Example text"}
        assert args.kwargs.get("attachment") is None
    finally:
        await adapter.stop()
