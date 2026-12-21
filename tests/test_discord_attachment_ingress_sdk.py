"""Inbound attachment admission through the pinned Hikari Gateway surface.

A Gateway message create carrying attachments reaches the adapter with
the attachment's native facts and a bounded byte source; the adapter
decides the transfer under the runtime attachment seam — permit-gated,
deadline-bounded, and capped at the configured per-attachment byte
ceiling — and admits the verified plaintext bytes with the canonical
event, or admits the descriptor-only event with the honest stable reason
when the policy, the ceiling, or the source refuses the transfer. A
transfer that only ran out of budget — permit contention, a deadline
that cut the read — is transient: the admission retries it inside its
budget before any exhausted descriptor is recorded.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import time
from contextlib import asynccontextmanager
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
from medre.core.ingress.types import AdmissionResult, DurableIngressDeferredError

from medre.adapters.discord.adapter import DiscordAdapter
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
    blobs: dict[str, bytes],
    *,
    max_concurrent: int = 2,
    acquire_timeout: float = 0.5,
    **policy,
) -> AttachmentRuntimeSeam:
    limits = {
        "max_attachment_bytes": 10_485_760,
        "transfer_timeout_seconds": 60.0,
        **policy,
    }
    return AttachmentRuntimeSeam(
        policy=AttachmentPolicyState(enabled=True, **limits),
        permits=AttachmentTransferPermits(
            max_concurrent=max_concurrent, acquire_timeout_seconds=acquire_timeout
        ),
        content=_Retained(blobs),
    )


def tracked_chunks(parts, consumed=None, error=None, delay=0.0):
    """One async-iterable CDN reader yielding *parts*, recording consumption.

    An optional *delay* applies before each chunk (a deadline probe) and an
    optional *error* raises after the last chunk (a transport failure).
    """

    async def reader():
        for part in parts:
            if delay:
                await asyncio.sleep(delay)
            if consumed is not None:
                consumed.append(part)
            yield part
        if error is not None:
            raise error

    return reader


def wire_attachment(*, reader=None, consumed=None, size=5, **overrides):
    """One hikari-shaped message attachment whose CDN body streams parts."""
    if reader is None:
        reader = tracked_chunks([b"hello"], consumed)

    @asynccontextmanager
    async def stream():
        yield reader()

    fields: dict[str, object] = {"stream": stream, **overrides}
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
        **fields,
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
        consumed: list[bytes] = []
        body = wire_attachment(consumed=consumed)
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
        assert consumed == [b"hello"]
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
        consumed: list[bytes] = []
        body = wire_attachment(consumed=consumed)
        await listen(incoming(content=None, attachments=(body,)))
        args = await admit_attachment(adapter, ctx)
        event = args.args[0]
        assert event.payload["attachment"]["unavailable_reason"] == "oversized"
        assert "content_ref" not in event.payload["attachment"]
        assert args.kwargs.get("attachment") is None
        assert consumed == []
    finally:
        await adapter.stop()


async def test_gateway_admits_descriptor_only_when_attachment_policy_is_off(gateway):
    import hikari

    ctx = context()
    adapter = await started_adapter(gateway, ctx)
    try:
        listen = gateway.listeners[hikari.GuildMessageCreateEvent]
        consumed: list[bytes] = []
        body = wire_attachment(consumed=consumed)
        await listen(incoming(content=None, attachments=(body,)))
        args = await admit_attachment(adapter, ctx)
        event = args.args[0]
        assert event.payload["attachment"]["unavailable_reason"] == "policy_disabled"
        assert args.kwargs.get("attachment") is None
        assert consumed == []
    finally:
        await adapter.stop()


async def test_gateway_refuses_oversize_bodies_midstream(gateway):
    import hikari

    ctx = context(attachments=attachment_seam({}, max_attachment_bytes=3))
    adapter = await started_adapter(gateway, ctx)
    try:
        listen = gateway.listeners[hikari.GuildMessageCreateEvent]
        consumed: list[bytes] = []
        # A lying declared size cannot smuggle an oversized body through:
        # the accumulator refuses at the first chunk past the ceiling, and
        # the remaining chunks are never read or buffered.
        body = wire_attachment(
            reader=tracked_chunks([b"tool", b"ong", b"and-more"], consumed), size=3
        )
        await listen(incoming(content=None, attachments=(body,)))
        args = await admit_attachment(adapter, ctx)
        event = args.args[0]
        assert event.payload["attachment"]["unavailable_reason"] == "oversized"
        assert args.kwargs.get("attachment") is None
        assert consumed == [b"tool"]
    finally:
        await adapter.stop()


async def test_gateway_admits_fetch_exhausted_when_the_source_fails(gateway):
    import hikari

    ctx = context(attachments=attachment_seam({}))
    adapter = await started_adapter(gateway, ctx)
    try:
        listen = gateway.listeners[hikari.GuildMessageCreateEvent]
        body = wire_attachment(
            reader=tracked_chunks([b"hello"], error=RuntimeError("cdn down"))
        )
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

        body = wire_attachment(reader=tracked_chunks([b"hello"], delay=1.0))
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

    # A permit held across the whole admission budget exhausts the retry
    # window: the read never starts, and the honest exhausted descriptor
    # is the terminal instead of an unbounded retry loop.
    seam = attachment_seam({}, max_concurrent=1)
    ctx = context(attachments=seam)
    adapter = await started_adapter(gateway, ctx)
    try:
        async with seam.permits.acquire():
            listen = gateway.listeners[hikari.GuildMessageCreateEvent]
            consumed: list[bytes] = []
            body = wire_attachment(consumed=consumed)
            await listen(incoming(content=None, attachments=(body,)))
            args = await admit_attachment(adapter, ctx)
            assert (
                args.args[0].payload["attachment"]["unavailable_reason"]
                == "fetch_exhausted"
            )
            assert args.kwargs.get("attachment") is None
            assert consumed == []
    finally:
        await adapter.stop()


async def test_gateway_retries_a_busy_transfer_gate_until_a_permit_frees(gateway):
    import hikari

    # Permit contention is transient pressure, not a verdict: the read
    # retries inside the admission's budget and admits with its bytes once
    # a permit frees, instead of consuming the event as an exhausted
    # descriptor on the first contention window.
    seam = attachment_seam(
        {hello_ref(): b"hello"}, max_concurrent=1, acquire_timeout=0.05
    )
    ctx = context(attachments=seam)
    adapter = await started_adapter(gateway, ctx)
    acquired = asyncio.Event()

    async def hold_then_release():
        async with seam.permits.acquire():
            acquired.set()
            await asyncio.sleep(0.25)

    holder = asyncio.create_task(hold_then_release())
    try:
        # The permit is provably held before the message arrives: the
        # first read attempt always meets the busy gate, so the test
        # deterministically exercises the permit-timeout retry.
        await acquired.wait()
        listen = gateway.listeners[hikari.GuildMessageCreateEvent]
        consumed: list[bytes] = []
        body = wire_attachment(consumed=consumed)
        await listen(incoming(content=None, attachments=(body,)))
        args = await admit_attachment(adapter, ctx)
        assert args.kwargs["attachment"].data == b"hello"
        assert consumed == [b"hello"]
    finally:
        await adapter.stop()
        holder.cancel()


async def test_gateway_retries_a_deadline_cut_mid_read(gateway):
    import hikari

    # A deadline that cut the first attempt's read is transient budget
    # pressure: the admission retries the read, and a body that arrives
    # inside a later attempt admits with its bytes instead of the event
    # consuming as an exhausted descriptor.
    ctx = context(attachments=attachment_seam({}, transfer_timeout_seconds=0.05))
    adapter = await started_adapter(gateway, ctx)
    try:
        listen = gateway.listeners[hikari.GuildMessageCreateEvent]
        consumed: list[bytes] = []
        attempts = 0

        def cut_then_arrive():
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                return tracked_chunks([b"slow"], consumed, delay=0.2)()
            return tracked_chunks([b"hello"], consumed)()

        body = wire_attachment(reader=cut_then_arrive)
        await listen(incoming(content=None, attachments=(body,)))
        args = await admit_attachment(adapter, ctx)
        assert attempts == 2
        assert args.kwargs["attachment"].data == b"hello"
        assert consumed == [b"hello"]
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


async def test_gateway_admits_a_slow_legal_transfer_past_a_deferral(gateway):
    import hikari

    # A slow-but-legal read spends the resolution window its own budget:
    # the admission gate gets a fresh retry window, so a transfer that
    # outlasts the shared budget followed by one busy-gate deferral still
    # admits the decoded bytes instead of dropping them.
    calls = 0

    async def defer_once(event, provenance, *, attachment=None):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise DurableIngressDeferredError(event.event_id, ("gate_busy",))
        return AdmissionResult(event.event_id, True, provenance, "pending")

    ctx = context(attachments=attachment_seam({}))
    ctx.admit_inbound = AsyncMock(side_effect=defer_once)
    adapter = await started_adapter(gateway, ctx)
    try:
        listen = gateway.listeners[hikari.GuildMessageCreateEvent]
        consumed: list[bytes] = []
        body = wire_attachment(reader=tracked_chunks([b"hello"], consumed, delay=1.2))
        await listen(incoming(content=None, attachments=(body,)))
        await adapter._queue.join()
        assert calls == 2
        args = ctx.admit_inbound.await_args
        assert args is not None
        assert args.kwargs["attachment"].data == b"hello"
        assert consumed == [b"hello"]
    finally:
        await adapter.stop()


async def test_gateway_bounds_a_busy_gate_by_the_admission_budget(gateway):
    import hikari

    # A gate that stays busy cannot hold one message's ingress for the
    # permit's own long wait: the bounded acquire surfaces as transient
    # budget pressure, and the exhausted descriptor terminalizes inside
    # the admission window instead of blocking for the full permit wait.
    seam = attachment_seam({}, max_concurrent=1, acquire_timeout=5.0)
    ctx = context(attachments=seam)
    adapter = await started_adapter(gateway, ctx)
    try:
        async with seam.permits.acquire():
            listen = gateway.listeners[hikari.GuildMessageCreateEvent]
            consumed: list[bytes] = []
            body = wire_attachment(consumed=consumed)
            start = time.monotonic()
            await listen(incoming(content=None, attachments=(body,)))
            await adapter._queue.join()
            elapsed = time.monotonic() - start
        assert elapsed < 3.0, "the busy gate blocked ingress past the budget"
        args = ctx.admit_inbound.await_args
        assert args is not None
        assert (
            args.args[0].payload["attachment"]["unavailable_reason"]
            == "fetch_exhausted"
        )
        assert consumed == []
    finally:
        await adapter.stop()


class _TrackedPermits:
    """Permit gate recording each release beside the reader's closure."""

    def __init__(self, inner, events: list[str]) -> None:
        self._inner = inner
        self._events = events

    def acquire(self):
        inner_cm = self._inner.acquire()
        events = self._events

        class _Permit:
            async def __aenter__(self):
                return await inner_cm.__aenter__()

            async def __aexit__(self, *exc_info):
                try:
                    return await inner_cm.__aexit__(*exc_info)
                finally:
                    events.append("released")

        return _Permit()


async def test_gateway_closes_the_reader_inside_the_permit_scope(gateway):
    from contextlib import asynccontextmanager

    import hikari

    # An oversize refusal closes the chunk iterator — and with it the CDN
    # stream context — while the read's permit is still held, so the open
    # response never outlives the transfer it belonged to.
    events: list[str] = []
    seam = AttachmentRuntimeSeam(
        policy=AttachmentPolicyState(
            enabled=True,
            max_attachment_bytes=3,
            transfer_timeout_seconds=60.0,
        ),
        permits=_TrackedPermits(
            AttachmentTransferPermits(max_concurrent=1, acquire_timeout_seconds=0.5),
            events,
        ),
        content=_Retained({}),
    )
    ctx = context(attachments=seam)
    adapter = await started_adapter(gateway, ctx)
    try:
        listen = gateway.listeners[hikari.GuildMessageCreateEvent]

        @asynccontextmanager
        async def tracked_stream():
            try:
                yield tracked_chunks([b"hello", b"!"])()
            finally:
                events.append("closed")

        body = wire_attachment(size=1, stream=tracked_stream)
        await listen(incoming(content=None, attachments=(body,)))
        await adapter._queue.join()
        args = ctx.admit_inbound.await_args
        assert args is not None
        assert args.args[0].payload["attachment"]["unavailable_reason"] == "oversized"
        assert events == ["closed", "released"]
    finally:
        await adapter.stop()
