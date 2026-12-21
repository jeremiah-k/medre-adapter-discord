"""Outbound attachment delivery through the pinned Hikari REST surface.

A rendered attachment payload carries exactly one retained descriptor;
delivery loads the retained bytes for the event through the runtime
attachment seam — permit-gated and deadline-bounded — and uploads them
with the caption as one Discord message. Retained content without an
enabled attachment policy, content that is missing or fails integrity,
and unbounded captions all refuse before any request leaves.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from medre.core.contracts import AdapterContext, AdapterPermanentError
from medre.core.ingress import (
    AttachmentContentUnavailableError,
    AttachmentPolicyState,
    AttachmentRuntimeSeam,
    AttachmentTransferPermits,
    StoredAttachmentContent,
)
from medre.core.ingress.types import AdmissionResult
from medre.core.rendering.renderer import RenderingResult

from medre.adapters.discord.adapter import DiscordAdapter
from medre.adapters.discord.config import DiscordConfig

pytestmark = pytest.mark.sdk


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


def hello_ref() -> str:
    return "sha256:" + hashlib.sha256(b"hello").hexdigest()


def hello_descriptor() -> dict[str, object]:
    return {
        "kind": "file",
        "filename": "hello.txt",
        "mime_type": "text/plain",
        "size_bytes": 5,
        "content_ref": hello_ref(),
    }


def result(payload: dict[str, object]) -> RenderingResult:
    return RenderingResult(
        "discord:discord_bridge:11:61", "discord_bridge", "11", payload
    )


@pytest.fixture
def gateway(monkeypatch):
    import hikari

    class Gateway:
        is_alive = False

        def __init__(self, token, **kwargs):
            self.listeners = {}
            self.shards = {0: SimpleNamespace(is_connected=True)}
            self.rest = SimpleNamespace(
                fetch_channel=AsyncMock(
                    return_value=SimpleNamespace(type=hikari.ChannelType.GUILD_TEXT)
                ),
                create_message=AsyncMock(
                    return_value=SimpleNamespace(id=1234, channel_id=11)
                ),
            )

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


def context(attachments=None) -> AdapterContext:
    async def admit(event, provenance, *, attachment=None):
        return AdmissionResult(event.event_id, True, provenance, "pending")

    return AdapterContext(
        adapter_id="discord_bridge",
        publish_inbound=AsyncMock(),
        logger=logging.getLogger(__name__),
        clock=lambda: datetime.now(UTC),
        shutdown_event=asyncio.Event(),
        admit_inbound=admit,
        attachments=attachments,
    )


async def started_adapter(ctx):
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "example-secret"))
    await adapter.start(ctx)
    return adapter


async def test_deliver_uploads_retained_attachment_bytes(gateway):
    seam = attachment_seam({hello_ref(): b"hello"})
    adapter = await started_adapter(context(attachments=seam))
    try:
        handoff = await adapter.deliver(
            result({"text": "a caption", "attachment": hello_descriptor()})
        )
        assert handoff.native_message_id == "1234"
        assert handoff.confirmation_level == "remote_service"
        assert seam.content.loads == [("discord:discord_bridge:11:61", hello_ref())]
        upload = gateway.rest.create_message.await_args
        assert upload.kwargs["attachment"].data == b"hello"
        assert upload.kwargs["attachment"].filename == "hello.txt"
        assert upload.args[1] == "a caption"
        assert upload.kwargs["nonce"]
    finally:
        await adapter.stop()


async def test_deliver_sends_an_attachment_without_a_caption(gateway):
    seam = attachment_seam({hello_ref(): b"hello"})
    adapter = await started_adapter(context(attachments=seam))
    try:
        handoff = await adapter.deliver(
            result({"text": "", "attachment": hello_descriptor()})
        )
        assert handoff.native_message_id == "1234"
        upload = gateway.rest.create_message.await_args
        assert upload.args[1] == ""
    finally:
        await adapter.stop()


async def test_deliver_requires_the_attachment_policy_for_retained_content(gateway):
    adapter = await started_adapter(context())
    try:
        with pytest.raises(AdapterPermanentError, match="attachment policy"):
            await adapter.deliver(
                result({"text": "", "attachment": hello_descriptor()})
            )
        assert gateway.rest.create_message.await_count == 0
    finally:
        await adapter.stop()


async def test_deliver_refuses_unavailable_retained_content(gateway):
    class _Missing:
        async def load_for_event(self, event_id: str, content_ref: str):
            raise AttachmentContentUnavailableError(
                "retained attachment bytes are missing", reason="content_missing"
            )

    adapter = await started_adapter(
        context(
            attachments=AttachmentRuntimeSeam(
                policy=AttachmentPolicyState(
                    enabled=True,
                    max_attachment_bytes=10_485_760,
                    transfer_timeout_seconds=60.0,
                ),
                permits=AttachmentTransferPermits(
                    max_concurrent=1, acquire_timeout_seconds=0.5
                ),
                content=_Missing(),
            )
        )
    )
    try:
        with pytest.raises(AdapterPermanentError, match="content_missing"):
            await adapter.deliver(
                result({"text": "", "attachment": hello_descriptor()})
            )
    finally:
        await adapter.stop()


async def test_deliver_bounds_the_attachment_caption(gateway):
    seam = attachment_seam({hello_ref(): b"hello"})
    adapter = await started_adapter(context(attachments=seam))
    try:
        with pytest.raises(AdapterPermanentError, match="2000"):
            await adapter.deliver(
                result({"text": "x" * 2001, "attachment": hello_descriptor()})
            )
        assert gateway.rest.create_message.await_count == 0
    finally:
        await adapter.stop()


async def test_deliver_refuses_a_busy_transfer_gate(gateway):
    seam = attachment_seam({hello_ref(): b"hello"}, max_concurrent=1)
    adapter = await started_adapter(context(attachments=seam))
    try:
        async with seam.permits.acquire():
            from medre.core.contracts import AdapterSendError

            with pytest.raises(AdapterSendError, match="permit"):
                await adapter.deliver(
                    result({"text": "", "attachment": hello_descriptor()})
                )
        assert gateway.rest.create_message.await_count == 0
    finally:
        await adapter.stop()
