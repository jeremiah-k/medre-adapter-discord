"""Fake/default parity for the Discord attachment surface.

The real adapter and the network-free fake share one ``CAPABILITIES``
object, one rendered-payload gate, and one seam-driven retained-content
load, so the fake exercises the same attachment contract without the SDK:
only retained descriptors pass the gate, the transfer honors the
configured budgets, and policy-disabled content refuses permanently.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest
from medre.core.contracts import (
    AdapterContext,
    AdapterPermanentError,
    AdapterSendError,
)
from medre.core.events import EventKind
from medre.core.ingress import (
    AttachmentPolicyState,
    AttachmentRuntimeSeam,
    AttachmentTransferPermits,
    StoredAttachmentContent,
)
from medre.core.rendering.renderer import RenderingResult

from medre.adapters.discord.config import SAMPLE_CHANNEL
from medre.adapters.discord.fake import FakeDiscordAdapter
from medre.adapters.discord.profile import CAPABILITIES


class _Retained:
    """Dictionary-backed stand-in for core's retained-content access."""

    def __init__(self, blobs: dict[str, bytes]) -> None:
        self.blobs = blobs

    async def load_for_event(
        self, event_id: str, content_ref: str
    ) -> StoredAttachmentContent:
        data = self.blobs[content_ref]
        return StoredAttachmentContent(
            content_ref=content_ref, size_bytes=len(data), data=data
        )


class _Slow:
    """Content access whose load never returns inside any deadline."""

    async def load_for_event(self, event_id: str, content_ref: str) -> None:
        await asyncio.sleep(1)
        raise AssertionError("the transfer deadline did not bound the load")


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


def hello_descriptor() -> dict[str, object]:
    return {
        "kind": "file",
        "filename": "hello.txt",
        "mime_type": "text/plain",
        "size_bytes": 5,
        "content_ref": "sha256:" + hashlib.sha256(b"hello").hexdigest(),
    }


def context(attachments=None) -> AdapterContext:
    return AdapterContext(
        adapter_id="discord_bridge",
        publish_inbound=AsyncMock(),
        logger=logging.getLogger(__name__),
        clock=lambda: datetime.now(UTC),
        shutdown_event=asyncio.Event(),
        attachments=attachments,
    )


def result(payload: dict[str, object]) -> RenderingResult:
    return RenderingResult("source", "discord_bridge", SAMPLE_CHANNEL, payload)


async def test_shared_declaration_declares_attachments_for_both_adapters():
    assert CAPABILITIES.attachments is True


async def test_shared_gate_accepts_only_the_retained_attachment_payload():
    fake = FakeDiscordAdapter("discord_bridge")
    ctx = context(
        attachments=attachment_seam({hello_descriptor()["content_ref"]: b"hello"})
    )
    await fake.start(ctx)
    try:
        handoff = await fake.deliver(
            result({"text": "", "attachment": hello_descriptor()})
        )
        assert handoff.confirmation_level == "remote_service"
        assert handoff.native_message_id is not None
        for payload in (
            {
                "text": "b",
                "reaction": "\U0001f44d",
                "reaction_target": "5",
                "attachment": hello_descriptor(),
            },
            {"text": "", "attachment": {"kind": "file", "filename": "x.txt"}},
            {"text": "", "attachment": "not-a-descriptor"},
            {
                "text": "",
                "attachment": {
                    "kind": "file",
                    "filename": "gone.txt",
                    "size_bytes": 3,
                    "unavailable_reason": "oversized",
                },
            },
            {"text": "", "attachment": {"kind": "file", "content_ref": "not-a-ref"}},
        ):
            with pytest.raises(AdapterPermanentError):
                await fake.deliver(result(payload))
    finally:
        await fake.stop()


async def test_fake_delivers_the_retained_attachment_payload():
    fake = FakeDiscordAdapter("discord_bridge")
    ctx = context(
        attachments=attachment_seam({hello_descriptor()["content_ref"]: b"hello"})
    )
    await fake.start(ctx)
    try:
        handoff = await fake.deliver(
            result({"text": "a caption", "attachment": hello_descriptor()})
        )
        assert handoff.native_message_id is not None
        # The fake records the measured facts of the seam-driven load — the
        # verified bytes themselves stay in the seam's bounded retention, so
        # the fake never accumulates unbounded byte copies of its own.
        assert fake.delivered_attachments == [
            {
                "content_ref": hello_descriptor()["content_ref"],
                "filename": "hello.txt",
                "size_bytes": 5,
            }
        ]
    finally:
        await fake.stop()


async def test_fake_deliver_requires_the_attachment_policy_for_retained_content():
    fake = FakeDiscordAdapter("discord_bridge")
    await fake.start(context())
    try:
        with pytest.raises(AdapterPermanentError, match="attachment policy"):
            await fake.deliver(result({"text": "", "attachment": hello_descriptor()}))
        assert fake.delivered_attachments == []
    finally:
        await fake.stop()


async def test_fake_deliver_refuses_a_disabled_attachment_policy():
    # The shared seam check refuses permanently when the runtime policy is
    # disabled, not only when no seam exists: the load is never attempted,
    # so no content reaches the fake's delivery record.
    fake = FakeDiscordAdapter("discord_bridge")
    seam = attachment_seam({hello_descriptor()["content_ref"]: b"hello"})
    disabled = AttachmentRuntimeSeam(
        policy=AttachmentPolicyState(
            enabled=False,
            max_attachment_bytes=seam.policy.max_attachment_bytes,
            transfer_timeout_seconds=seam.policy.transfer_timeout_seconds,
        ),
        permits=seam.permits,
        content=seam.content,
    )
    await fake.start(context(attachments=disabled))
    try:
        with pytest.raises(AdapterPermanentError, match="attachment policy"):
            await fake.deliver(result({"text": "", "attachment": hello_descriptor()}))
        assert fake.delivered_attachments == []
    finally:
        await fake.stop()


async def test_fake_deliver_keeps_retained_content_at_the_exact_ceiling():
    # The measured length is the authority: content exactly at the current
    # cap delivers, and the descriptor's declared size never widens it.
    fake = FakeDiscordAdapter("discord_bridge")
    ref = hello_descriptor()["content_ref"]
    seam = attachment_seam({ref: b"hello"}, max_attachment_bytes=5)
    await fake.start(context(attachments=seam))
    try:
        handoff = await fake.deliver(
            result({"text": "", "attachment": hello_descriptor()})
        )
        assert handoff.native_message_id is not None
        assert fake.delivered_attachments == [
            {"content_ref": ref, "filename": "hello.txt", "size_bytes": 5}
        ]
    finally:
        await fake.stop()


async def test_fake_deliver_refuses_retained_content_over_the_current_ceiling():
    # The seam verifies association and integrity, never the current limit:
    # retained content admitted under a larger cap can outlive a reduced
    # one, and the descriptor's declared size is not the authority. The
    # measured length refuses permanently before the send, so nothing
    # reaches the record and the verdict is not acceptance-unknown.
    fake = FakeDiscordAdapter("discord_bridge")
    ref = hello_descriptor()["content_ref"]
    seam = attachment_seam({ref: b"hello"})
    reduced = AttachmentRuntimeSeam(
        policy=AttachmentPolicyState(
            enabled=True,
            max_attachment_bytes=4,
            transfer_timeout_seconds=seam.policy.transfer_timeout_seconds,
        ),
        permits=seam.permits,
        content=seam.content,
    )
    await fake.start(context(attachments=reduced))
    try:
        with pytest.raises(AdapterPermanentError, match="ceiling"):
            await fake.deliver(result({"text": "", "attachment": hello_descriptor()}))
        assert fake.delivered_attachments == []
    finally:
        await fake.stop()


async def test_fake_deliver_honors_the_attachment_transfer_budgets():
    fake = FakeDiscordAdapter("discord_bridge")
    seam = attachment_seam(
        {hello_descriptor()["content_ref"]: b"hello"}, max_concurrent=1
    )
    ctx = context(attachments=seam)
    await fake.start(ctx)
    try:
        # A busy transfer gate is transient pressure, not a malformed payload.
        async with seam.permits.acquire():
            with pytest.raises(AdapterSendError, match="permit"):
                await fake.deliver(
                    result({"text": "", "attachment": hello_descriptor()})
                )
        # A load that outlives the configured transfer deadline is transient.
        slow = AttachmentRuntimeSeam(
            policy=AttachmentPolicyState(
                enabled=True,
                max_attachment_bytes=10_485_760,
                transfer_timeout_seconds=0.05,
            ),
            permits=AttachmentTransferPermits(
                max_concurrent=1, acquire_timeout_seconds=0.5
            ),
            content=_Slow(),
        )
        ctx.attachments = slow
        with pytest.raises(AdapterSendError, match="deadline"):
            await fake.deliver(result({"text": "", "attachment": hello_descriptor()}))
    finally:
        await fake.stop()


async def test_fake_delivered_attachment_history_stays_bounded():
    # The delivery history caps itself like every family fake's tracking
    # lists: a long smoke run cannot accumulate unbounded retained-byte
    # copies, and the oldest facts evict first.
    fake = FakeDiscordAdapter("discord_bridge")
    refs = [
        "sha256:" + hashlib.sha256(str(n).encode()).hexdigest() for n in range(1005)
    ]
    await fake.start(context(attachments=attachment_seam({ref: b"x" for ref in refs})))
    try:
        for ref in refs:
            descriptor = {**hello_descriptor(), "content_ref": ref}
            await fake.deliver(result({"text": "", "attachment": descriptor}))
        assert len(fake.delivered_attachments) == 1000
        # The declared descriptor size (5) never overrides the measured
        # length of the bytes the seam returned (1).
        assert fake.delivered_attachments[0] == {
            "content_ref": refs[5],
            "filename": "hello.txt",
            "size_bytes": 1,
        }
        assert fake.delivered_attachments[-1] == {
            "content_ref": refs[-1],
            "filename": "hello.txt",
            "size_bytes": 1,
        }
    finally:
        await fake.stop()


async def test_fake_make_event_builds_file_events():
    fake = FakeDiscordAdapter("discord_bridge")
    await fake.start(context())
    try:
        event = fake.make_event(
            text="see attached",
            event_kind=EventKind.MESSAGE_FILE,
            attachment=(b"hello", "hello.txt"),
        )
        assert event.event_kind == EventKind.MESSAGE_FILE
        assert event.payload["text"] == "see attached"
        assert event.payload["attachment"]["filename"] == "hello.txt"
        assert event.payload["attachment"]["size_bytes"] == 5
        with pytest.raises(ValueError, match="text and file messages only"):
            fake.make_event(text="x", event_kind=EventKind.MESSAGE_EDITED)
    finally:
        await fake.stop()
