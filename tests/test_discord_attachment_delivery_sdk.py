"""Outbound attachment delivery through the pinned Hikari REST surface.

A rendered attachment payload carries exactly one retained descriptor;
delivery loads the retained bytes for the event through the runtime
attachment seam — one transfer permit and one policy deadline spanning
the load and the multipart upload — and uploads them with the caption
as one Discord message. Retained content without an enabled attachment
policy, content that is missing or fails integrity, and unbounded
captions all refuse before any request leaves.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import threading
import time
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from medre.core.contracts import (
    AdapterContext,
    AdapterPermanentError,
    AdapterSendError,
)
from medre.core.ingress import (
    AttachmentContentUnavailableError,
    AttachmentPolicyState,
    AttachmentRuntimeSeam,
    AttachmentTransferPermits,
    AttachmentTransferPermitTimeoutError,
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


async def test_deliver_lets_a_slow_upload_run_past_the_fixed_send_timeout(gateway):
    # The multipart upload leg is governed by the adapter's transfer
    # deadline, not the fixed text-send timeout: a nine-second upload
    # inside a twelve-second transfer budget completes instead of being
    # cut as an unknown-acceptance permanent error.
    seam = attachment_seam({hello_ref(): b"hello"}, transfer_timeout_seconds=12.0)

    async def slow_upload(*args, **kwargs):
        await asyncio.sleep(9.0)
        return SimpleNamespace(id=1234, channel_id=11)

    gateway.rest.create_message = AsyncMock(side_effect=slow_upload)
    adapter = await started_adapter(context(attachments=seam))
    try:
        handoff = await adapter.deliver(
            result({"text": "a caption", "attachment": hello_descriptor()})
        )
        assert handoff.native_message_id == "1234"
        upload = gateway.rest.create_message.await_args
        assert upload.args[1] == "a caption"
    finally:
        await adapter.stop()


class StalledContent:
    """Retained content whose load blocks in a worker past any deadline."""

    def __init__(self, inner, started, release):
        self.inner = inner
        self.started = started
        self.release = release

    async def load_for_event(self, event_id, content_ref):
        await asyncio.to_thread(self._stall)
        return await self.inner.load_for_event(event_id, content_ref)

    def _stall(self):
        self.started.set()
        self.release.wait(5.0)


def stalled_seam(started, release, timeout):
    return AttachmentRuntimeSeam(
        policy=AttachmentPolicyState(
            enabled=True,
            max_attachment_bytes=10_485_760,
            transfer_timeout_seconds=timeout,
        ),
        permits=AttachmentTransferPermits(
            max_concurrent=1, acquire_timeout_seconds=0.5
        ),
        content=StalledContent(_Retained({hello_ref(): b"hello"}), started, release),
    )


async def test_deliver_deadline_keeps_the_permit_until_the_load_stops(gateway):
    """A stalled retained load past the deadline still counts against the cap."""
    started = threading.Event()
    release = threading.Event()
    seam = stalled_seam(started, release, timeout=0.05)
    adapter = await started_adapter(context(attachments=seam))
    try:
        start = time.monotonic()
        with pytest.raises(AdapterSendError, match="deadline"):
            await adapter.deliver(
                result({"text": "", "attachment": hello_descriptor()})
            )
        # The configured deadline surfaces well below the simulated load;
        # the load itself is still draining in its worker.
        assert time.monotonic() - start < 1.0
        assert await asyncio.to_thread(started.wait, 5.0)
        # The permit stays held while the load runs: no replacement
        # transfer can start in its place.
        with pytest.raises(AttachmentTransferPermitTimeoutError):
            async with seam.permits.acquire():
                pass
        release.set()
        deadline = time.monotonic() + 5.0
        while True:
            try:
                async with seam.permits.acquire():
                    break
            except AttachmentTransferPermitTimeoutError:
                # A permit that never returns is a leak the loop must
                # report, not spin on forever.
                assert (
                    time.monotonic() < deadline
                ), "the reaper never released the transfer permit"
                await asyncio.sleep(0.05)
    finally:
        await adapter.stop()


async def test_deliver_cancellation_keeps_the_load_permit(gateway):
    """A cancelled delivery hands the load's permit to the reaper."""
    started = threading.Event()
    release = threading.Event()
    seam = stalled_seam(started, release, timeout=60.0)
    adapter = await started_adapter(context(attachments=seam))
    try:
        delivery = asyncio.ensure_future(
            adapter.deliver(result({"text": "", "attachment": hello_descriptor()}))
        )
        assert await asyncio.to_thread(started.wait, 5.0)
        delivery.cancel()
        with pytest.raises(asyncio.CancelledError):
            await delivery
        # The shielded load keeps running, and its permit keeps counting.
        with pytest.raises(AttachmentTransferPermitTimeoutError):
            async with seam.permits.acquire():
                pass
        release.set()
        deadline = time.monotonic() + 5.0
        while True:
            try:
                async with seam.permits.acquire():
                    break
            except AttachmentTransferPermitTimeoutError:
                assert time.monotonic() < deadline, "permit leaked after cancel"
                await asyncio.sleep(0.05)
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


async def test_deliver_refuses_retained_content_over_the_current_ceiling(gateway):
    # The seam verifies association and integrity, never the current limit:
    # retained content admitted under a larger cap can outlive a reduced
    # one, and the descriptor's declared size is not the authority. The
    # measured length refuses permanently before the upload — nothing is
    # submitted and the verdict is not acceptance-unknown.
    seam = attachment_seam({hello_ref(): b"hello"})
    reduced = AttachmentRuntimeSeam(
        policy=AttachmentPolicyState(
            enabled=True,
            max_attachment_bytes=4,
            transfer_timeout_seconds=seam.policy.transfer_timeout_seconds,
        ),
        permits=seam.permits,
        content=seam.content,
    )
    adapter = await started_adapter(context(attachments=reduced))
    try:
        with pytest.raises(AdapterPermanentError, match="ceiling"):
            await adapter.deliver(
                result({"text": "", "attachment": hello_descriptor()})
            )
        assert gateway.rest.create_message.await_count == 0
    finally:
        await adapter.stop()


async def test_deliver_holds_one_transfer_permit_across_load_and_upload(gateway):
    seam = attachment_seam({hello_ref(): b"hello"}, max_concurrent=1)
    held: dict[str, int] = {}
    original_load = seam.content.load_for_event
    original_create = gateway.rest.create_message

    async def load_for_event(event_id, content_ref):
        held["during_load"] = seam.permits._semaphore._value
        return await original_load(event_id, content_ref)

    async def create_message(*args, **kwargs):
        held["during_upload"] = seam.permits._semaphore._value
        return await original_create(*args, **kwargs)

    seam.content.load_for_event = load_for_event
    gateway.rest.create_message = AsyncMock(side_effect=create_message)
    adapter = await started_adapter(context(attachments=seam))
    try:
        await adapter.deliver(result({"text": "", "attachment": hello_descriptor()}))
        # The permit stays held from the load through the multipart upload
        # and is released on the only exit path afterwards.
        assert held["during_load"] == 0
        assert held["during_upload"] == 0
        assert seam.permits._semaphore._value == 1
    finally:
        await adapter.stop()


async def test_deliver_refuses_a_busy_transfer_gate(gateway):
    seam = attachment_seam({hello_ref(): b"hello"}, max_concurrent=1)
    adapter = await started_adapter(context(attachments=seam))
    try:
        async with seam.permits.acquire():
            from medre.core.contracts import AdapterSendError

            with pytest.raises(AdapterSendError, match="permit") as refused:
                await adapter.deliver(
                    result({"text": "", "attachment": hello_descriptor()})
                )
            assert refused.value.transient is True
        assert gateway.rest.create_message.await_count == 0
    finally:
        await adapter.stop()


async def test_deliver_maps_a_deadline_cut_before_the_upload_transient(gateway):
    # The policy deadline expiring during the load never reached the wire:
    # the transfer only ran out of budget, so core may retry it.
    seam = attachment_seam({hello_ref(): b"hello"}, transfer_timeout_seconds=0.1)
    stalled = seam.content.load_for_event

    async def slow_load(event_id, content_ref):
        await asyncio.sleep(1)
        return await stalled(event_id, content_ref)

    seam.content.load_for_event = slow_load
    adapter = await started_adapter(context(attachments=seam))
    try:
        from medre.core.contracts import AdapterSendError

        with pytest.raises(AdapterSendError, match="deadline") as cut:
            await adapter.deliver(
                result({"text": "", "attachment": hello_descriptor()})
            )
        assert cut.value.transient is True
        assert gateway.rest.create_message.await_count == 0
    finally:
        await adapter.stop()


async def test_deliver_maps_a_deadline_cut_mid_upload_to_acceptance_unknown(gateway):
    # The policy deadline expiring while the multipart request is on the
    # wire cannot tell whether Discord accepted the message — replaying
    # would post a second one — so the outcome is a permanent
    # acceptance-unknown verdict that stops core's retry.
    seam = attachment_seam({hello_ref(): b"hello"}, transfer_timeout_seconds=0.1)
    original_create = gateway.rest.create_message

    async def slow_create(*args, **kwargs):
        await asyncio.sleep(1)
        return await original_create(*args, **kwargs)

    gateway.rest.create_message = AsyncMock(side_effect=slow_create)
    adapter = await started_adapter(context(attachments=seam))
    try:
        with pytest.raises(AdapterPermanentError, match="inspect") as cut:
            await adapter.deliver(
                result({"text": "", "attachment": hello_descriptor()})
            )
        assert cut.value.transient is False
        assert gateway.rest.create_message.await_count == 1
    finally:
        await adapter.stop()
