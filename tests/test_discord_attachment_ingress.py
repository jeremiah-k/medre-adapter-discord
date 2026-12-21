"""Inbound attachment decode: the canonical file event and its admission.

A Discord message carrying attachments decodes to one ``message.file``
canonical event whose primary attachment descriptor names the first
native attachment; a caption rides the event payload's ``text`` field
and an attachment-only message carries no empty text key. The decoded
event holds under real durable admission: core resolves the wire-declared
descriptor into a retained one bound to the verified plaintext bytes, or
persists an honest unavailable state when only a reason is supplied.
"""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime

import pytest
from medre.core.events import EventKind
from medre.core.events.attachments import AttachmentDescriptor
from medre.core.ingress import (
    AttachmentContentUnavailableError,
    InboundAttachmentContent,
)
from medre.core.storage.sqlite.storage import SQLiteStorage

from medre.adapters.discord.adapter import DiscordAdapter
from medre.adapters.discord.config import SAMPLE_CHANNEL, DiscordConfig
from medre.adapters.discord.events import file_event
from medre.adapters.discord.fake import FakeDiscordAdapter
from medre.adapters.discord.profile import CAPABILITIES

INSTANT = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)


async def test_shared_declaration_declares_attachments_for_both_adapters():
    assert CAPABILITIES.attachments is True
    real = DiscordAdapter(DiscordConfig("discord_bridge", (SAMPLE_CHANNEL,)))
    fake = FakeDiscordAdapter("discord_bridge")
    assert (await real.health_check()).capabilities is CAPABILITIES
    assert (await fake.health_check()).capabilities is CAPABILITIES


def test_file_decode_maps_the_primary_attachment():
    event = file_event(
        "discord_bridge",
        channel="11",
        message_id="61",
        text="a caption",
        timestamp=INSTANT,
        guild_id="42",
        author_id="73",
        author_name="Example sender",
        attachment=AttachmentDescriptor(
            kind="image",
            filename="shot.png",
            mime_type="image/png",
            size_bytes=8,
            width=32,
            height=16,
        ).to_declared_payload(),
        native_attachment_id="77",
        attachment_count=1,
    )
    assert event.event_kind == EventKind.MESSAGE_FILE
    assert event.event_id == "discord:discord_bridge:11:61"
    assert event.payload["text"] == "a caption"
    declared = event.payload["attachment"]
    assert declared["kind"] == "image"
    assert declared["filename"] == "shot.png"
    assert declared["mime_type"] == "image/png"
    assert declared["size_bytes"] == 8
    assert declared["width"] == 32 and declared["height"] == 16
    assert "content_ref" not in declared and "unavailable_reason" not in declared
    assert event.metadata.native.data["discord"]["attachment_id"] == "77"
    assert event.metadata.native.data["discord"]["attachment_count"] == 1


def test_attachment_only_decode_carries_no_empty_text_key():
    event = file_event(
        "discord_bridge",
        channel="11",
        message_id="62",
        text="",
        timestamp=INSTANT,
        guild_id="42",
        author_id="73",
        author_name="Example sender",
        attachment=AttachmentDescriptor(kind="file").to_declared_payload(),
        native_attachment_id="78",
        attachment_count=1,
    )
    assert "text" not in event.payload
    assert event.payload["attachment"]["kind"] == "file"


async def test_decoded_event_holds_under_durable_admission(tmp_path):
    event = file_event(
        "discord_bridge",
        channel="11",
        message_id="61",
        text="a caption",
        timestamp=INSTANT,
        guild_id="42",
        author_id="73",
        author_name="Example sender",
        attachment=AttachmentDescriptor(
            kind="image",
            filename="shot.png",
            mime_type="image/png",
            size_bytes=8,
        ).to_declared_payload(),
        native_attachment_id="77",
        attachment_count=1,
    )
    store = SQLiteStorage(str(tmp_path / "decode.db"))
    await store.initialize()
    try:
        admitted = await store.admit_ingress(
            event,
            None,
            "live",
            attachment=InboundAttachmentContent(data=b"chipshot", declared_size=8),
        )
        fact = admitted.attachment
        assert fact is not None
        assert fact.retained is True
        assert fact.size_bytes == 8
        # The content reference is core-computed from the measured bytes and
        # the association scope returns exactly the verified plaintext.
        stored = await store.load_attachment_content(
            admitted.event_id, fact.content_ref
        )
        assert stored.data == b"chipshot"
    finally:
        await store.close()


async def test_descriptor_only_decode_admits_an_honest_unavailable_state(tmp_path):
    event = file_event(
        "discord_bridge",
        channel="11",
        message_id="63",
        text="",
        timestamp=INSTANT,
        guild_id="42",
        author_id="73",
        author_name="Example sender",
        attachment=AttachmentDescriptor(
            kind="video",
            filename="clip.mp4",
            mime_type="video/mp4",
            size_bytes=9_000,
        )
        .with_unavailable("oversized")
        .to_payload(),
        native_attachment_id="79",
        attachment_count=1,
    )
    store = SQLiteStorage(str(tmp_path / "decode-unavailable.db"))
    await store.initialize()
    try:
        admitted = await store.admit_ingress(event, None, "live")
        assert admitted.created is True
        assert admitted.attachment is None
        # Nothing was retained: the unavailable state carries no bytes to
        # load and consumes none of the retained quota.
        assert await store.attachment_retained_bytes() == 0
        with pytest.raises(AttachmentContentUnavailableError, match="association"):
            await store.load_attachment_content(admitted.event_id, "sha256:" + "0" * 64)
    finally:
        await store.close()


async def test_decoded_bytes_round_trip_verified_plaintext(tmp_path):
    event = file_event(
        "discord_bridge",
        channel="11",
        message_id="64",
        text="",
        timestamp=INSTANT,
        guild_id="42",
        author_id="73",
        author_name="Example sender",
        attachment=AttachmentDescriptor(
            kind="file", filename="hello.txt", mime_type="text/plain", size_bytes=5
        ).to_declared_payload(),
        native_attachment_id="80",
        attachment_count=1,
    )
    store = SQLiteStorage(str(tmp_path / "decode-verified.db"))
    await store.initialize()
    try:
        admitted = await store.admit_ingress(
            event,
            None,
            "live",
            attachment=InboundAttachmentContent(data=b"hello", declared_size=5),
        )
        content_ref = admitted.attachment.content_ref
        stored = await store.load_attachment_content(admitted.event_id, content_ref)
        assert stored.data == b"hello"
        assert stored.size_bytes == 5
        assert content_ref == "sha256:" + hashlib.sha256(b"hello").hexdigest()
        # A forged content reference fails the association scope.
        with pytest.raises(AttachmentContentUnavailableError, match="association"):
            await store.load_attachment_content(admitted.event_id, "sha256:" + "0" * 64)
    finally:
        await store.close()
