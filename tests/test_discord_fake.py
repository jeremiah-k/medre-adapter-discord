"""Fake/default parity for the shared Discord capability declaration.

The real adapter and the network-free fake share one ``CAPABILITIES``
object, so the ``replies="native"`` declaration flips together with the
implemented send/ingest contract. The fake validates the renderer's native
payload through the real adapter gate and emits decimal snowflake IDs for
text-bearing sends that round-trip as reply targets without SDK or network;
in-place reactions, edits, and deletes keep their target's identity and
report no native message of their own. Discord event mapping also holds
under real durable admission: an edit claims no native ref, so it is
created even when the original message's ref is already stored.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest
from medre.core.contracts import (
    AdapterContext,
    AdapterPermanentError,
    AdapterSendError,
)
from medre.core.events.canonical import NativeMessageRef, NativeRef
from medre.core.rendering.renderer import RenderingContext, RenderingResult
from medre.core.storage.sqlite.storage import SQLiteStorage
from msgspec.structs import replace as replace_event

from medre.adapters.discord.adapter import DiscordAdapter
from medre.adapters.discord.config import SAMPLE_CHANNEL, DiscordConfig
from medre.adapters.discord.events import edit_event, message_event
from medre.adapters.discord.fake import FakeDiscordAdapter
from medre.adapters.discord.profile import CAPABILITIES
from medre.adapters.discord.renderer import DiscordRenderer


def context() -> AdapterContext:
    return AdapterContext(
        adapter_id="discord_bridge",
        publish_inbound=AsyncMock(),
        logger=logging.getLogger(__name__),
        clock=lambda: datetime.now(UTC),
        shutdown_event=asyncio.Event(),
    )


async def test_shared_declaration_flips_replies_native_for_both_adapters():
    assert CAPABILITIES.replies == "native"
    assert CAPABILITIES.reactions == "native"
    assert CAPABILITIES.edits == "native"
    assert CAPABILITIES.deletes == "native"
    assert CAPABILITIES.typing is True
    real = DiscordAdapter(DiscordConfig("discord_bridge", (SAMPLE_CHANNEL,)))
    fake = FakeDiscordAdapter("discord_bridge")
    assert (await real.health_check()).capabilities is CAPABILITIES
    assert (await fake.health_check()).capabilities is CAPABILITIES


async def test_fake_delivers_the_native_reply_payload():
    fake = FakeDiscordAdapter("discord_bridge")
    await fake.start(context())
    try:
        result = RenderingResult(
            "source",
            "discord_bridge",
            SAMPLE_CHANNEL,
            {
                "text": "[MA] River: Hello from Matrix",
                "reply": "18446744073709551615",
                "reply_must_exist": False,
                "mentions_reply": False,
            },
        )
        handoff = await fake.deliver(result)
        assert handoff.confirmation_level == "remote_service"
        assert handoff.native_channel_id == SAMPLE_CHANNEL
        assert handoff.native_message_id.isascii()
        assert handoff.native_message_id.isdigit()
        assert int(handoff.native_message_id) > 0
        with pytest.raises(AdapterPermanentError, match="snowflake"):
            await fake.deliver(
                RenderingResult(
                    "source",
                    "discord_bridge",
                    SAMPLE_CHANNEL,
                    {
                        "text": "hi",
                        "reply": "not-a-snowflake",
                        "reply_must_exist": False,
                        "mentions_reply": False,
                    },
                )
            )
        with pytest.raises(AdapterPermanentError, match="unexpected"):
            await fake.deliver(
                RenderingResult(
                    "source",
                    "discord_bridge",
                    SAMPLE_CHANNEL,
                    {"text": "hi", "bogus": 1},
                )
            )
        with pytest.raises(AdapterPermanentError, match="unexpected"):
            await fake.deliver(
                RenderingResult(
                    "source",
                    "discord_bridge",
                    SAMPLE_CHANNEL,
                    {
                        "text": "hi",
                        "reply": "5",
                        "reply_must_exist": False,
                        "mentions_reply": False,
                        "reaction_target": "6",
                    },
                )
            )
    finally:
        await fake.stop()


async def test_fake_deliver_refuses_destinations_outside_the_allowlist():
    # Parity with the real adapter's destination gate: the fake refuses the
    # same misrouted deliveries instead of accepting every channel.
    fake = FakeDiscordAdapter("discord_bridge", channel_allowlist=(SAMPLE_CHANNEL,))
    await fake.start(context())
    try:
        handoff = await fake.deliver(
            RenderingResult("source", "discord_bridge", SAMPLE_CHANNEL, {"text": "hi"})
        )
        assert handoff.native_channel_id == SAMPLE_CHANNEL
        with pytest.raises(AdapterPermanentError, match="allowed channel"):
            await fake.deliver(
                RenderingResult("source", "discord_bridge", "999", {"text": "hi"})
            )
    finally:
        await fake.stop()


async def test_fake_deliver_mirrors_the_stopped_send_contract():
    # The stopped real adapter's send is transient for every operation core
    # may reschedule and terminal for an edit, and its destination and
    # payload gates refuse ahead of the availability verdict, so a
    # malformed payload keeps its permanent refusal even when stopped. The
    # fake mirrors both orders.
    fake = FakeDiscordAdapter("discord_bridge")
    with pytest.raises(AdapterPermanentError, match="allowed channel"):
        await fake.deliver(
            RenderingResult("source", "discord_bridge", "999", {"text": "hi"})
        )
    with pytest.raises(AdapterPermanentError, match="positive snowflake"):
        await fake.deliver(
            RenderingResult(
                "source",
                "discord_bridge",
                SAMPLE_CHANNEL,
                {"text": "b", "edit": "not-a-snowflake"},
            )
        )
    for payload, transient in (
        ({"text": "hello"}, True),
        (
            {
                "text": "a caption",
                "attachment": {
                    "kind": "file",
                    "filename": "hello.txt",
                    "size_bytes": 5,
                    "content_ref": "sha256:" + "0" * 64,
                },
            },
            True,
        ),
        ({"delete": "18446744073709551615"}, True),
        ({"text": "Replacement body", "edit": "18446744073709551615"}, False),
    ):
        with pytest.raises(AdapterSendError, match="stopped") as unavailable:
            await fake.deliver(
                RenderingResult("source", "discord_bridge", SAMPLE_CHANNEL, payload)
            )
        assert unavailable.value.transient is transient


async def test_durable_admission_creates_the_edit_without_a_native_ref(tmp_path):
    """An edit event claims no (adapter, channel, message) identity.

    Core's durable admission treats an existing native identity as a
    duplicate and returns the original event. The edit therefore mints no
    native ref of its own, and admitting it after the original message
    still creates a distinct event; claiming the message's triple collapses
    the edit onto the message instead.
    """
    store = SQLiteStorage(str(tmp_path / "edit-admission.db"))
    await store.initialize()
    try:
        message = message_event(
            "discord_bridge",
            channel="11",
            message_id="51",
            text="Original body",
            timestamp=datetime(2026, 12, 19, 11, 0, tzinfo=UTC),
            guild_id="42",
            author_id="73",
            author_name="Example sender",
        )
        ref = message.source_native_ref
        assert ref is not None
        message_ref = NativeMessageRef(
            id=f"nref-inbound-{uuid.uuid4()}",
            event_id=message.event_id,
            adapter=ref.adapter,
            native_channel_id=ref.native_channel_id,
            native_message_id=ref.native_message_id,
            native_thread_id=ref.native_thread_id,
            native_relation_id=None,
            direction="inbound",
        )
        admitted = await store.admit_ingress(message, message_ref, "live")
        assert admitted.created is True
        assert admitted.event_id == message.event_id

        edited = edit_event(
            "discord_bridge",
            channel="11",
            message_id="51",
            text="Edited body",
            timestamp=datetime(2026, 12, 19, 12, 0, tzinfo=UTC),
            guild_id="42",
            author_id="73",
        )
        assert edited.source_native_ref is None
        created = await store.admit_ingress(edited, edited.source_native_ref, "live")
        assert created.created is True
        assert created.event_id == edited.event_id

        claim = replace_event(
            edited,
            source_native_ref=ref,
            event_id=("discord:discord_bridge:11:51:edit:claim-with-fresh-identity"),
        )
        # Production derives the persisted ref from the event itself, so the
        # claim carries its own record. The attempted edit's event id and
        # the ref row id are fresh, so the (adapter, channel, message)
        # triple is the only collision: the collapse below can only come
        # from native-identity deduplication, not either primary key.
        claim_ref = NativeMessageRef(
            id=f"nref-claim-{uuid.uuid4()}",
            event_id=claim.event_id,
            adapter=ref.adapter,
            native_channel_id=ref.native_channel_id,
            native_message_id=ref.native_message_id,
            native_thread_id=ref.native_thread_id,
            native_relation_id=None,
            direction="inbound",
        )
        collapsed = await store.admit_ingress(claim, claim_ref, "live")
        assert collapsed.created is False
        assert collapsed.event_id == message.event_id
    finally:
        await store.close()


async def test_edit_identity_splits_same_time_bodies_and_migrates_legacy_rows(
    tmp_path,
):
    """Edit identity binds the instant plus the exact replacement body.

    Same-instant identical redelivery collapses onto one event, a distinct
    body at the same instant becomes a second event, the original native
    triple keeps resolving to the message alone, and a pre-change
    timestamp-only row admits the same raw update once more under its new
    identity — once, with both stored IDs unchanged afterwards.
    """
    db_path = str(tmp_path / "edit-identity.db")
    instant = datetime(2026, 12, 19, 12, 0, tzinfo=UTC)

    def edit_for(text: str):
        return edit_event(
            "discord_bridge",
            channel="11",
            message_id="51",
            text=text,
            timestamp=instant,
            guild_id="42",
            author_id="73",
        )

    store = SQLiteStorage(db_path)
    await store.initialize()
    try:
        message = message_event(
            "discord_bridge",
            channel="11",
            message_id="51",
            text="Original body",
            timestamp=datetime(2026, 12, 19, 11, 0, tzinfo=UTC),
            guild_id="42",
            author_id="73",
            author_name="Example sender",
        )
        ref = message.source_native_ref
        assert ref is not None
        message_ref = NativeMessageRef(
            id=f"nref-inbound-{uuid.uuid4()}",
            event_id=message.event_id,
            adapter=ref.adapter,
            native_channel_id=ref.native_channel_id,
            native_message_id=ref.native_message_id,
            native_thread_id=ref.native_thread_id,
            native_relation_id=None,
            direction="inbound",
        )
        admitted = await store.admit_ingress(message, message_ref, "live")
        assert admitted.created is True

        body_a = edit_for("Body A")
        first = await store.admit_ingress(body_a, body_a.source_native_ref, "live")
        assert first.created is True
        # Identical redelivery of a fresh decode of the same edit collapses
        # onto one event: decoder identity and storage dedupe hold together.
        redelivery = edit_for("Body A")
        repeat = await store.admit_ingress(
            redelivery, redelivery.source_native_ref, "live"
        )
        assert repeat.created is False
        assert repeat.event_id == body_a.event_id

        # A distinct body at the same instant is a distinct event.
        body_b = edit_for("Body B")
        assert body_b.event_id != body_a.event_id
        second = await store.admit_ingress(body_b, body_b.source_native_ref, "live")
        assert second.created is True

        # The original native triple still resolves uniquely to the message:
        # a fresh event id and ref row carrying the same triple collapses
        # onto the message alone, so the collapse can only come from
        # native-identity lookup, not event-id or ref-row deduplication.
        triple_probe = replace_event(
            message,
            event_id=f"{message.event_id}:triple-probe",
        )
        triple_ref = NativeMessageRef(
            id=f"nref-triple-{uuid.uuid4()}",
            event_id=triple_probe.event_id,
            adapter=ref.adapter,
            native_channel_id=ref.native_channel_id,
            native_message_id=ref.native_message_id,
            native_thread_id=ref.native_thread_id,
            native_relation_id=None,
            direction="inbound",
        )
        again = await store.admit_ingress(triple_probe, triple_ref, "live")
        assert again.created is False
        assert again.event_id == message.event_id
    finally:
        await store.close()

    store = SQLiteStorage(db_path)
    await store.initialize()
    try:
        reopened_b = edit_for("Body B")
        redelivered = await store.admit_ingress(
            reopened_b, reopened_b.source_native_ref, "live"
        )
        assert redelivered.created is False
        assert redelivered.event_id == body_b.event_id
    finally:
        await store.close()

    # A pre-change decoder wrote timestamp-only ids; seed one such row in
    # its own store, as a deployment upgraded mid-flight would carry.
    legacy_db = str(tmp_path / "edit-legacy.db")
    legacy = replace_event(
        body_a,
        event_id=f"discord:discord_bridge:11:51:edit:{instant.isoformat()}",
    )
    store = SQLiteStorage(legacy_db)
    await store.initialize()
    try:
        seeded = await store.admit_ingress(legacy, None, "live")
        assert seeded.created is True
        assert seeded.event_id == legacy.event_id
    finally:
        await store.close()

    # Reopening on the current decoder, the same raw update admits once
    # more under its new identity, its repeat dedupes, and neither stored
    # ID changes.
    store = SQLiteStorage(legacy_db)
    await store.initialize()
    try:
        upgraded_a = edit_for("Body A")
        migrated = await store.admit_ingress(
            upgraded_a, upgraded_a.source_native_ref, "live"
        )
        assert migrated.created is True
        assert migrated.event_id == body_a.event_id
        assert migrated.event_id != legacy.event_id

        migrated_redelivery = edit_for("Body A")
        migrated_repeat = await store.admit_ingress(
            migrated_redelivery, migrated_redelivery.source_native_ref, "live"
        )
        assert migrated_repeat.created is False
        assert migrated_repeat.event_id == body_a.event_id

        legacy_repeat = await store.admit_ingress(legacy, None, "live")
        assert legacy_repeat.created is False
        assert legacy_repeat.event_id == legacy.event_id
    finally:
        await store.close()


async def test_fake_produced_id_round_trips_as_a_native_reply_target():
    fake = FakeDiscordAdapter("discord_bridge")
    await fake.start(context())
    try:
        seeded = await fake.deliver(
            RenderingResult(
                "source", "discord_bridge", SAMPLE_CHANNEL, {"text": "seed"}
            )
        )
        produced = seeded.native_message_id
        event = fake.make_event(
            text="hello", event_kind="message.text", reply_to_native_id=produced
        )
        assert event.relations[0].target_native_ref == NativeRef(
            "discord_bridge", SAMPLE_CHANNEL, produced
        )
        renderer = DiscordRenderer(
            configs={
                "discord_bridge": DiscordConfig(
                    "discord_bridge", (SAMPLE_CHANNEL,), relay_prefix=""
                )
            }
        )
        result = await renderer.render(
            event,
            RenderingContext(
                target_adapter="discord_bridge",
                target_platform="discord",
                target_channel=SAMPLE_CHANNEL,
                delivery_strategy="direct",
            ),
        )
        assert result.payload["reply"] == produced
        assert "replying to" not in result.payload["text"]
        replayed = await fake.deliver(result)
        assert replayed.native_message_id.isascii()
        assert replayed.native_message_id.isdigit()
    finally:
        await fake.stop()


async def test_a_new_fake_instance_continues_its_adapter_id_namespace():
    first = FakeDiscordAdapter("discord_bridge")
    await first.start(context())
    try:
        first_event = first.make_event(text="hello", event_kind="message.text")
    finally:
        await first.stop()

    second = FakeDiscordAdapter("discord_bridge")
    await second.start(context())
    try:
        second_event = second.make_event(text="hello", event_kind="message.text")
        handoff = await second.deliver(
            RenderingResult(
                "source", "discord_bridge", SAMPLE_CHANNEL, {"text": "hello"}
            )
        )
    finally:
        await second.stop()

    # The shared module-scope allocator keys ids by adapter id, so a second
    # instance continues that adapter's namespace instead of restarting it:
    # canonical event ids, native references, and delivery ids minted by two
    # instances of one adapter never collide and stay usable reply targets.
    assert second_event.event_id != first_event.event_id
    assert (
        second_event.source_native_ref.native_message_id
        != first_event.source_native_ref.native_message_id
    )
    assert handoff.native_message_id not in {
        first_event.source_native_ref.native_message_id,
        second_event.source_native_ref.native_message_id,
    }
    assert handoff.native_message_id.isdigit()
    assert int(handoff.native_message_id) > 0


async def test_fake_send_typing_mirrors_real_lifecycle_guards():
    from medre.core.contracts import AdapterSendError
    from medre.core.contracts.typing import TypingTarget, TypingUpdate

    fake = FakeDiscordAdapter("discord_bridge")
    with pytest.raises(AdapterSendError, match="unavailable"):
        await fake.send_typing(
            TypingUpdate(TypingTarget("discord_bridge", SAMPLE_CHANNEL), 10)
        )
    await fake.start(context())
    try:
        update = TypingUpdate(TypingTarget("discord_bridge", SAMPLE_CHANNEL), 10)
        await fake.send_typing(update)
        assert fake.last_typing is update
        assert fake.last_typing.typing is True
        with pytest.raises(AdapterSendError, match="unavailable"):
            await fake.send_typing(
                TypingUpdate(TypingTarget("other_bridge", SAMPLE_CHANNEL), 10)
            )
        # A pulse in a channel outside the allowlist refuses like the real
        # adapter's typing gate.
        with pytest.raises(AdapterPermanentError, match="typing channel"):
            await fake.send_typing(
                TypingUpdate(TypingTarget("discord_bridge", "999"), 10)
            )
    finally:
        await fake.stop()


async def test_fake_send_typing_ignores_clears_like_the_real_adapter():
    from medre.core.contracts.typing import TypingTarget, TypingUpdate

    # The real adapter satisfies a clear before any native call; the fake
    # must record nothing for it, matching the telegram fake's semantics.
    fake = FakeDiscordAdapter("discord_bridge")
    await fake.start(context())
    try:
        # A clear in a channel outside the allowlist refuses before the
        # clear branch, like the real adapter.
        with pytest.raises(AdapterPermanentError, match="typing channel"):
            await fake.send_typing(
                TypingUpdate(TypingTarget("discord_bridge", "999"), 0)
            )
        clear = TypingUpdate(TypingTarget("discord_bridge", SAMPLE_CHANNEL), 0)
        await fake.send_typing(clear)
        assert fake.last_typing is None
        pulse = TypingUpdate(TypingTarget("discord_bridge", SAMPLE_CHANNEL), 10)
        await fake.send_typing(pulse)
        assert fake.last_typing is pulse
        assert fake.last_typing.typing is True
        # A second allowed clear after the pulse records nothing: the no-op
        # keeps the recorded pulse instead of assigning None over it.
        await fake.send_typing(clear)
        assert fake.last_typing is pulse
    finally:
        await fake.stop()


async def test_fake_delivers_the_native_reaction_payload_and_pins_the_flip():
    assert CAPABILITIES.reactions == "native"
    fake = FakeDiscordAdapter("discord_bridge")
    await fake.start(context())
    try:
        handoff = await fake.deliver(
            RenderingResult(
                "source",
                "discord_bridge",
                SAMPLE_CHANNEL,
                {"reaction": "\U0001f44d", "reaction_target": "18446744073709551615"},
            )
        )
        # The reaction attaches to its target in place: it reports no native
        # message identity of its own.
        assert handoff.native_message_id is None
        assert handoff.native_channel_id == SAMPLE_CHANNEL
        assert handoff.confirmation_level == "remote_service"
        # Keycap Unicode emoji are valid Discord reaction tokens; non-emoji
        # script text and bare ASCII modifier symbols are not. Skin-tone and
        # hair modifiers keep their emoji sequences valid.
        keycap = await fake.deliver(
            RenderingResult(
                "source",
                "discord_bridge",
                SAMPLE_CHANNEL,
                {
                    "reaction": "1\ufe0f\u20e3",
                    "reaction_target": "18446744073709551615",
                },
            )
        )
        assert keycap.native_message_id is None
        skin = await fake.deliver(
            RenderingResult(
                "source",
                "discord_bridge",
                SAMPLE_CHANNEL,
                {
                    "reaction": "\U0001f44d\U0001f3fd",
                    "reaction_target": "18446744073709551615",
                },
            )
        )
        assert skin.native_message_id is None
        hair = await fake.deliver(
            RenderingResult(
                "source",
                "discord_bridge",
                SAMPLE_CHANNEL,
                {
                    "reaction": "\U0001f9b0",
                    "reaction_target": "18446744073709551615",
                },
            )
        )
        assert hair.native_message_id is None
        # One regional-indicator pair is one flag emoji and delivers as
        # one reaction; a third indicator would be a second emoji.
        flag = await fake.deliver(
            RenderingResult(
                "source",
                "discord_bridge",
                SAMPLE_CHANNEL,
                {
                    "reaction": "\U0001f1fa\U0001f1f8",
                    "reaction_target": "18446744073709551615",
                },
            )
        )
        assert flag.native_message_id is None
        # One complete emoji tag sequence is one subdivision flag.
        england = await fake.deliver(
            RenderingResult(
                "source",
                "discord_bridge",
                SAMPLE_CHANNEL,
                {
                    "reaction": (
                        "\U0001f3f4\U000e0067\U000e0062\U000e0065\U000e006e"
                        "\U000e0067\U000e007f"
                    ),
                    "reaction_target": "18446744073709551615",
                },
            )
        )
        assert england.native_message_id is None
        # An unclosed tag run is not an emoji and never reaches the wire.
        with pytest.raises(AdapterPermanentError):
            await fake.deliver(
                RenderingResult(
                    "source",
                    "discord_bridge",
                    SAMPLE_CHANNEL,
                    {
                        "reaction": "\U0001f3f4\U000e0067\U000e0062",
                        "reaction_target": "18446744073709551615",
                    },
                )
            )
        # Bases outside the symbol categories are emoji only in their
        # fully-qualified VS16 form; the bare text symbols stay invalid.
        for key in ("\u2194\ufe0f", "\u203c\ufe0f", "\u2049\ufe0f", "\u2139\ufe0f"):
            qualified = await fake.deliver(
                RenderingResult(
                    "source",
                    "discord_bridge",
                    SAMPLE_CHANNEL,
                    {"reaction": key, "reaction_target": "18446744073709551615"},
                )
            )
            assert qualified.native_message_id is None
        for payload in (
            {"reaction": "\u2194", "reaction_target": "5"},
            {"reaction": "\u2139", "reaction_target": "5"},
            {"reaction": "1\ufe0f", "reaction_target": "5"},
            {"reaction": "+1", "reaction_target": "5"},
            {"reaction": "你好", "reaction_target": "5"},
            {"reaction": "^", "reaction_target": "5"},
            {"reaction": "`", "reaction_target": "5"},
            {"reaction": "´", "reaction_target": "5"},
            {"reaction": "\U0001f44d", "reaction_target": "5", "text": "hi"},
            {"reaction": "\U0001f44d"},
            {"reaction_target": "5"},
            {"text": "hi", "reaction_target": "5"},
            {"reaction": "\U0001f44d", "reaction_target": "not-a-snowflake"},
            {
                "reaction": "\U0001f44d",
                "reaction_target": "5",
                "reply": "5",
                "reply_must_exist": False,
                "mentions_reply": False,
            },
            {
                "reaction": "\U0001f44d",
                "reaction_target": "5",
                "reply_must_exist": False,
            },
            {"reaction": "\U0001f44d", "reaction_target": "5", "bogus": 1},
        ):
            with pytest.raises(AdapterPermanentError):
                await fake.deliver(
                    RenderingResult("source", "discord_bridge", SAMPLE_CHANNEL, payload)
                )
    finally:
        await fake.stop()


async def test_fake_delivers_mutation_payloads_and_pins_the_flip():
    assert CAPABILITIES.edits == "native"
    assert CAPABILITIES.deletes == "native"
    fake = FakeDiscordAdapter("discord_bridge")
    await fake.start(context())
    try:
        edited = await fake.deliver(
            RenderingResult(
                "source",
                "discord_bridge",
                SAMPLE_CHANNEL,
                {"text": "Replacement body", "edit": "18446744073709551615"},
            )
        )
        # An edit replaces its target in place: it reports no new native
        # message identity.
        assert edited.native_message_id is None
        assert edited.native_channel_id == SAMPLE_CHANNEL
        deleted = await fake.deliver(
            RenderingResult(
                "source",
                "discord_bridge",
                SAMPLE_CHANNEL,
                {"delete": "18446744073709551615"},
            )
        )
        assert deleted.native_message_id is None
        for payload in (
            {"text": "b", "edit": "not-a-snowflake"},
            {"edit": "5"},
            {"text": "   ", "edit": "5"},
            {"edit": "5", "delete": "5"},
            {"edit": "5", "reaction_target": "6"},
            {"text": "b", "edit": "5", "mentions_reply": False},
            {"delete": "5", "reply_must_exist": False},
            {"delete": "18446744073709551615", "text": "carry-on prose"},
            {"edit": "5", "reaction": "\U0001f44d", "reaction_target": "5"},
            {"delete": ""},
        ):
            with pytest.raises(AdapterPermanentError):
                await fake.deliver(
                    RenderingResult("source", "discord_bridge", SAMPLE_CHANNEL, payload)
                )
    finally:
        await fake.stop()
