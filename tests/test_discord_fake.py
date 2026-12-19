"""Fake/default parity for the shared Discord capability declaration.

The real adapter and the network-free fake share one ``CAPABILITIES``
object, so the ``replies="native"`` declaration flips together with the
implemented send/ingest contract. The fake validates the renderer's native
reply payload through the real adapter gate and emits decimal snowflake IDs
that round-trip as reply targets without SDK or network.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest
from medre.core.contracts import AdapterContext, AdapterPermanentError
from medre.core.events.canonical import NativeRef
from medre.core.rendering.renderer import RenderingContext, RenderingResult

from medre.adapters.discord.adapter import DiscordAdapter
from medre.adapters.discord.config import SAMPLE_CHANNEL, DiscordConfig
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
    assert CAPABILITIES.edits == "unsupported"
    assert CAPABILITIES.deletes == "unsupported"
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
        # script text is not.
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
        for payload in (
            {"reaction": "+1", "reaction_target": "5"},
            {"reaction": "你好", "reaction_target": "5"},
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
