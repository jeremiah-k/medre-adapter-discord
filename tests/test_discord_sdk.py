import asyncio
import logging
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from medre.core.contracts import AdapterContext, AdapterPermanentError
from medre.core.ingress.types import AdmissionResult
from medre.core.rendering.renderer import RenderingResult

from medre.adapters.discord.adapter import DiscordAdapter
from medre.adapters.discord.config import DiscordConfig

pytestmark = pytest.mark.sdk


@pytest.fixture
def gateway(monkeypatch):
    import hikari

    class Gateway:
        is_alive = False

        def __init__(self, token, **kwargs):
            self.options = kwargs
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
            self.start_error = None

        def subscribe(self, event_type, listener):
            self.listeners[event_type] = listener

        async def start(self, *, check_for_updates):
            self.is_alive = True
            if self.start_error:
                raise self.start_error
            await self.listeners[hikari.StartedEvent](None)

        async def close(self):
            self.is_alive = False

        async def join(self):
            await asyncio.Event().wait()

    bot = Gateway("placeholder")
    options = {}

    def make_bot(_token, **kwargs):
        options.update(kwargs)
        return bot

    monkeypatch.setattr(hikari, "GatewayBot", make_bot)
    return bot, options


def context():
    async def admit(event, provenance, *, attachment=None):
        return AdmissionResult(event.event_id, True, provenance, "pending")

    return AdapterContext(
        adapter_id="discord_bridge",
        publish_inbound=AsyncMock(),
        logger=logging.getLogger(__name__),
        clock=lambda: datetime.now(UTC),
        shutdown_event=asyncio.Event(),
        admit_inbound=AsyncMock(side_effect=admit),
    )


def incoming(channel="11", *, bot=False, webhook=False):
    return SimpleNamespace(
        channel_id=int(channel),
        message_id=51,
        is_bot=bot,
        is_webhook=webhook,
        content="Example text",
        guild_id=42,
        message=SimpleNamespace(timestamp=datetime.now(UTC), member=None),
        author=SimpleNamespace(id=73, display_name="Example sender"),
    )


async def test_gateway_filter_readiness_and_rest_handoff(gateway):
    import hikari

    bot, options = gateway
    ctx = context()
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "example-secret"))
    await adapter.start(ctx)
    try:
        assert (
            options["intents"]
            == hikari.Intents.MESSAGE_CONTENT | hikari.Intents.GUILD_MESSAGES
        )
        assert options["max_retries"] == 1
        assert (await adapter.health_check()).health == "healthy"
        listen = bot.listeners[hikari.GuildMessageCreateEvent]
        for rejected in (incoming("12"), incoming(bot=True), incoming(webhook=True)):
            await listen(rejected)
        await listen(incoming())
        async with asyncio.timeout(1):
            await adapter._queue.join()
        ctx.admit_inbound.assert_awaited_once()
        event = ctx.admit_inbound.await_args.args[0]
        assert event.source_native_ref.native_message_id == "51"
        assert event.source_channel_id == "11"

        result = RenderingResult(
            "source", "discord_bridge", "11", {"text": "@everyone"}
        )
        handoff = await adapter.deliver(result)
        assert handoff.native_message_id == "1234"
        assert handoff.confirmation_level == "remote_service"
        await adapter.deliver(result)
        first, second = bot.rest.create_message.await_args_list
        assert first == second
        assert first.args == (11, "@everyone")
        assert first.kwargs == {
            "mentions_everyone": False,
            "mentions_reply": False,
            "user_mentions": False,
            "role_mentions": False,
            "nonce": first.kwargs["nonce"],
        }
        assert len(first.kwargs["nonce"]) == 25

        with pytest.raises(AdapterPermanentError, match="allowed channel"):
            await adapter.deliver(
                RenderingResult("source", "discord_bridge", "12", {"text": "x"})
            )
        bot.rest.create_message.side_effect = TimeoutError("example-secret")
        with pytest.raises(
            AdapterPermanentError, match="acceptance is unknown"
        ) as error:
            await adapter.deliver(result)
        assert "example-secret" not in str(error.value)
        assert error.value.__suppress_context__
        bot.shards[0].is_connected = False
        assert (await adapter.health_check()).health == "degraded"
    finally:
        await adapter.stop()
    assert not bot.is_alive
    assert (await adapter.health_check()).health == "unknown"


async def test_privileged_intent_rejection_is_actionable_and_closes_gateway(gateway):
    import hikari

    bot, _ = gateway
    bot.start_error = hikari.GatewayServerClosedConnectionError(
        reason="example-secret", code=4014, can_reconnect=False
    )
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "example-secret"))
    with pytest.raises(
        RuntimeError, match="enable it in the Developer Portal"
    ) as error:
        await adapter.start(context())
    assert "example-secret" not in str(error.value)
    assert not bot.is_alive


async def test_hikari_serializes_enforced_nonce_and_suppressed_mentions(monkeypatch):
    from base64 import b64encode

    import hikari

    from medre.adapters.discord.session import DiscordSession

    bot_id = b64encode(b"123456789012345678").decode()
    config = DiscordConfig("discord_bridge", ("11",), f"{bot_id}.fixture.fixture")
    session = DiscordSession(config, lambda *_: None, logging.getLogger(__name__))
    request = AsyncMock(return_value={"id": "21"})

    def make_message(*_):
        return SimpleNamespace(id=21)

    rest = session.bot.rest
    monkeypatch.setattr(type(rest), "_request", request)
    monkeypatch.setattr(
        hikari.impl.EntityFactoryImpl, "deserialize_message", make_message
    )
    nonce = "example-nonce"
    await rest.create_message(
        11,
        "@everyone",
        mentions_everyone=False,
        mentions_reply=False,
        user_mentions=False,
        role_mentions=False,
        nonce=nonce,
    )

    body = dict(request.await_args.kwargs["json"])
    assert body["nonce"] == nonce
    assert body["enforce_nonce"] is True
    assert body["allowed_mentions"] == {"parse": []}
