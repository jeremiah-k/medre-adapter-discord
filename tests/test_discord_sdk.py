import asyncio
import hashlib
import logging
import traceback
from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from medre.core.contracts import AdapterContext, AdapterPermanentError
from medre.core.events.canonical import NativeRef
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
                trigger_typing=AsyncMock(),
                add_reaction=AsyncMock(),
                edit_message=AsyncMock(
                    return_value=SimpleNamespace(id=18446744073709551615, channel_id=11)
                ),
                delete_message=AsyncMock(),
            )
            self.start_error = None

        def subscribe(self, event_type, listener):
            self.listeners[event_type] = listener

        async def start(self, *, check_for_updates):
            self.is_alive = True
            if self.start_error:
                raise self.start_error
            await self.listeners[hikari.StartedEvent](None)

        def get_me(self):
            return SimpleNamespace(id=99)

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


def reference(type, message_id=50, channel_id=11):
    return SimpleNamespace(type=type, id=message_id, channel_id=channel_id)


def incoming(channel="11", *, bot=False, webhook=False, reply=None, referenced=None):
    return SimpleNamespace(
        channel_id=int(channel),
        message_id=51,
        is_bot=bot,
        is_webhook=webhook,
        content="Example text",
        guild_id=42,
        message=SimpleNamespace(
            timestamp=datetime.now(UTC),
            member=None,
            message_reference=reply,
            referenced_message=referenced,
        ),
        author=SimpleNamespace(id=73, display_name="Example sender"),
    )


async def test_gateway_filter_readiness_and_rest_handoff(gateway):
    import hikari

    bot, options = gateway
    ctx = context()
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "example-secret"))
    await adapter.start(ctx)
    try:
        assert options["intents"] == (
            hikari.Intents.MESSAGE_CONTENT
            | hikari.Intents.GUILD_MESSAGES
            | hikari.Intents.GUILD_MESSAGE_REACTIONS
            | hikari.Intents.GUILD_MESSAGE_TYPING
        )
        assert options["max_retries"] == 0
        assert (await adapter.health_check()).health == "healthy"
        assert adapter.startup_info()["bot_id"] == "99"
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
        assert "example-secret" not in "".join(traceback.format_exception(error.value))
        bot.shards[0].is_connected = False
        assert (await adapter.health_check()).health == "degraded"
    finally:
        await adapter.stop()
    assert not bot.is_alive
    assert (await adapter.health_check()).health == "unknown"


async def test_reply_payload_reaches_rest_and_preserves_nonce(gateway):
    bot, _ = gateway
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(context())
    try:
        result = RenderingResult(
            "source",
            "discord_bridge",
            "11",
            {
                "text": "hello",
                "reply": "18446744073709551615",
                "reply_must_exist": False,
                "mentions_reply": False,
            },
        )
        await adapter.deliver(result)
        await adapter.deliver(result)
        first, second = bot.rest.create_message.await_args_list
        assert first == second
        assert first.args == (11, "hello")
        assert first.kwargs["reply"] == 18446744073709551615
        assert first.kwargs["reply_must_exist"] is False
        assert first.kwargs["mentions_reply"] is False
        assert first.kwargs["nonce"] == second.kwargs["nonce"]
    finally:
        await adapter.stop()


async def test_changed_reply_target_gets_a_fresh_nonce(gateway):
    bot, _ = gateway
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(context())
    try:
        result = RenderingResult(
            "source",
            "discord_bridge",
            "11",
            {
                "text": "hello",
                "reply": "18446744073709551615",
                "reply_must_exist": False,
                "mentions_reply": False,
            },
        )
        await adapter.deliver(result)
        await adapter.deliver(result)
        retargeted = RenderingResult(
            "source",
            "discord_bridge",
            "11",
            {**result.payload, "reply": "18446744073709551614"},
        )
        await adapter.deliver(retargeted)
        first, second, third = bot.rest.create_message.await_args_list
        # An identical retry keeps the plan's nonce; hikari enforces nonce
        # deduplication, so a replay that resolves a different reply target
        # under the same event id and plan must mint a fresh nonce instead.
        assert first.kwargs["nonce"] == second.kwargs["nonce"]
        assert third.kwargs["nonce"] != first.kwargs["nonce"]
        assert third.kwargs["reply"] == 18446744073709551614
    finally:
        await adapter.stop()


@pytest.mark.parametrize(
    "reply",
    ["", "0", "-5", " 12", "12x", "1e3", "001", True, 123, "18446744073709551616"],
)
async def test_malformed_reply_target_is_refused(gateway, reply):
    bot, _ = gateway
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(context())
    try:
        result = RenderingResult(
            "source", "discord_bridge", "11", {"text": "hello", "reply": reply}
        )
        with pytest.raises(AdapterPermanentError, match="reply"):
            await adapter.deliver(result)
        bot.rest.create_message.assert_not_awaited()
    finally:
        await adapter.stop()


@pytest.mark.parametrize(
    "payload",
    [
        {"text": "hello", "reply": "12", "reply_must_exist": "yes"},
        {"text": "hello", "reply": "12", "mentions_reply": 1},
    ],
)
async def test_non_boolean_reply_flags_are_refused(gateway, payload):
    bot, _ = gateway
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(context())
    try:
        with pytest.raises(AdapterPermanentError, match="boolean"):
            await adapter.deliver(
                RenderingResult("source", "discord_bridge", "11", payload)
            )
        bot.rest.create_message.assert_not_awaited()
    finally:
        await adapter.stop()


@pytest.mark.parametrize(
    "payload, match",
    [
        (
            {"text": "hello", "reply": "12", "reply_must_exist": False},
            "requires",
        ),
        (
            {"text": "hello", "reply_must_exist": False, "mentions_reply": False},
            "requires",
        ),
        (
            {
                "text": "hello",
                "reply": "12",
                "reply_must_exist": False,
                "mentions_reply": True,
            },
            "false",
        ),
        ({"text": "hello", "bogus": True}, "unexpected"),
    ],
)
async def test_malformed_reply_payload_shapes_are_refused(gateway, payload, match):
    bot, _ = gateway
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(context())
    try:
        with pytest.raises(AdapterPermanentError, match=match):
            await adapter.deliver(
                RenderingResult("source", "discord_bridge", "11", payload)
            )
        bot.rest.create_message.assert_not_awaited()
    finally:
        await adapter.stop()


async def test_inbound_reply_reference_maps_typed_relation(gateway):
    import hikari
    from hikari.messages import MessageReferenceType

    bot, _ = gateway
    ctx = context()
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(ctx)
    try:
        listen = bot.listeners[hikari.GuildMessageCreateEvent]
        await listen(incoming(reply=reference(MessageReferenceType.DEFAULT, 50, 12)))
        async with asyncio.timeout(1):
            await adapter._queue.join()
        event = ctx.admit_inbound.await_args.args[0]
        assert event.event_id == "discord:discord_bridge:11:51"
        assert len(event.relations) == 1
        relation = event.relations[0]
        assert relation.relation_type == "reply"
        assert relation.target_event_id is None
        assert relation.target_fact is None
        assert relation.target_native_ref == NativeRef("discord_bridge", "12", "50")

        await listen(incoming())  # no reference: zero relations
        async with asyncio.timeout(1):
            await adapter._queue.join()
        assert ctx.admit_inbound.await_args.args[0].relations == ()

        # A DEFAULT reference without a target message ID is relationless.
        await listen(incoming(reply=reference(MessageReferenceType.DEFAULT, None, 12)))
        async with asyncio.timeout(1):
            await adapter._queue.join()
        assert ctx.admit_inbound.await_args.args[0].relations == ()
    finally:
        await adapter.stop()


async def test_inbound_referenced_message_maps_when_reference_is_absent(gateway):
    import hikari
    from hikari.messages import MessageReferenceType

    bot, _ = gateway
    ctx = context()
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(ctx)
    try:
        listen = bot.listeners[hikari.GuildMessageCreateEvent]
        referenced = SimpleNamespace(id=49, channel_id=11)
        await listen(incoming(referenced=referenced))
        async with asyncio.timeout(1):
            await adapter._queue.join()
        relation = ctx.admit_inbound.await_args.args[0].relations[0]
        assert relation.target_native_ref == NativeRef("discord_bridge", "11", "49")

        forward = SimpleNamespace(
            type=MessageReferenceType.FORWARD, id=50, channel_id=11
        )
        await listen(incoming(reply=forward))
        async with asyncio.timeout(1):
            await adapter._queue.join()
        assert ctx.admit_inbound.await_args.args[0].relations == ()
    finally:
        await adapter.stop()


async def test_shutdown_drains_ingress_that_was_temporarily_deferred(gateway):
    import hikari
    from medre.core.ingress.types import DurableIngressDeferredError

    bot, _ = gateway
    ctx = context()
    admitted = []

    async def admit(event, provenance, *, attachment=None):
        if not admitted:
            admitted.append("deferred")
            raise DurableIngressDeferredError(event.event_id, ("capacity",))
        admitted.append(event.source_native_ref.native_message_id)
        return AdmissionResult(event.event_id, True, provenance, "pending")

    ctx.admit_inbound.side_effect = admit
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "fixture"))
    await adapter.start(ctx)
    listen = bot.listeners[hikari.GuildMessageCreateEvent]
    await listen(incoming())
    next_message = incoming()
    next_message.message_id = 52
    await listen(next_message)
    await adapter.stop()
    assert admitted == ["deferred", "51", "52"]
    assert adapter.diagnostics()["dropped_ingress"] == 0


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


async def test_gateway_resume_and_rest_retry_over_loopback(monkeypatch):
    import json
    import sys
    import zlib
    from base64 import b64encode
    from importlib import import_module

    import hikari
    from aiohttp import web

    bot_id = "123456789012345678"
    token = f"{b64encode(bot_id.encode()).decode()}.fixture.fixture"
    handshakes = []
    sends = []
    start_messages = asyncio.Event()
    trigger_resume = asyncio.Event()
    admitted = asyncio.Queue()

    def user(user_id, *, bot=False):
        return {
            "id": user_id,
            "username": "fixture",
            "discriminator": "0",
            "avatar": None,
            "bot": bot,
            "mfa_enabled": False,
            "flags": 0,
        }

    def message(message_id, channel="11", *, bot=False):
        return {
            "id": message_id,
            "channel_id": channel,
            "guild_id": "4",
            "author": user(bot_id if bot else "7", bot=bot),
            "content": "Fixture",
            "timestamp": datetime.now(UTC).isoformat(),
            "edited_timestamp": None,
            "tts": False,
            "pinned": False,
            "type": 0,
            "flags": 0,
            "attachments": [],
            "embeds": [],
            "mention_everyone": False,
        }

    async def gateway_settings(request):
        host = request.host
        return web.json_response(
            {
                "url": f"ws://{host}/gateway",
                "shards": 1,
                "session_start_limit": {
                    "total": 10,
                    "remaining": 10,
                    "reset_after": 1000,
                    "max_concurrency": 1,
                },
            }
        )

    async def fetch_channel(request):
        assert request.match_info["channel"] == "11"
        return web.json_response(
            {
                "id": "11",
                "type": 0,
                "guild_id": "4",
                "name": "fixture",
                "permission_overwrites": [],
                "topic": None,
                "position": 0,
            }
        )

    async def create_message(request):
        assert request.match_info["channel"] == "11"
        assert request.headers["Authorization"] == f"Bot {token}"
        sends.append(await request.json())
        if len(sends) in (1, 4):
            return web.json_response({"message": "Retry fixture"}, status=503)
        if len(sends) in (3, 5):
            return web.json_response(
                {"message": "Fixture rate limit", "retry_after": 30}, status=429
            )
        return web.json_response(message("91", bot=True))

    def encode_for(compression):
        if compression == "zlib-stream":
            compressor = zlib.compressobj()

            def deflate(raw):
                return compressor.compress(raw) + compressor.flush(zlib.Z_SYNC_FLUSH)

            return deflate
        assert compression == "zstd-stream"
        module_name = (
            "compression.zstd" if sys.version_info >= (3, 14) else "backports.zstd"
        )
        compressor = import_module(module_name).ZstdCompressor()
        return lambda raw: compressor.compress(raw, compressor.FLUSH_BLOCK)

    async def websocket(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        encode = encode_for(request.query["compress"])

        async def push(payload):
            await ws.send_bytes(encode(json.dumps(payload).encode()))

        async def dispatch(event, seq, data):
            await push({"op": 0, "t": event, "s": seq, "d": data})

        await push({"op": 10, "d": {"heartbeat_interval": 30_000}})
        while True:
            frame = await ws.receive()
            hello = json.loads(frame.data)
            if hello["op"] != 1:
                break
            await push({"op": 11, "d": None})
        handshakes.append(hello)
        if len(handshakes) == 1:
            await dispatch(
                "READY",
                1,
                {
                    "v": 10,
                    "resume_gateway_url": f"ws://{request.host}/gateway",
                    "session_id": "fixture-session",
                    "user": user(bot_id, bot=True),
                    "guilds": [],
                    "application": {"id": bot_id, "flags": 0},
                },
            )
            await start_messages.wait()
            await dispatch("MESSAGE_CREATE", 2, message("31", "12"))
            await dispatch("MESSAGE_CREATE", 3, message("32"))
            await trigger_resume.wait()
            await push({"op": 7, "d": None})
        else:
            await dispatch("RESUMED", 4, {})
            await dispatch("MESSAGE_CREATE", 5, message("33"))
        async for frame in ws:
            if json.loads(frame.data)["op"] == 1:
                await push({"op": 11, "d": None})
        return ws

    async def admit(event, provenance, *, attachment=None):
        admitted.put_nowait(event.source_native_ref.native_message_id)
        return AdmissionResult(event.event_id, True, provenance, "pending")

    server = web.Application()
    server.router.add_get("/gateway/bot", gateway_settings)
    server.router.add_get("/channels/{channel}", fetch_channel)
    server.router.add_post("/channels/{channel}/messages", create_message)
    server.router.add_get("/gateway", websocket)
    runner = web.AppRunner(server, shutdown_timeout=1)
    await runner.setup()
    try:
        await web.TCPSite(runner, "127.0.0.1", 0).start()
        port = runner.addresses[0][1]
        gateway_bot = hikari.GatewayBot

        def loopback_gateway(token, **kwargs):
            return gateway_bot(token, rest_url=f"http://127.0.0.1:{port}", **kwargs)

        monkeypatch.setattr(hikari, "GatewayBot", loopback_gateway)
        ctx = context()
        ctx.admit_inbound.side_effect = admit
        adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), token))
        await adapter.start(ctx)
        try:
            start_messages.set()
            async with asyncio.timeout(5):
                assert await admitted.get() == "32"
                trigger_resume.set()
                assert await admitted.get() == "33"
            assert [record["op"] for record in handshakes] == [2, 6]
            assert handshakes[0]["d"]["intents"] == int(
                hikari.Intents.GUILD_MESSAGES
                | hikari.Intents.MESSAGE_CONTENT
                | hikari.Intents.GUILD_MESSAGE_REACTIONS
                | hikari.Intents.GUILD_MESSAGE_TYPING
            )
            assert handshakes[1]["d"]["session_id"] == "fixture-session"
            assert handshakes[1]["d"]["seq"] == 3
            result = RenderingResult(
                "source", "discord_bridge", "11", {"text": "@everyone"}
            )
            confirmed = await adapter.deliver(result)
            assert confirmed.native_message_id == "91"
            assert len(sends) == 2
            assert sends[0] == sends[1]
            assert sends[0]["allowed_mentions"] == {"parse": []}
            assert sends[0]["enforce_nonce"] is True
            from medre.core.contracts import AdapterSendError

            for event_id, transient in (("fresh-limit", True), ("retry-limit", False)):
                request = RenderingResult(
                    event_id, "discord_bridge", "11", {"text": "Rate limit"}
                )
                with pytest.raises(AdapterSendError) as error:
                    await adapter.deliver(request)
                assert error.value.transient is transient
                assert error.value.retry_after_seconds == 30
            assert len(sends) == 5
            assert sends[3] == sends[4]

            reply_result = RenderingResult(
                "source",
                "discord_bridge",
                "11",
                {
                    "text": "Replying",
                    "reply": "18446744073709551615",
                    "reply_must_exist": False,
                    "mentions_reply": False,
                },
            )
            confirmed_reply = await adapter.deliver(reply_result)
            await adapter.deliver(reply_result)
            assert confirmed_reply.native_message_id == "91"
            assert len(sends) == 7
            assert sends[5] == sends[6]
            # reply_must_exist=False maps to fail_if_not_exists=false, so a
            # vanished target degrades to a plain message on the wire.
            assert sends[5]["message_reference"] == {
                "message_id": "18446744073709551615",
                "fail_if_not_exists": False,
            }
            # mentions_reply=False omits replied_user; Discord's documented
            # default for replies is no author mention.
            assert sends[5]["allowed_mentions"] == {"parse": []}
            assert sends[5]["enforce_nonce"] is True
            assert sends[5]["nonce"] == sends[6]["nonce"]
        finally:
            trigger_resume.set()
            await adapter.stop()
    finally:
        start_messages.set()
        trigger_resume.set()
        await runner.cleanup()


async def test_cancelled_stop_retires_consumer_and_gateway(gateway, monkeypatch):
    import hikari

    bot, _ = gateway
    entered = asyncio.Event()

    async def blocked(*args, **kwargs):
        entered.set()
        await asyncio.Event().wait()

    ctx = context()
    ctx.admit_inbound.side_effect = blocked
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(ctx)
    consumer = adapter._ingress
    try:
        await bot.listeners[hikari.GuildMessageCreateEvent](incoming())
        await asyncio.wait_for(entered.wait(), 1)
        draining = asyncio.Event()
        original_join = adapter._queue.join

        async def join():
            draining.set()
            await original_join()

        monkeypatch.setattr(adapter._queue, "join", join)
        stopping = asyncio.create_task(adapter.stop())
        await asyncio.wait_for(draining.wait(), 1)
        stopping.cancel()
        with pytest.raises(asyncio.CancelledError):
            await stopping
        assert consumer.done()
        assert adapter._ingress is None
        assert adapter._session is None
        assert not bot.is_alive
    finally:
        await adapter.stop()


async def test_cancelled_gate_wait_keeps_an_edit_retryable(gateway):
    """A cancelled edit that never reached the session stays reclaimable.

    Core reclaims an attempt whose delivery task dies without feedback, so
    a cancellation while the edit waits for its target gate — before any
    REST call exists — must not seal an unknown-acceptance verdict over a
    submission that never left.
    """
    from medre.core.events.delivery import DeliveryAttemptProvenance

    bot, _ = gateway
    ctx = context()
    ctx.report_delivery_feedback = AsyncMock(return_value="committed")
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(ctx)
    entered = asyncio.Event()
    release = asyncio.Event()

    async def stalled(*args, **kwargs):
        entered.set()
        await release.wait()

    bot.rest.edit_message.side_effect = stalled
    provenance = DeliveryAttemptProvenance(
        "source", "plan", "discord_bridge", "11", "outbox", 1, "live"
    )

    def edit_for(text):
        return RenderingResult(
            "source",
            "discord_bridge",
            "11",
            {"text": text, "edit": "18446744073709551615"},
            attempt_provenance=provenance,
        )

    holding = asyncio.create_task(adapter.deliver(edit_for("A")))
    waiting: asyncio.Task[object] | None = None
    try:
        await asyncio.wait_for(entered.wait(), 1)
        waiting = asyncio.create_task(adapter.deliver(edit_for("B")))
        async with asyncio.timeout(1):
            while True:
                gate = adapter._edit_gates.get((11, "18446744073709551615"))
                if gate is not None and gate.waiters == 1:
                    break
                await asyncio.sleep(0)
        waiting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiting
        # No checkpoint for a call that never submitted; only the holder
        # ever reached the REST call.
        ctx.report_delivery_feedback.assert_not_awaited()
        assert bot.rest.edit_message.await_count == 1
    finally:
        release.set()
        for task in (holding, waiting):
            if task is not None and not task.done():
                task.cancel()
        await asyncio.gather(
            *(task for task in (holding, waiting) if task is not None),
            return_exceptions=True,
        )
        await adapter.stop()


async def test_second_delete_claim_refreshes_the_target_eviction_position(gateway):
    """A re-claimed target keeps its place among the most recent reservations.

    The bounded delete memory evicts by first-insertion order; a second
    attempt claiming an already-remembered target must refresh that
    position or the next distinct delete evicts both claims and the
    target's own echo is admitted as a foreign deletion.
    """
    import hikari

    bot, _ = gateway
    ctx = context()
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(ctx)
    try:
        from medre.adapters.discord.adapter import _RELAY_DELETE_MEMORY

        target = "18446744073709551615"
        await adapter.deliver(
            RenderingResult("source", "discord_bridge", "11", {"delete": target})
        )

        # Fill the memory to exactly its cap: the pending target now sits
        # oldest in eviction order.
        base = 10_000
        for offset in range(_RELAY_DELETE_MEMORY - 1):
            await adapter.deliver(
                RenderingResult(
                    "source",
                    "discord_bridge",
                    "11",
                    {"delete": str(base + offset)},
                )
            )
        assert len(adapter._relay_deleted) == _RELAY_DELETE_MEMORY
        # A second attempt claims the pending target; the refresh moves it
        # newest in eviction order without dropping its first claim.
        await adapter.deliver(
            RenderingResult("source", "discord_bridge", "11", {"delete": target})
        )
        assert len(adapter._relay_deleted[target]) == 2

        # The next distinct delete evicts the oldest reservation in the
        # re-claimed target's place, and the target's own echo stays
        # suppressed under both surviving claims.
        await adapter.deliver(
            RenderingResult("source", "discord_bridge", "11", {"delete": str(base - 1)})
        )
        assert len(adapter._relay_deleted) == _RELAY_DELETE_MEMORY
        assert len(adapter._relay_deleted[target]) == 2
        assert str(base) not in adapter._relay_deleted

        listen = bot.listeners[hikari.GuildMessageDeleteEvent]
        retained = ctx.admit_inbound.await_count
        await listen(
            SimpleNamespace(channel_id=11, message_id=int(target), guild_id=42)
        )
        async with asyncio.timeout(1):
            await adapter._queue.join()
        assert ctx.admit_inbound.await_count == retained
    finally:
        await adapter.stop()


async def test_edit_gate_waiter_rejudges_availability_after_stop(gateway):
    """A gate waiter that resumes after stop refuses instead of dereferencing.

    Core's shutdown drain abandons in-flight deliveries at its deadline
    instead of joining them, so an edit waiting for its target gate can
    resume after stop() cleared the session. It must refuse as transient
    unavailability, not submit through nothing.
    """
    from medre.core.contracts import AdapterSendError

    bot, _ = gateway
    ctx = context()
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(ctx)
    entered = asyncio.Event()
    release = asyncio.Event()

    async def stalled(*args, **kwargs):
        entered.set()
        await release.wait()

    bot.rest.edit_message.side_effect = stalled

    def edit_for(text):
        return RenderingResult(
            "source",
            "discord_bridge",
            "11",
            {"text": text, "edit": "18446744073709551615"},
        )

    holding = asyncio.create_task(adapter.deliver(edit_for("A")))
    waiting: asyncio.Task[object] | None = None
    try:
        await asyncio.wait_for(entered.wait(), 1)
        waiting = asyncio.create_task(adapter.deliver(edit_for("B")))
        async with asyncio.timeout(1):
            while True:
                gate = adapter._edit_gates.get((11, "18446744073709551615"))
                if gate is not None and gate.waiters == 1:
                    break
                await asyncio.sleep(0)
        await adapter.stop(1)
        release.set()
        await asyncio.wait_for(holding, 1)
        with pytest.raises(AdapterSendError, match="unavailable"):
            await waiting
        # The abandoned holder still finished its already-running call; the
        # waiter never reached the REST call again.
        assert bot.rest.edit_message.await_count == 1
    finally:
        release.set()
        for task in (holding, waiting):
            if task is not None and not task.done():
                task.cancel()
        await asyncio.gather(
            *(task for task in (holding, waiting) if task is not None),
            return_exceptions=True,
        )
        if adapter._accepting:
            await adapter.stop()


async def test_cancelled_native_send_checkpoints_uncertainty(gateway):
    from medre.core.contracts.delivery import DeferredHandoffFailed
    from medre.core.events.delivery import DeliveryAttemptProvenance

    bot, _ = gateway
    ctx = context()
    ctx.report_delivery_feedback = AsyncMock(return_value="committed")
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(ctx)
    entered = asyncio.Event()

    async def stalled(*args, **kwargs):
        entered.set()
        await asyncio.Event().wait()

    bot.rest.create_message.side_effect = stalled
    provenance = DeliveryAttemptProvenance(
        "source", "plan", "discord_bridge", "11", "outbox", 1, "live"
    )
    result = RenderingResult(
        "source",
        "discord_bridge",
        "11",
        {"text": "hello"},
        attempt_provenance=provenance,
    )
    sending = asyncio.create_task(adapter.deliver(result))
    try:
        await asyncio.wait_for(entered.wait(), 1)
        sending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await sending
        ctx.report_delivery_feedback.assert_awaited_once()
        feedback = ctx.report_delivery_feedback.await_args.args[0]
        assert isinstance(feedback, DeferredHandoffFailed)
        assert feedback.attempt_provenance == provenance
        assert feedback.outcome == "permanent_failed"
    finally:
        sending.cancel()
        await asyncio.gather(sending, return_exceptions=True)
        await adapter.stop()


async def test_typing_rest_pulse_and_guild_typing_ingest(gateway):
    import hikari
    from medre.core.contracts import AdapterSendError
    from medre.core.contracts.typing import TypingActivity, TypingTarget, TypingUpdate

    bot, _ = gateway
    ctx = context()
    ctx.publish_typing = AsyncMock(return_value=True)
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    # A stopped or foreign session is a transient unavailability, aligned
    # with the other adapters' typing port.
    with pytest.raises(AdapterSendError, match="unavailable"):
        await adapter.send_typing(TypingUpdate(TypingTarget("other", "11"), 10))
    await adapter.start(ctx)
    try:
        await adapter.send_typing(
            TypingUpdate(TypingTarget("discord_bridge", "11"), 10)
        )
        bot.rest.trigger_typing.assert_awaited_once_with(11)

        # A zero timeout clears the relay's own indicator; Discord has no
        # stop-typing endpoint, so no native call is made.
        bot.rest.trigger_typing.reset_mock()
        await adapter.send_typing(TypingUpdate(TypingTarget("discord_bridge", "11"), 0))
        bot.rest.trigger_typing.assert_not_called()

        with pytest.raises(AdapterSendError, match="unavailable"):
            await adapter.send_typing(TypingUpdate(TypingTarget("other", "11"), 10))
        with pytest.raises(AdapterPermanentError, match="typing channel"):
            await adapter.send_typing(
                TypingUpdate(TypingTarget("discord_bridge", "999"), 10)
            )

        # The typing pulse maps errors like every sibling REST method.
        from hikari.internal import routes as hikari_routes

        bot.rest.trigger_typing.reset_mock()
        route = hikari_routes.Route("POST", "/channels/{channel}/typing")
        rate_limited = hikari.RateLimitTooLongError(
            route=hikari_routes.CompiledRoute("0", route, "/channels/11/typing"),
            is_global=False,
            retry_after=30.0,
            max_retry_after=30.0,
            reset_at=0.0,
            limit=1,
            period=1.0,
        )
        bot.rest.trigger_typing.side_effect = rate_limited
        with pytest.raises(AdapterSendError) as error:
            await adapter.send_typing(
                TypingUpdate(TypingTarget("discord_bridge", "11"), 10)
            )
        assert error.value.retry_after_seconds == 30
        bot.rest.trigger_typing.side_effect = hikari.NotFoundError(
            "http://loopback", {}, b"gone"
        )
        with pytest.raises(AdapterPermanentError, match="no longer exists"):
            await adapter.send_typing(
                TypingUpdate(TypingTarget("discord_bridge", "11"), 10)
            )
        bot.rest.trigger_typing.side_effect = TimeoutError("example-secret")
        with pytest.raises(
            AdapterPermanentError, match="typing acceptance is unknown"
        ) as error:
            await adapter.send_typing(
                TypingUpdate(TypingTarget("discord_bridge", "11"), 10)
            )
        assert (
            "example-secret" not in f"{error.value.__class__.__name__}: {error.value}"
        )
        assert error.value.__suppress_context__
        assert "example-secret" not in "".join(traceback.format_exception(error.value))
        bot.rest.trigger_typing.side_effect = None

        listen = bot.listeners[hikari.GuildTypingEvent]
        now = datetime.now(UTC)
        await listen(
            SimpleNamespace(
                channel_id=11,
                user_id=73,
                guild_id=42,
                member=SimpleNamespace(id=73, is_bot=False),
                timestamp=now - timedelta(seconds=2),
            )
        )
        ctx.publish_typing.assert_awaited_once()
        activity = ctx.publish_typing.await_args.args[0]
        assert isinstance(activity, TypingActivity)
        assert activity.channel_id == "11"
        assert activity.sender_id == "73"
        assert activity.typing is True
        # The pulse publishes only the lifetime the start instant leaves:
        # two seconds elapsed, so less than the full indicator remains.
        assert 0 < activity.duration_seconds < 10.0

        # A pulse replayed past its lifetime is dropped, never published
        # fresh: the destination must not show a member typing after they
        # stopped.
        await listen(
            SimpleNamespace(
                channel_id=11,
                user_id=73,
                guild_id=42,
                member=SimpleNamespace(id=73, is_bot=False),
                timestamp=now - timedelta(seconds=30),
            )
        )
        assert ctx.publish_typing.await_count == 1

        # The relay bot's own composing state and other bots' pulses are
        # never re-published.
        await listen(
            SimpleNamespace(
                channel_id=11,
                user_id=99,
                guild_id=42,
                member=SimpleNamespace(id=99, is_bot=True),
                timestamp=now,
            )
        )
        await listen(
            SimpleNamespace(
                channel_id=11,
                user_id=77,
                guild_id=42,
                member=SimpleNamespace(id=77, is_bot=True),
                timestamp=now,
            )
        )
        await listen(
            SimpleNamespace(
                channel_id=12,
                user_id=73,
                guild_id=42,
                member=SimpleNamespace(id=73, is_bot=False),
                timestamp=now,
            )
        )
        assert ctx.publish_typing.await_count == 1
    finally:
        await adapter.stop()


async def test_typing_without_a_publish_sink_stays_silent(gateway):
    import hikari

    bot, _ = gateway
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(context())
    try:
        await bot.listeners[hikari.GuildTypingEvent](
            SimpleNamespace(
                channel_id=11,
                user_id=73,
                guild_id=42,
                member=SimpleNamespace(id=73, is_bot=False),
                timestamp=datetime.now(UTC),
            )
        )
        await bot.listeners[hikari.GuildTypingEvent](
            SimpleNamespace(
                channel_id="11",
                user_id=99,
                guild_id=42,
                member=SimpleNamespace(id=99, is_bot=True),
                timestamp=datetime.now(UTC),
            )
        )
    finally:
        await adapter.stop()


async def test_reaction_payload_reaches_rest_and_ingests_reaction_adds(gateway):
    import hikari
    from medre.core.events.canonical import NativeRef

    bot, _ = gateway
    ctx = context()
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(ctx)
    try:
        result = RenderingResult(
            "source",
            "discord_bridge",
            "11",
            {"reaction": "\U0001f44d", "reaction_target": "18446744073709551615"},
        )
        handoff = await adapter.deliver(result)
        # The reaction attaches to its target in place: it reports no
        # native message identity of its own.
        assert handoff.native_message_id is None
        assert handoff.native_channel_id == "11"
        bot.rest.add_reaction.assert_awaited_once_with(
            11, 18446744073709551615, "\U0001f44d"
        )

        # A custom emoji mention reaches the REST boundary as Discord's
        # name:id form, not the raw angle-bracket token.
        await adapter.deliver(
            RenderingResult(
                "source",
                "discord_bridge",
                "11",
                {
                    "reaction": "<a:shake:999>",
                    "reaction_target": "18446744073709551615",
                },
            )
        )
        bot.rest.add_reaction.assert_awaited_with(
            11, 18446744073709551615, "shake", emoji_id=999
        )
        bot.rest.add_reaction.reset_mock()

        # A vanished target refuses permanently before any submission, and
        # the raised error — never the SDK fixture — carries no raw body.
        vanished = hikari.NotFoundError(
            "http://loopback",
            {},
            b"gone-secret",
            message="Unknown Message",
            code=10008,
        )
        bot.rest.add_reaction.side_effect = vanished
        with pytest.raises(AdapterPermanentError, match="no longer exists") as error:
            await adapter.deliver(result)
        assert "gone-secret" not in f"{error.value.__class__.__name__}: {error.value}"
        assert error.value.__suppress_context__
        assert "gone-secret" not in "".join(traceback.format_exception(error.value))

        # A 403 is terminal too: the wire refused the reaction outright.
        refused = hikari.ForbiddenError("http://loopback", {}, b"forbidden-secret")
        bot.rest.add_reaction.side_effect = refused
        with pytest.raises(
            AdapterPermanentError, match="rejected the reaction"
        ) as error:
            await adapter.deliver(result)
        assert (
            "forbidden-secret" not in f"{error.value.__class__.__name__}: {error.value}"
        )
        assert error.value.__suppress_context__
        assert "forbidden-secret" not in "".join(
            traceback.format_exception(error.value)
        )

        bot.rest.add_reaction.side_effect = None
        listen = bot.listeners[hikari.GuildReactionAddEvent]
        await listen(
            SimpleNamespace(
                channel_id=11,
                message_id=51,
                user_id=73,
                guild_id=42,
                member=None,
                emoji_name="\U0001f44d",
                emoji_id=None,
                is_animated=False,
                is_burst=False,
            )
        )
        async with asyncio.timeout(1):
            await adapter._queue.join()
        event = ctx.admit_inbound.await_args.args[0]
        assert event.event_kind == "message.reacted"
        assert event.event_id.startswith("discord:discord_bridge:11:51:react:")
        assert event.payload == {"key": "\U0001f44d"}
        relation = event.relations[0]
        assert relation.relation_type == "reaction"
        assert relation.key == "\U0001f44d"
        assert relation.target_native_ref == NativeRef("discord_bridge", "11", "51")
        assert relation.target_event_id is None

        # Deterministic identity: the same reaction maps to the same event.
        again = SimpleNamespace(
            channel_id=11,
            message_id=51,
            user_id=73,
            guild_id=42,
            member=None,
            emoji_name="\U0001f44d",
            emoji_id=None,
            is_animated=False,
            is_burst=False,
        )
        await listen(again)
        async with asyncio.timeout(1):
            await adapter._queue.join()
        # Redelivery maps onto the same deterministic id, so core's durable
        # admission — not this admission mock — collapses it.
        assert ctx.admit_inbound.await_args.args[0].event_id == event.event_id

        # A custom emoji maps to its full token; members carry display names.
        await listen(
            SimpleNamespace(
                channel_id=11,
                message_id=52,
                user_id=74,
                guild_id=42,
                member=SimpleNamespace(display_name="River", is_bot=False),
                emoji_name="shake",
                emoji_id=999,
                is_animated=True,
                is_burst=False,
            )
        )
        async with asyncio.timeout(1):
            await adapter._queue.join()
        event = ctx.admit_inbound.await_args.args[0]
        assert event.payload == {"key": "<a:shake:999>"}
        assert event.metadata.native.data["discord"]["author_name"] == "River"

        # The relay bot's own reactions, other bots' reactions, and foreign
        # channels stay silent.
        await listen(
            SimpleNamespace(
                channel_id=11,
                message_id=53,
                user_id=99,
                guild_id=42,
                member=None,
                emoji_name="\U0001f44d",
                emoji_id=None,
                is_animated=False,
                is_burst=False,
            )
        )
        await listen(
            SimpleNamespace(
                channel_id=11,
                message_id=53,
                user_id=77,
                guild_id=42,
                member=SimpleNamespace(display_name="Otherbot", is_bot=True),
                emoji_name="\U0001f44d",
                emoji_id=None,
                is_animated=False,
                is_burst=False,
            )
        )
        await listen(
            SimpleNamespace(
                channel_id=12,
                message_id=53,
                user_id=73,
                guild_id=42,
                member=None,
                emoji_name="\U0001f44d",
                emoji_id=None,
                is_animated=False,
                is_burst=False,
            )
        )
        # Drain the queue before counting: a regressed enqueue is asynchronous
        # and can land after the listens return.
        async with asyncio.timeout(1):
            await adapter._queue.join()
        assert ctx.admit_inbound.await_count == 3
    finally:
        await adapter.stop()


async def test_mutation_payloads_reach_rest_and_ingest_updates_deletes(gateway):
    import hikari
    from hikari import undefined
    from medre.core.events.canonical import NativeRef

    from medre.adapters.discord.session import DeleteRefused

    bot, _ = gateway
    ctx = context()
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(ctx)
    try:
        edited = await adapter.deliver(
            RenderingResult(
                "source",
                "discord_bridge",
                "11",
                {"text": "Replacement body", "edit": "18446744073709551615"},
            )
        )
        # An edit replaces its target in place: it reports no new native
        # message identity.
        assert edited.native_message_id is None
        assert edited.native_channel_id == "11"
        bot.rest.edit_message.assert_awaited_once_with(
            11, 18446744073709551615, "Replacement body"
        )

        deleted = await adapter.deliver(
            RenderingResult(
                "source", "discord_bridge", "11", {"delete": "18446744073709551615"}
            )
        )
        assert deleted.native_message_id is None
        bot.rest.delete_message.assert_awaited_once_with(11, 18446744073709551615)

        # An already-deleted message already holds the desired end state:
        # Discord's Unknown Message code establishes the absent target.
        bot.rest.delete_message.side_effect = hikari.NotFoundError(
            "http://loopback",
            {},
            b'{"code": 10008, "message": "Unknown Message"}',
            message="Unknown Message",
            code=10008,
        )
        settled = await adapter.deliver(
            RenderingResult("source", "discord_bridge", "11", {"delete": "51"})
        )
        assert settled.native_message_id is None
        bot.rest.delete_message.side_effect = None

        # A vanished edit target refuses permanently, and the raw SDK
        # refusal never reaches the traceback: the cause is dropped, like
        # every sibling REST refusal.
        bot.rest.edit_message.side_effect = hikari.NotFoundError(
            "http://loopback",
            {},
            b"gone",
            message="Unknown Message",
            code=10008,
        )
        with pytest.raises(AdapterPermanentError, match="no longer exists") as error:
            await adapter.deliver(
                RenderingResult(
                    "source",
                    "discord_bridge",
                    "11",
                    {"text": "Replacement body", "edit": "51"},
                )
            )
        assert error.value.__suppress_context__
        assert "gone" not in "".join(traceback.format_exception(error.value))
        bot.rest.edit_message.side_effect = None

        edit_calls = bot.rest.edit_message.await_count
        delete_calls = bot.rest.delete_message.await_count
        for payload in (
            {"text": "b", "edit": "12x"},
            {"edit": "5"},
            {"text": "   ", "edit": "5"},
            {"text": "b", "edit": "5", "delete": "5"},
            {"edit": "5", "reaction_target": "6"},
            {"text": "b", "edit": "5", "mentions_reply": False},
            {"delete": "5", "reply_must_exist": False},
            {"delete": "5", "text": "carry-on prose"},
            {"edit": "5", "reaction": "\U0001f44d", "reaction_target": "5"},
        ):
            with pytest.raises(AdapterPermanentError):
                await adapter.deliver(
                    RenderingResult("source", "discord_bridge", "11", payload)
                )
        assert bot.rest.edit_message.await_count == edit_calls
        assert bot.rest.delete_message.await_count == delete_calls

        # Inbound content edits map to canonical edited events. The edit
        # instant must postdate the adapter start: core's shared gate drops
        # events predating startup as backlog.
        edited_at = (datetime.now(UTC) + timedelta(minutes=5)).replace(microsecond=0)
        update = SimpleNamespace(
            channel_id=11,
            message_id=51,
            guild_id=42,
            is_bot=False,
            is_webhook=False,
            content="Edited body",
            author=SimpleNamespace(id=73, display_name="Example sender"),
            message=SimpleNamespace(
                timestamp=datetime.now(UTC),
                edited_timestamp=edited_at,
                member=None,
                author=SimpleNamespace(id=73, display_name="Example sender"),
                content="Edited body",
            ),
        )
        await bot.listeners[hikari.GuildMessageUpdateEvent](update)
        async with asyncio.timeout(1):
            await adapter._queue.join()
        event = ctx.admit_inbound.await_args.args[0]
        assert event.event_kind == "message.edited"
        # The identity binds the supplied instant and the exact replacement
        # body through a digest scoped to the event's own prefix.
        identity_prefix = f"discord:discord_bridge:11:51:edit:{edited_at.isoformat()}"
        identity_digest = hashlib.sha256(
            identity_prefix.encode("utf-8") + b"\x00" + b"Edited body"
        ).hexdigest()[:32]
        assert event.event_id == f"{identity_prefix}:{identity_digest}"
        assert event.payload == {"text": "Edited body"}
        assert event.relations[0].relation_type == "edit"
        assert event.relations[0].target_native_ref == NativeRef(
            "discord_bridge", "11", "51"
        )

        # Non-content updates, partial payloads, other bots' edits, and the
        # relay bot's own edits stay silent.
        silent_count = ctx.admit_inbound.await_count
        for silent in (
            SimpleNamespace(
                channel_id=11,
                message_id=51,
                guild_id=42,
                is_bot=False,
                is_webhook=False,
                content="Edited body",
                author=update.author,
                message=SimpleNamespace(
                    timestamp=datetime.now(UTC),
                    edited_timestamp=None,
                    member=None,
                    author=update.message.author,
                    content="Edited body",
                ),
            ),
            SimpleNamespace(
                channel_id=11,
                message_id=51,
                guild_id=42,
                is_bot=False,
                is_webhook=False,
                content="Edited body",
                author=update.author,
                message=SimpleNamespace(
                    timestamp=datetime.now(UTC),
                    edited_timestamp=update.message.edited_timestamp,
                    member=None,
                    author=SimpleNamespace(id=99, display_name="Relay"),
                    content="Edited body",
                ),
            ),
            SimpleNamespace(
                channel_id=11,
                message_id=51,
                guild_id=42,
                is_bot=False,
                is_webhook=False,
                content=None,
                author=update.author,
                message=SimpleNamespace(
                    timestamp=update.message.timestamp,
                    edited_timestamp=update.message.edited_timestamp,
                    member=None,
                    author=update.message.author,
                    content=None,
                ),
            ),
            # Partial updates deserialize absent fields as hikari's
            # UNDEFINED; they carry no edit instant or author and stay
            # silent instead of raising inside the listener.
            SimpleNamespace(
                channel_id=11,
                message_id=51,
                guild_id=42,
                is_bot=False,
                is_webhook=False,
                content="Partial body",
                author=undefined.UNDEFINED,
                message=SimpleNamespace(
                    timestamp=datetime.now(UTC),
                    edited_timestamp=undefined.UNDEFINED,
                    member=undefined.UNDEFINED,
                    author=undefined.UNDEFINED,
                    content="Partial body",
                ),
            ),
            SimpleNamespace(
                channel_id=11,
                message_id=51,
                guild_id=42,
                is_bot=True,
                is_webhook=False,
                content="Bot body",
                author=SimpleNamespace(id=77, display_name="Otherbot"),
                message=SimpleNamespace(
                    timestamp=datetime.now(UTC),
                    edited_timestamp=datetime(2026, 12, 19, 13, 0, tzinfo=UTC),
                    member=None,
                    author=SimpleNamespace(id=77, display_name="Otherbot"),
                    content="Bot body",
                ),
            ),
            SimpleNamespace(
                channel_id=11,
                message_id=51,
                guild_id=42,
                is_bot=False,
                is_webhook=True,
                content="Webhook body",
                author=SimpleNamespace(id=78, display_name="Hook"),
                message=SimpleNamespace(
                    timestamp=datetime.now(UTC),
                    edited_timestamp=datetime(2026, 12, 19, 13, 0, tzinfo=UTC),
                    member=None,
                    author=SimpleNamespace(id=78, display_name="Hook"),
                    content="Webhook body",
                ),
            ),
        ):
            await bot.listeners[hikari.GuildMessageUpdateEvent](silent)
        async with asyncio.timeout(1):
            await adapter._queue.join()
        assert ctx.admit_inbound.await_count == silent_count

        # Inbound deletes map to canonical deleted events with a stable id.
        await bot.listeners[hikari.GuildMessageDeleteEvent](
            SimpleNamespace(channel_id=11, message_id=52, guild_id=42)
        )
        async with asyncio.timeout(1):
            await adapter._queue.join()
        deleted_event = ctx.admit_inbound.await_args.args[0]
        assert deleted_event.event_kind == "message.deleted"
        assert deleted_event.event_id == "discord:discord_bridge:11:52:delete"
        assert deleted_event.payload == {}
        assert deleted_event.relations[0].relation_type == "delete"
        assert deleted_event.relations[0].target_native_ref == NativeRef(
            "discord_bridge", "11", "52"
        )

        # A delete the relay performed itself is an echo, not a new event.
        await adapter.deliver(
            RenderingResult("source", "discord_bridge", "11", {"delete": "53"})
        )
        bot.rest.delete_message.reset_mock()
        await bot.listeners[hikari.GuildMessageDeleteEvent](
            SimpleNamespace(channel_id=11, message_id=53, guild_id=42)
        )
        async with asyncio.timeout(1):
            await adapter._queue.join()
        assert ctx.admit_inbound.await_args.args[0].event_id == (deleted_event.event_id)

        # The echo is remembered before the REST call: a MESSAGE_DELETE that
        # lands before the delete response is still the relay's own echo.
        echo_count = ctx.admit_inbound.await_count

        async def echo_first(channel, message_id):
            await bot.listeners[hikari.GuildMessageDeleteEvent](
                SimpleNamespace(channel_id=11, message_id=54, guild_id=42)
            )

        bot.rest.delete_message.side_effect = echo_first
        await adapter.deliver(
            RenderingResult("source", "discord_bridge", "11", {"delete": "54"})
        )
        bot.rest.delete_message.side_effect = None
        async with asyncio.timeout(1):
            await adapter._queue.join()
        assert ctx.admit_inbound.await_count == echo_count

        # A delete Discord refuses removes nothing, so the echo slot is
        # released: a later delete of that message by another actor is
        # admitted as a canonical deleted event.
        bot.rest.delete_message.side_effect = hikari.ForbiddenError(
            "http://loopback", {}, b"denied"
        )
        with pytest.raises(DeleteRefused, match="rejected the delete") as error:
            await adapter.deliver(
                RenderingResult("source", "discord_bridge", "11", {"delete": "55"})
            )
        # The raw SDK refusal never reaches the traceback: the cause is
        # dropped, so core's failure logging cannot echo the wire body.
        assert error.value.__suppress_context__
        assert error.value.__cause__ is None
        assert "denied" not in "".join(traceback.format_exception(error.value))
        bot.rest.delete_message.side_effect = None
        await bot.listeners[hikari.GuildMessageDeleteEvent](
            SimpleNamespace(channel_id=11, message_id=55, guild_id=42)
        )
        async with asyncio.timeout(1):
            await adapter._queue.join()
        assert ctx.admit_inbound.await_args.args[0].event_id == (
            "discord:discord_bridge:11:55:delete"
        )
        refused_count = ctx.admit_inbound.await_count

        # Unknown delete acceptance keeps the echo suppressed: if Discord
        # performed the delete, its echo is the relay's own.
        bot.rest.delete_message.side_effect = TimeoutError("example-secret")
        with pytest.raises(
            AdapterPermanentError, match="acceptance is unknown"
        ) as error:
            await adapter.deliver(
                RenderingResult("source", "discord_bridge", "11", {"delete": "56"})
            )
        assert "example-secret" not in str(error.value)
        assert error.value.__suppress_context__
        assert "example-secret" not in "".join(traceback.format_exception(error.value))
        bot.rest.delete_message.side_effect = None
        await bot.listeners[hikari.GuildMessageDeleteEvent](
            SimpleNamespace(channel_id=11, message_id=56, guild_id=42)
        )
        async with asyncio.timeout(1):
            await adapter._queue.join()
        assert ctx.admit_inbound.await_count == refused_count
    finally:
        await adapter.stop()


async def test_delete_reservation_releases_only_for_own_definite_failures(gateway):
    import hikari
    from hikari.internal import routes as hikari_routes

    from medre.adapters.discord.session import DeleteNotSubmitted, DeleteRefused

    bot, _ = gateway
    ctx = context()
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(ctx)
    try:
        listen = bot.listeners[hikari.GuildMessageDeleteEvent]

        async def drain():
            async with asyncio.timeout(1):
                await adapter._queue.join()

        def deleted_event(message_id):
            return ctx.admit_inbound.await_args.args[0]

        # A preflight disconnection submitted nothing, so this attempt's
        # reservation is released: a later foreign delete must be admitted.
        bot.shards[0].is_connected = False
        with pytest.raises(DeleteNotSubmitted, match="disconnected") as error:
            await adapter.deliver(
                RenderingResult("source", "discord_bridge", "11", {"delete": "58"})
            )
        assert error.value.retry_after_seconds is None
        assert error.value.transient is True
        bot.shards[0].is_connected = True
        await listen(SimpleNamespace(channel_id=11, message_id=58, guild_id=42))
        await drain()
        assert deleted_event(58).event_id == "discord:discord_bridge:11:58:delete"

        # A definitive rate-limit refusal carries the retry hint and also
        # releases the reservation.
        route = hikari_routes.Route("DELETE", "/channels/{channel}/messages/{message}")
        bot.rest.delete_message.side_effect = hikari.RateLimitTooLongError(
            route=hikari_routes.CompiledRoute("0", route, "/channels/11/messages/60"),
            is_global=False,
            retry_after=30.0,
            max_retry_after=30.0,
            reset_at=0.0,
            limit=1,
            period=1.0,
        )
        with pytest.raises(DeleteNotSubmitted, match="retry delay") as error:
            await adapter.deliver(
                RenderingResult("source", "discord_bridge", "11", {"delete": "60"})
            )
        assert error.value.retry_after_seconds == 30
        bot.rest.delete_message.side_effect = None
        await listen(SimpleNamespace(channel_id=11, message_id=60, guild_id=42))
        await drain()
        assert deleted_event(60).event_id == "discord:discord_bridge:11:60:delete"

        # A foreign delete that lands before the refusal is held by the
        # pre-remembered mark instead of being discarded, and the refusal —
        # an outcome proving nothing landed — admits the held notice once.
        # A repeat of the same Gateway delete re-admits the same identity,
        # which durable ingress collapses.
        swallowed = ctx.admit_inbound.await_count

        async def echo_then_refuse(channel, message_id):
            await listen(SimpleNamespace(channel_id=11, message_id=57, guild_id=42))
            raise hikari.ForbiddenError("http://loopback", {}, b"denied")

        bot.rest.delete_message.side_effect = echo_then_refuse
        with pytest.raises(DeleteRefused, match="rejected the delete"):
            await adapter.deliver(
                RenderingResult("source", "discord_bridge", "11", {"delete": "57"})
            )
        bot.rest.delete_message.side_effect = None
        await drain()
        assert ctx.admit_inbound.await_count == swallowed + 1
        assert deleted_event(57).event_id == "discord:discord_bridge:11:57:delete"
        await listen(SimpleNamespace(channel_id=11, message_id=57, guild_id=42))
        await drain()
        assert deleted_event(57).event_id == "discord:discord_bridge:11:57:delete"

        # A failed delete of an already-marked target leaves the earlier
        # reservation alone: the release covers this attempt's own mark,
        # never a concurrent operation's.
        await adapter.deliver(
            RenderingResult("source", "discord_bridge", "11", {"delete": "61"})
        )
        bot.rest.delete_message.side_effect = hikari.ForbiddenError(
            "http://loopback", {}, b"denied"
        )
        with pytest.raises(DeleteRefused, match="rejected the delete"):
            await adapter.deliver(
                RenderingResult("source", "discord_bridge", "11", {"delete": "61"})
            )
        bot.rest.delete_message.side_effect = None
        retained = ctx.admit_inbound.await_count
        await listen(SimpleNamespace(channel_id=11, message_id=61, guild_id=42))
        await drain()
        assert ctx.admit_inbound.await_count == retained

        # An already-absent target that this attempt marked admits the other
        # actor's delete: Unknown Message proves the relay did not perform
        # it, so the mark releases and the Gateway echo becomes a canonical
        # deleted event.
        unknown_message = hikari.NotFoundError(
            "http://loopback",
            {},
            b'{"code": 10008, "message": "Unknown Message"}',
            message="Unknown Message",
            code=10008,
        )
        bot.rest.delete_message.side_effect = unknown_message
        await adapter.deliver(
            RenderingResult("source", "discord_bridge", "11", {"delete": "59"})
        )
        bot.rest.delete_message.side_effect = None
        await listen(SimpleNamespace(channel_id=11, message_id=59, guild_id=42))
        await drain()
        assert ctx.admit_inbound.await_args.args[0].event_id == (
            "discord:discord_bridge:11:59:delete"
        )

        # An Unknown Message answer under an earlier mark keeps that mark:
        # the earlier attempt's own echo still needs suppression.
        await adapter.deliver(
            RenderingResult("source", "discord_bridge", "11", {"delete": "61"})
        )
        bot.rest.delete_message.side_effect = unknown_message
        await adapter.deliver(
            RenderingResult("source", "discord_bridge", "11", {"delete": "61"})
        )
        bot.rest.delete_message.side_effect = None
        retained = ctx.admit_inbound.await_count
        await listen(SimpleNamespace(channel_id=11, message_id=61, guild_id=42))
        await drain()
        assert ctx.admit_inbound.await_count == retained

        # A 404 that is not Unknown Message — Unknown Channel, code 10003 —
        # refuses the delete without claiming an absent target, and the
        # release admits whatever echo follows.
        bot.rest.delete_message.side_effect = hikari.NotFoundError(
            "http://loopback",
            {},
            b'{"code": 10003, "message": "Unknown Channel"}',
            message="Unknown Channel",
            code=10003,
        )
        with pytest.raises(DeleteRefused, match="rejected the delete"):
            await adapter.deliver(
                RenderingResult("source", "discord_bridge", "11", {"delete": "62"})
            )
        bot.rest.delete_message.side_effect = None
        await listen(SimpleNamespace(channel_id=11, message_id=62, guild_id=42))
        await drain()
        assert ctx.admit_inbound.await_args.args[0].event_id == (
            "discord:discord_bridge:11:62:delete"
        )
    finally:
        await adapter.stop()


async def test_concurrent_delete_attempts_do_not_clear_each_others_reservations(
    gateway,
):
    import hikari

    bot, _ = gateway
    ctx = context()
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(ctx)
    try:
        listen = bot.listeners[hikari.GuildMessageDeleteEvent]

        async def drain():
            async with asyncio.timeout(1):
                await adapter._queue.join()

        unknown_message = hikari.NotFoundError(
            "http://loopback",
            {},
            b'{"code": 10008, "message": "Unknown Message"}',
            message="Unknown Message",
            code=10008,
        )
        second_held = asyncio.Event()
        arrivals = 0

        async def racing_delete(channel, message_id):
            # The attempt that reaches the REST boundary first waits until
            # the concurrent attempt holds its own claim, then answers
            # Unknown Message while the second attempt's delete succeeds.
            nonlocal arrivals
            arrivals += 1
            if arrivals == 1:
                await asyncio.wait_for(second_held.wait(), 1)
                raise unknown_message
            second_held.set()
            return None

        bot.rest.delete_message.side_effect = racing_delete
        outcomes = await asyncio.gather(
            adapter.deliver(
                RenderingResult("source", "discord_bridge", "11", {"delete": "63"})
            ),
            adapter.deliver(
                RenderingResult("source", "discord_bridge", "11", {"delete": "63"})
            ),
        )
        bot.rest.delete_message.side_effect = None
        assert outcomes[0].native_message_id is None
        assert outcomes[1].native_message_id is None

        # The Unknown Message answer releases the failing attempt's own
        # claim only: the successful attempt's claim still suppresses the
        # echo of the delete it performed, so the event never enters the
        # route as a foreign deletion.
        suppressed = ctx.admit_inbound.await_count
        await listen(SimpleNamespace(channel_id=11, message_id=63, guild_id=42))
        await drain()
        assert ctx.admit_inbound.await_count == suppressed
    finally:
        await adapter.stop()


async def test_hikari_rest_rate_limit_records_reach_diagnostics_sanitized(
    gateway, caplog
):
    import logging

    from medre.adapters.discord.session import _RestLogSanitizer

    bot, _ = gateway
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(context())
    try:
        rest_logger = logging.getLogger("hikari.rest")
        assert any(isinstance(f, _RestLogSanitizer) for f in rest_logger.filters)
        with caplog.at_level(logging.WARNING, logger="hikari.rest"):
            rest_logger.warning(
                "rate limited on a %s sub bucket on bucket %s (reason: '%s'). "
                "You should consider lowering the number of requests you make to "
                "'%s'. Backing off and retrying request...",
                "route",
                "bucket-hash",
                "example-secret",
                "/channels/11/messages/51",
            )
            rest_logger.warning(
                "Connection error (%s), backing off for %.2fs and retrying. "
                "Retries remaining: %s",
                "ClientConnectionError",
                1.0,
                2,
            )
        text = caplog.text
        # The rate-limit record's raw response text is rewritten to the
        # operational fact; unrelated REST records keep their shape.
        assert "example-secret" not in text
        assert "rate limited a REST request" in text
        assert "ClientConnectionError" in text
    finally:
        await adapter.stop()


async def test_loopback_rest_run_carries_no_payload_records(gateway, caplog):
    import logging

    import hikari
    from aiohttp import web
    from hikari.impl import config as hikari_config
    from hikari.impl import entity_factory as hikari_entity_factory
    from hikari.impl import rest as hikari_rest_impl
    from hikari.internal import ux as hikari_ux

    from medre.adapters.discord.session import _RestLogSanitizer

    bot, _ = gateway
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(context())
    client = None
    runner = web.AppRunner(web.Application())
    try:
        rest_logger = logging.getLogger("hikari.rest")
        assert any(isinstance(f, _RestLogSanitizer) for f in rest_logger.filters)

        async def refuse(request):
            assert await request.json() == {
                "content": "example-secret-body",
                "allowed_mentions": {"parse": []},
            }
            return web.json_response(
                {
                    "retry_after": 86400.0,
                    "global": False,
                    "message": "example-secret-body",
                },
                status=429,
            )

        runner.app.router.add_route("*", "/{tail:.*}", refuse)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        port = runner.addresses[0][1]

        # A real REST client over loopback exercises the actual HTTP
        # logging path: the edit body rides the TRACE request record and
        # Discord's 429 message rides the TRACE response record and the
        # rate-limit warning.
        client = hikari_rest_impl.RESTClientImpl(
            cache=None,
            entity_factory=hikari_entity_factory.EntityFactoryImpl(app=None),
            executor=None,
            http_settings=hikari_config.HTTPSettings(),
            proxy_settings=hikari_config.ProxySettings(),
            token="example-secret-token",
            token_type="Bot",
            rest_url=f"http://127.0.0.1:{port}",
        )
        client.start()
        with caplog.at_level(hikari_ux.TRACE, logger="hikari.rest"):
            with pytest.raises(hikari.RateLimitTooLongError):
                await client.edit_message(
                    11, 18446744073709551615, "example-secret-body"
                )
        text = caplog.text
        # The payload-bearing TRACE records are dropped and the rate-limit
        # warning is rewritten to the operational fact: no Discord payload
        # text reaches diagnostics. This run asked for a delay far past the
        # SDK's maximum, so it refused without waiting — the rewrite is the
        # same fact as the waited path, with no backoff claim.
        assert "example-secret-body" not in text
        assert "Discord rate limited a REST request\n" in text
        assert "backed off" not in text
    finally:
        if client is not None and client.is_alive:
            await client.close()
        await runner.cleanup()
        await adapter.stop()


async def test_delete_echo_memory_evicts_its_oldest_reservations(gateway):
    import hikari

    from medre.adapters.discord.adapter import _RELAY_DELETE_MEMORY

    bot, _ = gateway
    ctx = context()
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(ctx)
    try:
        listen = bot.listeners[hikari.GuildMessageDeleteEvent]
        base = 10_000
        for offset in range(_RELAY_DELETE_MEMORY + 4):
            await adapter.deliver(
                RenderingResult(
                    "source",
                    "discord_bridge",
                    "11",
                    {"delete": str(base + offset)},
                )
            )
        assert len(adapter._relay_deleted) == _RELAY_DELETE_MEMORY

        # The oldest reservations were evicted: their foreign deletes admit.
        await listen(SimpleNamespace(channel_id=11, message_id=base, guild_id=42))
        async with asyncio.timeout(1):
            await adapter._queue.join()
        assert ctx.admit_inbound.await_args.args[0].event_id == (
            f"discord:discord_bridge:11:{base}:delete"
        )

        # The newest reservation survives eviction: its echo stays suppressed.
        retained = ctx.admit_inbound.await_count
        await listen(
            SimpleNamespace(
                channel_id=11,
                message_id=base + _RELAY_DELETE_MEMORY + 3,
                guild_id=42,
            )
        )
        async with asyncio.timeout(1):
            await adapter._queue.join()
        assert ctx.admit_inbound.await_count == retained
    finally:
        await adapter.stop()


async def test_held_delete_notice_admits_once_the_claims_settle_unapplied(gateway):
    """A foreign delete held by a pending claim is not lost on release.

    The relay discards no notification outright: while its own request is
    pending the notice waits, and when every claim settles without the
    delete applying — the only outcomes that release a claim — the held
    notice admits once as the foreign deletion it reports.
    """
    import hikari
    from medre.core.contracts import AdapterSendError

    from medre.adapters.discord.session import DeleteNotSubmitted

    bot, _ = gateway
    ctx = context()
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(ctx)
    listen = bot.listeners[hikari.GuildMessageDeleteEvent]
    release = asyncio.Event()

    async def refused(*args: object, **kwargs: object) -> None:
        await release.wait()
        raise DeleteNotSubmitted("Discord Gateway is disconnected")

    adapter._session.delete_message = AsyncMock(side_effect=refused)
    delivering: asyncio.Task[object] | None = None
    try:
        delivering = asyncio.create_task(
            adapter.deliver(
                RenderingResult("source", "discord_bridge", "11", {"delete": "99"})
            )
        )
        async with asyncio.timeout(1):
            while True:
                if "99" in adapter._relay_deleted:
                    break
                await asyncio.sleep(0)
        # The moderator's delete arrives while the relay's request is
        # pending: it is held as a possible echo, not admitted.
        await listen(SimpleNamespace(channel_id=11, message_id=99, guild_id=42))
        async with asyncio.timeout(1):
            while True:
                if "99" in adapter._held_deletes:
                    break
                await asyncio.sleep(0)
        held = ctx.admit_inbound.await_count
        await listen(SimpleNamespace(channel_id=11, message_id=99, guild_id=42))
        assert "99" in adapter._held_deletes

        # The request settles without applying; the held notice admits once.
        release.set()
        with pytest.raises(AdapterSendError):
            await asyncio.wait_for(delivering, 1)
        async with asyncio.timeout(1):
            await adapter._queue.join()
        assert ctx.admit_inbound.await_count == held + 1
        assert ctx.admit_inbound.await_args.args[0].event_id == (
            "discord:discord_bridge:11:99:delete"
        )
    finally:
        release.set()
        if delivering is not None and not delivering.done():
            delivering.cancel()
            await asyncio.gather(delivering, return_exceptions=True)
        await adapter.stop()


async def test_successful_delete_keeps_its_held_echo_suppressed(gateway):
    """A relay request that succeeds keeps suppressing the held notice.

    The claim of a performed delete is never released, so a notice that
    arrived while the request was still in flight stays held: it was the
    relay's own echo, and no later release can resurrect it.
    """
    import hikari

    bot, _ = gateway
    ctx = context()
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(ctx)
    listen = bot.listeners[hikari.GuildMessageDeleteEvent]
    reached = asyncio.Event()
    release = asyncio.Event()

    async def pending(*args: object, **kwargs: object) -> None:
        reached.set()
        await release.wait()

    bot.rest.delete_message.side_effect = pending
    delivering: asyncio.Task[object] | None = None
    try:
        delivering = asyncio.create_task(
            adapter.deliver(
                RenderingResult("source", "discord_bridge", "11", {"delete": "77"})
            )
        )
        # Wait for the request to be in flight before dispatching the echo,
        # so the notice provably arrives while the claim is still pending:
        # the reservation is remembered before the request leaves, and the
        # listener holds the notice before it returns.
        await asyncio.wait_for(reached.wait(), 1)
        assert "77" in adapter._relay_deleted
        await listen(SimpleNamespace(channel_id=11, message_id=77, guild_id=42))
        assert "77" in adapter._held_deletes
        assert ctx.admit_inbound.await_count == 0
        release.set()
        await asyncio.wait_for(delivering, 1)
        async with asyncio.timeout(1):
            await adapter._queue.join()
        # The echo arrived before the response; it is held, not admitted,
        # and repeats stay held while the performed claim lives on.
        assert ctx.admit_inbound.await_count == 0
        assert "77" in adapter._held_deletes
        await listen(SimpleNamespace(channel_id=11, message_id=77, guild_id=42))
        async with asyncio.timeout(1):
            await adapter._queue.join()
        assert ctx.admit_inbound.await_count == 0
    finally:
        release.set()
        if delivering is not None and not delivering.done():
            delivering.cancel()
            await asyncio.gather(delivering, return_exceptions=True)
        await adapter.stop()


async def test_pending_delete_reservations_survive_memory_flood(gateway):
    """A pending claim and its held notice stay outside eviction's reach.

    The bounded delete memory evicts settled reservations only: a slow
    relay delete whose target's notice arrived while the request was in
    flight keeps its claim and its notice through eviction pressure, so
    the outcome that settles it unapplied still admits the moderator's
    deletion instead of losing it.
    """
    import hikari
    from medre.core.contracts import AdapterSendError

    from medre.adapters.discord.adapter import _RELAY_DELETE_MEMORY
    from medre.adapters.discord.session import DeleteNotSubmitted

    bot, _ = gateway
    ctx = context()
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(ctx)
    listen = bot.listeners[hikari.GuildMessageDeleteEvent]
    release = asyncio.Event()

    async def delete_for(channel, message_id):
        if str(message_id) == "99":
            await release.wait()
            raise DeleteNotSubmitted("Discord Gateway is disconnected")
        return True

    adapter._session.delete_message = AsyncMock(side_effect=delete_for)
    delivering: asyncio.Task[object] | None = None
    try:
        delivering = asyncio.create_task(
            adapter.deliver(
                RenderingResult("source", "discord_bridge", "11", {"delete": "99"})
            )
        )
        async with asyncio.timeout(1):
            while True:
                if "99" in adapter._relay_deleted:
                    break
                await asyncio.sleep(0)
        # The moderator's delete arrives while the relay's request is
        # pending: it is held as a possible echo, not admitted.
        await listen(SimpleNamespace(channel_id=11, message_id=99, guild_id=42))
        assert "99" in adapter._held_deletes

        # Settled reservations flood the memory: the pending target and its
        # held notice survive every eviction, at the oldest settled
        # reservation's expense.
        base = 10_000
        for offset in range(_RELAY_DELETE_MEMORY):
            await adapter.deliver(
                RenderingResult(
                    "source", "discord_bridge", "11", {"delete": str(base + offset)}
                )
            )
        assert "99" in adapter._relay_deleted
        assert "99" in adapter._held_deletes
        assert len(adapter._relay_deleted) == _RELAY_DELETE_MEMORY
        assert str(base) not in adapter._relay_deleted
        held = ctx.admit_inbound.await_count

        # The request settles without applying; the held notice admits.
        release.set()
        with pytest.raises(AdapterSendError):
            await asyncio.wait_for(delivering, 1)
        async with asyncio.timeout(1):
            await adapter._queue.join()
        assert ctx.admit_inbound.await_count == held + 1
        assert ctx.admit_inbound.await_args.args[0].event_id == (
            "discord:discord_bridge:11:99:delete"
        )
    finally:
        release.set()
        if delivering is not None and not delivering.done():
            delivering.cancel()
            await asyncio.gather(delivering, return_exceptions=True)
        await adapter.stop()


async def test_non_message_404s_never_claim_a_missing_target(gateway):
    """Only Discord code 10008 may diagnose an absent message.

    Unknown Channel is the same NotFoundError class, but it does not
    establish that the message is gone; both the reaction and the first
    edit must answer a sanitized refusal instead of the missing-message
    diagnosis.
    """
    import hikari

    bot, _ = gateway
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(context())
    try:
        unknown_channel = hikari.NotFoundError(
            "http://loopback",
            {},
            b'{"code": 10003, "message": "Unknown Channel"}',
            message="Unknown Channel",
            code=10003,
        )
        bot.rest.add_reaction.side_effect = unknown_channel
        with pytest.raises(AdapterPermanentError, match="rejected the reaction"):
            await adapter.deliver(
                RenderingResult(
                    "source",
                    "discord_bridge",
                    "11",
                    {"reaction": "👍", "reaction_target": "18446744073709551615"},
                )
            )
        bot.rest.add_reaction.side_effect = None

        bot.rest.edit_message.side_effect = unknown_channel
        with pytest.raises(AdapterPermanentError, match="rejected the edit"):
            await adapter.deliver(
                RenderingResult(
                    "source",
                    "discord_bridge",
                    "11",
                    {"text": "Replacement body", "edit": "18446744073709551615"},
                )
            )
        bot.rest.edit_message.side_effect = None
    finally:
        await adapter.stop()


async def test_edit_retry_refusal_keeps_acceptance_unknown(gateway, monkeypatch):
    import hikari

    bot, _ = gateway
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(context())
    try:
        monkeypatch.setattr("medre.adapters.discord.session.REST_RETRY_DELAY", 0.0)
        result = RenderingResult(
            "source",
            "discord_bridge",
            "11",
            {"text": "Replacement body", "edit": "18446744073709551615"},
        )
        # A definite refusal on the first attempt stays terminal.
        bot.rest.edit_message.side_effect = hikari.ForbiddenError(
            "http://loopback", {}, b"denied"
        )
        with pytest.raises(AdapterPermanentError, match="rejected the edit"):
            await adapter.deliver(result)
        assert bot.rest.edit_message.await_count == 1

        # A retryable failure followed by a definite refusal leaves the
        # first submission's outcome unknown: the raw refusal re-raises into
        # the unknown-acceptance mapping instead of claiming a rejection.
        bot.rest.edit_message.side_effect = [
            hikari.InternalServerError("http://loopback", 500, {}, b"boom"),
            hikari.ForbiddenError("http://loopback", {}, b"denied"),
        ]
        with pytest.raises(AdapterPermanentError, match="acceptance is unknown"):
            await adapter.deliver(result)
        assert bot.rest.edit_message.await_count == 3

        # A 404 on the retry leaves the outcome unknown too: the target's
        # absence proves nothing about a request that may already have
        # applied, so it joins the unknown-acceptance mapping. A 404 on the
        # first attempt stays the terminal missing-target refusal.
        gone = hikari.NotFoundError(
            "http://loopback",
            {},
            b'{"code": 10008, "message": "Unknown Message"}',
            message="Unknown Message",
            code=10008,
        )
        bot.rest.edit_message.side_effect = [
            hikari.InternalServerError("http://loopback", 500, {}, b"boom"),
            gone,
        ]
        with pytest.raises(AdapterPermanentError, match="acceptance is unknown"):
            await adapter.deliver(result)
        assert bot.rest.edit_message.await_count == 5
        bot.rest.edit_message.side_effect = gone
        with pytest.raises(AdapterPermanentError, match="no longer exists"):
            await adapter.deliver(result)
        assert bot.rest.edit_message.await_count == 6

        # Any 404 on the retry keeps the outcome unknown, not just the
        # missing-message code: Unknown Channel after a retryable first
        # attempt proves nothing about a submission that may already have
        # applied. The first-attempt refusal stays terminal below.
        unknown_channel = hikari.NotFoundError(
            "http://loopback",
            {},
            b'{"code": 10003, "message": "Unknown Channel"}',
            message="Unknown Channel",
            code=10003,
        )
        bot.rest.edit_message.side_effect = [
            hikari.InternalServerError("http://loopback", 500, {}, b"boom"),
            unknown_channel,
        ]
        with pytest.raises(AdapterPermanentError, match="acceptance is unknown"):
            await adapter.deliver(result)
        assert bot.rest.edit_message.await_count == 8
        bot.rest.edit_message.side_effect = unknown_channel
        with pytest.raises(AdapterPermanentError, match="rejected the edit"):
            await adapter.deliver(result)
        assert bot.rest.edit_message.await_count == 9
    finally:
        await adapter.stop()


async def test_same_target_edits_serialize_their_rest_attempts(gateway, monkeypatch):
    import hikari

    bot, _ = gateway
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(context())
    try:
        monkeypatch.setattr("medre.adapters.discord.session.REST_RETRY_DELAY", 0.05)
        sequence: list[str] = []

        async def edit_rest(channel, message_id, text):
            sequence.append(f"begin:{text}")
            if text == "A" and sequence.count("begin:A") == 1:
                raise hikari.InternalServerError("http://loopback", 500, {}, b"boom")
            sequence.append(f"ok:{text}")

        bot.rest.edit_message.side_effect = edit_rest
        results = (
            RenderingResult(
                "source",
                "discord_bridge",
                "11",
                {"text": "A", "edit": "18446744073709551615"},
            ),
            RenderingResult(
                "source",
                "discord_bridge",
                "11",
                {"text": "B", "edit": "18446744073709551615"},
            ),
        )
        await asyncio.gather(*(adapter.deliver(result) for result in results))
        # The second edit's REST call waits out the first edit's whole retry
        # cycle: no attempt of B interleaves between A's two attempts.
        assert sequence == ["begin:A", "begin:A", "ok:A", "begin:B", "ok:B"]
        # The waiter-counted gate entry pruned itself once both edits left.
        assert adapter._edit_gates == {}
    finally:
        await adapter.stop()


async def test_reaction_readd_after_removal_mints_a_new_event(gateway):
    """A re-added reaction is a new Gateway event and keeps its own identity.

    The event digest names one identity per (actor, key, removals-observed)
    state: a replayed addition collapses onto the original, but an add after
    a remove must not — without the observed removal the second addition
    would be dropped as a duplicate of the first.
    """
    import hikari

    bot, _ = gateway
    ctx = context()
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(ctx)
    add_listener = bot.listeners[hikari.GuildReactionAddEvent]
    remove_listener = bot.listeners[hikari.GuildReactionDeleteEvent]

    def add():
        return SimpleNamespace(
            channel_id=11,
            message_id=51,
            user_id=73,
            guild_id=42,
            member=None,
            emoji_name="\U0001f44d",
            emoji_id=None,
            is_animated=False,
            is_burst=False,
        )

    def remove():
        return SimpleNamespace(
            channel_id=11,
            message_id=51,
            user_id=73,
            guild_id=42,
            emoji_name="\U0001f44d",
            emoji_id=None,
            is_burst=False,
        )

    async def drain():
        async with asyncio.timeout(1):
            await adapter._queue.join()

    try:
        await add_listener(add())
        await drain()
        first = ctx.admit_inbound.await_args.args[0].event_id
        # A replay of the same addition collapses onto one identity.
        await add_listener(add())
        await drain()
        assert ctx.admit_inbound.await_count == 2
        assert ctx.admit_inbound.await_args.args[0].event_id == first

        # Remove, then add again: a new Gateway event with a new identity.
        await remove_listener(remove())
        await add_listener(add())
        await drain()
        assert ctx.admit_inbound.await_count == 3
        assert ctx.admit_inbound.await_args.args[0].event_id != first

        # A static custom mention pairs with its removal by the emoji id
        # the session tracks occurrences under, and the re-add mints a new
        # event.
        def custom_add() -> SimpleNamespace:
            return SimpleNamespace(
                channel_id=11,
                message_id=51,
                user_id=73,
                guild_id=42,
                member=None,
                emoji_name="shake",
                emoji_id=999,
                is_animated=False,
                is_burst=False,
            )

        def custom_remove() -> SimpleNamespace:
            return SimpleNamespace(
                channel_id=11,
                message_id=51,
                user_id=73,
                guild_id=42,
                emoji_name="shake",
                emoji_id=999,
                is_burst=False,
            )

        await add_listener(custom_add())
        await drain()
        custom_first = ctx.admit_inbound.await_args.args[0].event_id
        await remove_listener(custom_remove())
        await add_listener(custom_add())
        await drain()
        assert ctx.admit_inbound.await_count == 5
        assert ctx.admit_inbound.await_args.args[0].event_id != custom_first
    finally:
        await adapter.stop()


async def test_reaction_epoch_survives_memory_eviction(gateway):
    """An evicted removal count never re-issues an earlier identity.

    The bounded epoch memory forgets the entries it evicts; a removal
    re-observed after eviction must resume above every identity the pair
    already used, or the next genuine addition collapses onto its
    predecessor and durable ingress drops it as a replay.
    """
    import hikari

    from medre.adapters.discord.adapter import _REACTION_EPOCH_MEMORY

    bot, _ = gateway
    ctx = context()
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(ctx)
    add_listener = bot.listeners[hikari.GuildReactionAddEvent]
    remove_listener = bot.listeners[hikari.GuildReactionDeleteEvent]

    def add() -> SimpleNamespace:
        return SimpleNamespace(
            channel_id=11,
            message_id=51,
            user_id=73,
            guild_id=42,
            member=None,
            emoji_name="\U0001f44d",
            emoji_id=None,
            is_animated=False,
            is_burst=False,
        )

    def remove(*, user: int = 73, emoji_id: int | None = None) -> SimpleNamespace:
        return SimpleNamespace(
            channel_id=11,
            message_id=51,
            user_id=user,
            guild_id=42,
            emoji_name="\U0001f44d",
            emoji_id=emoji_id,
            is_burst=False,
        )

    async def drain():
        async with asyncio.timeout(1):
            await adapter._queue.join()

    try:
        await add_listener(add())
        await drain()
        await remove_listener(remove())
        await add_listener(add())
        await drain()
        readded = ctx.admit_inbound.await_args.args[0].event_id
        # The tracked pair lives under its exact string key before the
        # fill: the removal record that must not survive is present.
        tracked = ("11", "51", "73", "\U0001f44d")
        assert tracked in adapter._reaction_epochs
        # Other pairs fill the memory until the tracked entry evicts.
        for offset in range(_REACTION_EPOCH_MEMORY):
            await remove_listener(remove(user=1000 + offset, emoji_id=offset + 1))
        assert tracked not in adapter._reaction_epochs
        # The re-observed removal resumes above the identity already used.
        await remove_listener(remove())
        await add_listener(add())
        await drain()
        assert ctx.admit_inbound.await_count == 3
        assert ctx.admit_inbound.await_args.args[0].event_id != readded
    finally:
        await adapter.stop()


async def test_moderator_clears_mint_a_new_identity_for_the_readd(gateway):
    """A re-add after a moderator clear is a new event, not a replay.

    Clearing all reactions — or every instance of one emoji — ends the
    occurrences the clear removed. A member re-adding the same emoji after
    either clear must mint an identity no earlier addition used, and the
    clear itself publishes no canonical removal.
    """
    import hikari

    bot, _ = gateway
    ctx = context()
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(ctx)
    add_listener = bot.listeners[hikari.GuildReactionAddEvent]
    clear_all_listener = bot.listeners[hikari.GuildReactionDeleteAllEvent]
    clear_emoji_listener = bot.listeners[hikari.GuildReactionDeleteEmojiEvent]

    def add() -> SimpleNamespace:
        return SimpleNamespace(
            channel_id=11,
            message_id=51,
            user_id=73,
            guild_id=42,
            member=None,
            emoji_name="\U0001f44d",
            emoji_id=None,
            is_animated=False,
            is_burst=False,
        )

    def clear_all() -> SimpleNamespace:
        return SimpleNamespace(channel_id=11, message_id=51, guild_id=42)

    def clear_emoji(emoji: str = "\U0001f44d") -> SimpleNamespace:
        return SimpleNamespace(
            channel_id=11,
            message_id=51,
            guild_id=42,
            emoji_name=emoji,
            emoji_id=None,
        )

    async def drain():
        async with asyncio.timeout(1):
            await adapter._queue.join()

    try:
        await add_listener(add())
        await drain()
        first = ctx.admit_inbound.await_args.args[0].event_id
        await clear_all_listener(clear_all())
        await drain()
        assert ctx.admit_inbound.await_count == 1
        await add_listener(add())
        await drain()
        assert ctx.admit_inbound.await_count == 2
        recleared = ctx.admit_inbound.await_args.args[0].event_id
        assert recleared != first
        # Clearing another emoji's instances leaves this occurrence alone:
        # the unchanged addition replays onto the identity it already
        # carried instead of minting a second event.
        await clear_emoji_listener(clear_emoji("\u2764\ufe0f"))
        await drain()
        assert ctx.admit_inbound.await_count == 2
        await add_listener(add())
        await drain()
        assert ctx.admit_inbound.await_count == 3
        assert ctx.admit_inbound.await_args.args[0].event_id == recleared
        # Clearing the emoji's own instances advances: the re-add mints
        # an identity neither earlier addition used.
        await clear_emoji_listener(clear_emoji())
        await drain()
        assert ctx.admit_inbound.await_count == 3
        await add_listener(add())
        await drain()
        assert ctx.admit_inbound.await_count == 4
        final = ctx.admit_inbound.await_args.args[0].event_id
        assert final != first
        assert final != recleared
    finally:
        await adapter.stop()


async def test_custom_emoji_occurrences_track_the_emoji_id(gateway):
    """A custom emoji's occurrences pair by id across renames.

    The occurrence identity is the custom emoji id: a removal observed
    after the emoji was renamed pairs with the addition recorded under
    the earlier name, so the re-addition still mints a new identity — and
    a removal that carries only the id, no name, pairs too.
    """
    import hikari

    bot, _ = gateway
    ctx = context()
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(ctx)
    add_listener = bot.listeners[hikari.GuildReactionAddEvent]
    remove_listener = bot.listeners[hikari.GuildReactionDeleteEvent]

    def add(name: str = "shake") -> SimpleNamespace:
        return SimpleNamespace(
            channel_id=11,
            message_id=51,
            user_id=73,
            guild_id=42,
            member=None,
            emoji_name=name,
            emoji_id=999,
            is_animated=False,
            is_burst=False,
        )

    def remove(name: str | None = "hello") -> SimpleNamespace:
        return SimpleNamespace(
            channel_id=11,
            message_id=51,
            user_id=73,
            guild_id=42,
            emoji_name=name,
            emoji_id=999,
            is_burst=False,
        )

    async def drain():
        async with asyncio.timeout(1):
            await adapter._queue.join()

    try:
        await add_listener(add())
        await drain()
        first = ctx.admit_inbound.await_args.args[0].event_id
        assert ctx.admit_inbound.await_args.args[0].payload == {"key": "<:shake:999>"}
        # The removal arrives under the emoji's new name; the record still
        # lands under the id both names shared.
        await remove_listener(remove("hello"))
        assert ("11", "51", "73", "#999") in adapter._reaction_epochs
        await add_listener(add())
        await drain()
        assert ctx.admit_inbound.await_count == 2
        assert ctx.admit_inbound.await_args.args[0].event_id != first
        # A removal carrying only the id pairs with the same occurrence.
        await remove_listener(remove(None))
        await add_listener(add())
        await drain()
        assert ctx.admit_inbound.await_count == 3
        assert ctx.admit_inbound.await_args.args[0].event_id != first
    finally:
        await adapter.stop()


async def test_reaction_identity_after_a_restart_stays_out_of_the_dedup_range(
    gateway,
):
    """A fresh process never re-issues an identity durable dedup holds.

    The epoch memory is not persisted: a restart forgets every removal
    record. The process floor is seeded past every epoch an earlier
    process issued, so a re-addition observed after a restart mints an
    identity the durable deduplication range does not hold instead of
    collapsing onto the pre-restart addition it followed.
    """
    import hikari

    bot, _ = gateway
    ctx = context()
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(ctx)
    add_listener = bot.listeners[hikari.GuildReactionAddEvent]

    def add() -> SimpleNamespace:
        return SimpleNamespace(
            channel_id=11,
            message_id=51,
            user_id=73,
            guild_id=42,
            member=None,
            emoji_name="\U0001f44d",
            emoji_id=None,
            is_animated=False,
            is_burst=False,
        )

    async def drain():
        async with asyncio.timeout(1):
            await adapter._queue.join()

    try:
        await add_listener(add())
        await drain()
        before = ctx.admit_inbound.await_args.args[0].event_id
    finally:
        await adapter.stop()

    # A fresh adapter is the restart: the records are empty and the floor
    # seeds above the earlier process's epochs. The fixture's listener
    # table is re-read so the dispatch reaches the fresh session.
    ctx = context()
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(ctx)
    add_listener = bot.listeners[hikari.GuildReactionAddEvent]
    try:
        await add_listener(add())
        await drain()
        after = ctx.admit_inbound.await_args.args[0].event_id
        assert after != before
    finally:
        await adapter.stop()


async def test_rate_limit_refusal_before_submission_stays_reclaimable(gateway):
    """A rate-limit refusal never seals the delivery as terminal.

    The SDK is configured never to wait a rate limit out in place, so its
    refusal surfaces before any request can leave and maps to a transient
    error carrying retry_after. No terminal feedback is reported: the
    attempt stays reclaimable, and a task cancelled in the window the
    in-place wait used to occupy never commits unknown acceptance over a
    request that never left.
    """
    import hikari
    from hikari.internal import routes as hikari_routes
    from medre.core.contracts import AdapterSendError
    from medre.core.events.delivery import DeliveryAttemptProvenance

    bot, options = gateway
    ctx = context()
    ctx.report_delivery_feedback = AsyncMock(return_value="committed")
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(ctx)
    # The SDK is constructed never to wait a rate limit out in place: the
    # zero maximum is what keeps every rate limit on the immediate-refusal
    # path instead of an in-place wait a cancellation could land in.
    assert options["max_rate_limit"] == 0.0
    try:
        route = hikari_routes.Route("POST", "/channels/{channel}/messages")
        refused = hikari.RateLimitTooLongError(
            route=hikari_routes.CompiledRoute("0", route, "/channels/11/messages"),
            is_global=False,
            retry_after=30.0,
            max_retry_after=0.0,
            reset_at=0.0,
            limit=1,
            period=1.0,
        )
        bot.rest.create_message.side_effect = refused
        provenance = DeliveryAttemptProvenance(
            "source", "plan", "discord_bridge", "11", "outbox", 1, "live"
        )
        result = RenderingResult(
            "source",
            "discord_bridge",
            "11",
            {"text": "hello"},
            attempt_provenance=provenance,
        )
        with pytest.raises(AdapterSendError) as error:
            await adapter.deliver(result)
        assert error.value.retry_after_seconds == 30
        # Nothing was sealed: the attempt stays reclaimable.
        ctx.report_delivery_feedback.assert_not_awaited()
    finally:
        await adapter.stop()


async def test_edit_identity_and_stale_boundary(gateway):
    import hikari

    bot, _ = gateway
    ctx = context()
    adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), "secret"))
    await adapter.start(ctx)
    try:
        listen = bot.listeners[hikari.GuildMessageUpdateEvent]

        def update_for(edited_at, text="Edited body"):
            return SimpleNamespace(
                channel_id=11,
                message_id=51,
                guild_id=42,
                is_bot=False,
                is_webhook=False,
                content=text,
                author=SimpleNamespace(id=73, display_name="Example sender"),
                message=SimpleNamespace(
                    timestamp=datetime.now(UTC),
                    edited_timestamp=edited_at,
                    member=None,
                    author=SimpleNamespace(id=73, display_name="Example sender"),
                    content=text,
                ),
            )

        async def drain():
            async with asyncio.timeout(1):
                await adapter._queue.join()

        instant = (datetime.now(UTC) + timedelta(minutes=5)).replace(microsecond=0)
        # Equivalent offset spellings of one instant decode to one identity:
        # the instant, not its spelling, is the key. Each spelling is its
        # own admission, so the comparison cannot pass on a dropped update.
        spellings = ctx.admit_inbound.await_count
        await listen(update_for(instant.astimezone(UTC)))
        await drain()
        identity = ctx.admit_inbound.await_args.args[0].event_id
        offset = timezone(timedelta(hours=1))
        await listen(update_for(instant.astimezone(offset)))
        await drain()
        assert ctx.admit_inbound.await_count == spellings + 2
        assert ctx.admit_inbound.await_args.args[0].event_id == identity

        # A distinct instant is a distinct identity even for the same body.
        await listen(update_for(instant + timedelta(seconds=1)))
        await drain()
        assert ctx.admit_inbound.await_args.args[0].event_id != identity

        # The stale boundary drops events predating the adapter's start
        # bucket but admits one inside it: a live edit within the startup
        # instant is not backlog.
        start = adapter._start_time
        granularity = adapter._event_timestamp_granularity_us
        bucket_start = start.replace(
            microsecond=(start.microsecond // granularity) * granularity
        )
        before_bucket = ctx.admit_inbound.await_count
        await listen(update_for(bucket_start))
        await drain()
        # The bucket-start update admits on its own: a dropped event cannot
        # pass on the earlier edit's admission or its recorded count.
        assert ctx.admit_inbound.await_count == before_bucket + 1
        admitted = ctx.admit_inbound.await_count
        assert ctx.admit_inbound.await_args.args[0].event_kind == "message.edited"
        await listen(update_for(bucket_start - timedelta(milliseconds=1)))
        await drain()
        assert ctx.admit_inbound.await_count == admitted
    finally:
        await adapter.stop()


async def test_native_operation_wire_shapes_over_loopback(monkeypatch):
    """Edits, deletes, reactions, and typing pulse hit their REST routes
    with the exact wire shapes Discord defines."""
    import json
    import sys
    import zlib
    from base64 import b64encode
    from importlib import import_module

    import hikari
    from aiohttp import web

    bot_id = "123456789012345678"
    token = f"{b64encode(bot_id.encode()).decode()}.fixture.fixture"
    edits = []
    deletes = []
    typing_pulses = []
    reactions = []

    def user(user_id, *, bot=False):
        return {
            "id": user_id,
            "username": "fixture",
            "discriminator": "0",
            "avatar": None,
            "bot": bot,
            "mfa_enabled": False,
            "flags": 0,
        }

    def message(message_id):
        return {
            "id": message_id,
            "channel_id": "11",
            "guild_id": "4",
            "author": user(bot_id, bot=True),
            "content": "Replacement body",
            "timestamp": datetime.now(UTC).isoformat(),
            "edited_timestamp": datetime.now(UTC).isoformat(),
            "tts": False,
            "pinned": False,
            "type": 0,
            "flags": 0,
            "attachments": [],
            "embeds": [],
            "mention_everyone": False,
        }

    async def gateway_settings(request):
        host = request.host
        return web.json_response(
            {
                "url": f"ws://{host}/gateway",
                "shards": 1,
                "session_start_limit": {
                    "total": 10,
                    "remaining": 10,
                    "reset_after": 1000,
                    "max_concurrency": 1,
                },
            }
        )

    async def fetch_channel(request):
        return web.json_response(
            {
                "id": "11",
                "type": 0,
                "guild_id": "4",
                "name": "fixture",
                "permission_overwrites": [],
                "topic": None,
                "position": 0,
            }
        )

    async def edit_message(request):
        assert request.headers["Authorization"] == f"Bot {token}"
        assert request.match_info["message"] == "18446744073709551615"
        edits.append(await request.json())
        return web.json_response(message("18446744073709551615"))

    async def delete_message(request):
        assert request.match_info["message"] == "18446744073709551615"
        deletes.append(request.rel_url.raw_path)
        return web.Response(status=204)

    async def trigger_typing(request):
        typing_pulses.append(request.rel_url.raw_path)
        return web.Response(status=204)

    async def add_reaction(request):
        reactions.append(request.rel_url.raw_path)
        return web.Response(status=204)

    def encode_for(compression):
        if compression == "zlib-stream":
            compressor = zlib.compressobj()

            def deflate(raw):
                return compressor.compress(raw) + compressor.flush(zlib.Z_SYNC_FLUSH)

            return deflate
        assert compression == "zstd-stream"
        module_name = (
            "compression.zstd" if sys.version_info >= (3, 14) else "backports.zstd"
        )
        compressor = import_module(module_name).ZstdCompressor()
        return lambda raw: compressor.compress(raw, compressor.FLUSH_BLOCK)

    async def websocket(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        encode = encode_for(request.query["compress"])

        async def push(payload):
            await ws.send_bytes(encode(json.dumps(payload).encode()))

        await push({"op": 10, "d": {"heartbeat_interval": 30_000}})
        while True:
            frame = await ws.receive()
            hello = json.loads(frame.data)
            if hello["op"] != 1:
                break
            await push({"op": 11, "d": None})
        await push(
            {
                "op": 0,
                "t": "READY",
                "s": 1,
                "d": {
                    "v": 10,
                    "resume_gateway_url": f"ws://{request.host}/gateway",
                    "session_id": "fixture-session",
                    "user": user(bot_id, bot=True),
                    "guilds": [],
                    "application": {"id": bot_id, "flags": 0},
                },
            }
        )
        async for frame in ws:
            if json.loads(frame.data)["op"] == 1:
                await push({"op": 11, "d": None})
        return ws

    server = web.Application()
    server.router.add_get("/gateway/bot", gateway_settings)
    server.router.add_get("/channels/{channel}", fetch_channel)
    server.router.add_patch("/channels/{channel}/messages/{message}", edit_message)
    server.router.add_delete("/channels/{channel}/messages/{message}", delete_message)
    server.router.add_post("/channels/{channel}/typing", trigger_typing)
    server.router.add_put(
        "/channels/{channel}/messages/{message}/reactions/{emoji}/@me", add_reaction
    )
    server.router.add_get("/gateway", websocket)
    runner = web.AppRunner(server, shutdown_timeout=1)
    await runner.setup()
    try:
        await web.TCPSite(runner, "127.0.0.1", 0).start()
        port = runner.addresses[0][1]
        gateway_bot = hikari.GatewayBot

        def loopback_gateway(token, **kwargs):
            return gateway_bot(token, rest_url=f"http://127.0.0.1:{port}", **kwargs)

        monkeypatch.setattr(hikari, "GatewayBot", loopback_gateway)
        adapter = DiscordAdapter(DiscordConfig("discord_bridge", ("11",), token))
        await adapter.start(context())
        try:
            from medre.core.contracts.typing import TypingTarget, TypingUpdate

            edited = await adapter.deliver(
                RenderingResult(
                    "source",
                    "discord_bridge",
                    "11",
                    {"text": "Replacement body", "edit": "18446744073709551615"},
                )
            )
            # In-place edits keep the target's native identity.
            assert edited.native_message_id is None
            # The bot-wide no-mention policy rides the edit exactly as it
            # rides a create.
            assert edits == [
                {"content": "Replacement body", "allowed_mentions": {"parse": []}}
            ]

            deleted = await adapter.deliver(
                RenderingResult(
                    "source", "discord_bridge", "11", {"delete": "18446744073709551615"}
                )
            )
            assert deleted.native_message_id is None
            assert deletes == ["/channels/11/messages/18446744073709551615"]

            await adapter.deliver(
                RenderingResult(
                    "source",
                    "discord_bridge",
                    "11",
                    {
                        "reaction": "\U0001f44d",
                        "reaction_target": "18446744073709551615",
                    },
                )
            )
            # A custom emoji mention is sent as Discord's name:id key; the
            # REST route carries it percent-encoded, never with brackets.
            await adapter.deliver(
                RenderingResult(
                    "source",
                    "discord_bridge",
                    "11",
                    {
                        "reaction": "<a:shake:999>",
                        "reaction_target": "18446744073709551615",
                    },
                )
            )
            assert reactions == [
                "/channels/11/messages/18446744073709551615/reactions/"
                "%F0%9F%91%8D/@me",
                "/channels/11/messages/18446744073709551615/reactions/" "shake:999/@me",
            ]

            await adapter.send_typing(
                TypingUpdate(TypingTarget("discord_bridge", "11"), 10)
            )
            assert typing_pulses == ["/channels/11/typing"]
        finally:
            await adapter.stop()
    finally:
        await runner.cleanup()
