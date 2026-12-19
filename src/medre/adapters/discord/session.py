"""Hikari Gateway and REST boundary."""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from datetime import datetime

import hikari
from aiohttp import ClientConnectionError
from hikari.messages import MessageReferenceType
from medre.core.contracts import AdapterPermanentError, AdapterSendError

from .config import DiscordConfig, parse_channel

START_TIMEOUT = 20
SEND_TIMEOUT = 8
RATE_LIMIT_WAIT = 3
REST_RETRY_DELAY = 1.0
RETRYABLE_HTTP_STATUSES = frozenset((500, 502, 503, 504))


def startup_reason(exc: Exception) -> str:
    if isinstance(exc, hikari.GatewayServerClosedConnectionError) and exc.code == 4014:
        return (
            "Discord rejected Message Content intent; enable it in the Developer Portal"
        )
    if isinstance(exc, (ValueError, hikari.UnauthorizedError)):
        return "Discord rejected the bot token; check the configured credential"
    if isinstance(exc, (hikari.ForbiddenError, hikari.NotFoundError)):
        return "Discord cannot access an allowed channel; check channel IDs and permissions"
    if isinstance(exc, AdapterPermanentError):
        return str(exc)
    return "Discord Gateway or channel validation did not complete"


class DiscordSession:
    def __init__(
        self,
        config: DiscordConfig,
        on_message: Callable[
            [str, str, str, datetime, str, str, str, tuple[str, str] | None], None
        ],
        logger: logging.Logger,
        on_typing: Callable[[str, str], Awaitable[None]] | None = None,
        on_reaction: (
            Callable[[str, str, str, str | None, str, str], None] | None
        ) = None,
    ) -> None:
        self._channels = {
            parse_channel(channel) for channel in config.channel_allowlist
        }
        self._ready = False
        self._self_id: int | None = None
        self.failed = False
        self._log = logger
        self._watch: asyncio.Task[None] | None = None
        # Typing and reaction events ride non-privileged intents; no
        # Developer Portal toggle beyond Message Content is required.
        self.bot = hikari.GatewayBot(
            config.bot_token,
            intents=(
                hikari.Intents.MESSAGE_CONTENT
                | hikari.Intents.GUILD_MESSAGES
                | hikari.Intents.GUILD_MESSAGE_REACTIONS
                | hikari.Intents.GUILD_MESSAGE_TYPING
            ),
            max_retries=0,
            max_rate_limit=RATE_LIMIT_WAIT,
            banner=None,
            logs=None,
            suppress_optimization_warning=True,
        )
        began = asyncio.Event()

        async def on_started(_: hikari.StartedEvent) -> None:
            began.set()

        def reply_reference(
            event: hikari.GuildMessageCreateEvent,
        ) -> tuple[str, str] | None:
            # A typed reply reference only; referenced-message content is never
            # quoted or re-embedded here.
            reference = event.message.message_reference
            if reference is not None:
                if (
                    reference.type != MessageReferenceType.DEFAULT
                    or reference.id is None
                ):
                    return None
                return str(reference.channel_id), str(reference.id)
            referenced = event.message.referenced_message
            if referenced is not None:
                return str(referenced.channel_id), str(referenced.id)
            return None

        async def on_create(event: hikari.GuildMessageCreateEvent) -> None:
            if (
                not self._ready
                or int(event.channel_id) not in self._channels
                or event.is_bot
                or event.is_webhook
                or not event.content
            ):
                return
            member = event.message.member
            on_message(
                str(event.channel_id),
                str(event.message_id),
                event.content,
                event.message.timestamp,
                str(event.guild_id),
                str(event.author.id),
                member.display_name if member else event.author.display_name,
                reply_reference(event),
            )

        async def on_typing_event(event: hikari.GuildTypingEvent) -> None:
            # One composing actor per event; other bots and the relay's own
            # identity are never re-published even if the Gateway ever echoes
            # them.
            if not self._ready or int(event.channel_id) not in self._channels:
                return
            if (
                on_typing is None
                or event.member.is_bot
                or (self._self_id is not None and int(event.user_id) == self._self_id)
            ):
                return
            await on_typing(str(event.channel_id), str(event.user_id))

        def reaction_token(event: hikari.GuildReactionAddEvent) -> str | None:
            # The exact Discord emoji token: a Unicode character or a custom
            # <:name:id>/<a:name:id> mention. Unknown shapes are dropped
            # rather than guessed.
            if event.emoji_id is None:
                name = event.emoji_name
                return name if isinstance(name, str) and name.strip() else None
            name = event.emoji_name
            if not isinstance(name, str) or not name:
                return None
            return f"<{'a' if event.is_animated else ''}:{name}:{event.emoji_id}>"

        async def on_reaction_add(event: hikari.GuildReactionAddEvent) -> None:
            if not self._ready or int(event.channel_id) not in self._channels:
                return
            member = event.member
            if (
                on_reaction is None
                or (member is not None and member.is_bot)
                or (self._self_id is not None and int(event.user_id) == self._self_id)
            ):
                return
            token = reaction_token(event)
            if token is None:
                return
            member = event.member
            on_reaction(
                str(event.channel_id),
                str(event.message_id),
                str(event.user_id),
                member.display_name if member else None,
                str(event.guild_id),
                token,
            )

        self._started = began
        self.bot.subscribe(hikari.StartedEvent, on_started)
        self.bot.subscribe(hikari.GuildMessageCreateEvent, on_create)
        self.bot.subscribe(hikari.GuildTypingEvent, on_typing_event)
        self.bot.subscribe(hikari.GuildReactionAddEvent, on_reaction_add)

    @property
    def bot_id(self) -> int | None:
        """The public identity observed during startup, never from the token."""
        return self._self_id

    async def start(self) -> None:
        async with asyncio.timeout(START_TIMEOUT):
            await self.bot.start(check_for_updates=False)
            await self._started.wait()
            for channel_id in sorted(self._channels):
                channel = await self.bot.rest.fetch_channel(channel_id)
                if channel.type != hikari.ChannelType.GUILD_TEXT:
                    raise AdapterPermanentError(
                        f"Discord channel {channel_id} must be a guild text channel"
                    )
        me = self.bot.get_me()
        self._self_id = int(me.id) if me is not None else None
        self._ready = True
        self._watch = asyncio.create_task(self._watch_gateway(), name="discord-gateway")

    @property
    def connected(self) -> bool:
        return (
            self._ready
            and bool(self.bot.shards)
            and all(shard.is_connected for shard in self.bot.shards.values())
        )

    async def _watch_gateway(self) -> None:
        try:
            await self.bot.join()
        except Exception as exc:
            self._log.warning("%s", startup_reason(exc))
        finally:
            if self._ready:
                self.failed = True
                self._ready = False

    async def close(self) -> None:
        self._ready = False
        if self._watch is not None:
            self._watch.cancel()
            await asyncio.gather(self._watch, return_exceptions=True)
        if self.bot.is_alive:
            await self.bot.close()

    async def trigger_typing(self, channel: int) -> None:
        """Pulse the channel's typing indicator; it expires on its own.

        Refusals are sanitized and terminal, mapped like every sibling REST
        method; the runtime counts typing failures without surface noise.
        """
        if not self._ready or not self.connected:
            raise AdapterSendError("Discord Gateway is disconnected")
        try:
            async with asyncio.timeout(SEND_TIMEOUT):
                await self.bot.rest.trigger_typing(channel)
        except hikari.RateLimitTooLongError as exc:
            raise AdapterSendError(
                "Discord requested a retry delay",
                retry_after_seconds=exc.retry_after,
            ) from None
        except hikari.NotFoundError:
            raise AdapterPermanentError(
                "Discord cannot pulse typing in a channel that no longer exists"
            ) from None
        except hikari.ClientHTTPResponseError:
            raise AdapterPermanentError(
                "Discord rejected the typing indicator"
            ) from None
        except Exception:
            raise AdapterPermanentError(
                "Discord typing acceptance is unknown"
            ) from None

    async def add_reaction(self, channel: int, message_id: str, emoji: str) -> None:
        """Attach one emoji to a message; duplicates are accepted by Discord.

        The reaction carries no native message identity, so nothing is
        returned for core to persist as an outbound ref.
        """
        if not self._ready or not self.connected:
            raise AdapterSendError("Discord Gateway is disconnected")
        try:
            async with asyncio.timeout(SEND_TIMEOUT):
                await self.bot.rest.add_reaction(channel, int(message_id), emoji)
        except hikari.RateLimitTooLongError as exc:
            raise AdapterSendError(
                "Discord requested a retry delay",
                retry_after_seconds=exc.retry_after,
            ) from None
        except hikari.NotFoundError:
            raise AdapterPermanentError(
                "Discord cannot react to a message that no longer exists"
            ) from None
        except hikari.ClientHTTPResponseError:
            raise AdapterPermanentError("Discord rejected the reaction") from None
        except Exception:
            raise AdapterPermanentError(
                "Discord reaction acceptance is unknown; inspect the channel before replay"
            ) from None

    async def send(
        self, channel: int, text: str, nonce: str, *, reply: str | None = None
    ) -> str:
        if not self._ready or not self.connected:
            raise AdapterSendError("Discord Gateway is disconnected")
        try:
            async with asyncio.timeout(SEND_TIMEOUT):
                message = await self._create_message(channel, text, nonce, reply)
        except AdapterSendError:
            raise
        except Exception:
            raise AdapterPermanentError(
                "Discord send acceptance is unknown; inspect the channel before replay"
            ) from None
        if message.channel_id != channel or message.id <= 0:
            raise AdapterPermanentError(
                "Discord response did not confirm the requested channel; inspect it before replay"
            )
        return str(message.id)

    async def _create_message(
        self, channel: int, text: str, nonce: str, reply: str | None = None
    ) -> hikari.Message:
        for retry in (False, True):
            try:
                kwargs: dict[str, object] = {
                    "mentions_everyone": False,
                    "mentions_reply": False,
                    "user_mentions": False,
                    "role_mentions": False,
                    "nonce": nonce,
                }
                if reply is not None:
                    # A vanished target degrades to a plain message instead of
                    # failing the send.
                    kwargs["reply"] = int(reply)
                    kwargs["reply_must_exist"] = False
                return await self.bot.rest.create_message(channel, text, **kwargs)
            except hikari.RateLimitTooLongError as exc:
                if retry:
                    raise AdapterSendError(
                        "Discord send acceptance is unknown; inspect the channel before replay",
                        transient=False,
                        retry_after_seconds=exc.retry_after,
                    ) from None
                raise AdapterSendError(
                    "Discord requested a retry delay",
                    retry_after_seconds=exc.retry_after,
                ) from None
            except hikari.ClientHTTPResponseError:
                if retry:
                    raise
                raise AdapterPermanentError("Discord rejected the message") from None
            except hikari.HTTPError as exc:
                retryable = (
                    isinstance(exc, hikari.HTTPResponseError)
                    and exc.status in RETRYABLE_HTTP_STATUSES
                ) or isinstance(exc.__cause__, (TimeoutError, ClientConnectionError))
                if retry or not retryable:
                    raise
            # A retry uses the same nonce. A later refusal does not establish
            # whether Discord acted on the first submission.
            await asyncio.sleep(REST_RETRY_DELAY)
        raise AssertionError("both Discord send attempts exited without an outcome")
