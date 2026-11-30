"""Hikari Gateway and REST boundary."""

import asyncio
import logging
from collections.abc import Callable
from datetime import datetime

import hikari
from medre.core.contracts import AdapterPermanentError, AdapterSendError

from .config import DiscordConfig, parse_channel

START_TIMEOUT = 20
SEND_TIMEOUT = 8
RATE_LIMIT_WAIT = 3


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
        on_message: Callable[[str, str, str, datetime, str, str, str], None],
        logger: logging.Logger,
    ) -> None:
        self._channels = {
            parse_channel(channel) for channel in config.channel_allowlist
        }
        self._ready = False
        self.failed = False
        self._log = logger
        self._watch: asyncio.Task[None] | None = None
        self.bot = hikari.GatewayBot(
            config.bot_token,
            intents=hikari.Intents.MESSAGE_CONTENT | hikari.Intents.GUILD_MESSAGES,
            max_retries=1,
            max_rate_limit=RATE_LIMIT_WAIT,
            banner=None,
            logs=None,
            suppress_optimization_warning=True,
        )
        began = asyncio.Event()

        async def on_started(_: hikari.StartedEvent) -> None:
            began.set()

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
            )

        self._started = began
        self.bot.subscribe(hikari.StartedEvent, on_started)
        self.bot.subscribe(hikari.GuildMessageCreateEvent, on_create)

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

    async def send(self, channel: int, text: str, nonce: str) -> str:
        if not self._ready or not self.connected:
            raise AdapterSendError("Discord Gateway is disconnected")
        try:
            async with asyncio.timeout(SEND_TIMEOUT):
                message = await self.bot.rest.create_message(
                    channel,
                    text,
                    mentions_everyone=False,
                    mentions_reply=False,
                    user_mentions=False,
                    role_mentions=False,
                    nonce=nonce,
                )
        except hikari.RateLimitTooLongError as exc:
            raise AdapterSendError(
                "Discord requested a retry delay", retry_after_seconds=exc.retry_after
            ) from None
        except hikari.ClientHTTPResponseError:
            raise AdapterPermanentError("Discord rejected the message") from None
        except Exception:
            raise AdapterPermanentError(
                "Discord send acceptance is unknown; inspect the channel before replay"
            ) from None
        if message.channel_id != channel or message.id <= 0:
            raise AdapterPermanentError(
                "Discord response did not confirm the requested channel; inspect it before replay"
            )
        return str(message.id)
