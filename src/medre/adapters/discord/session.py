"""Hikari Gateway and REST boundary."""

import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import datetime

import hikari
from aiohttp import ClientConnectionError
from hikari.messages import MessageReferenceType
from medre.core.contracts import AdapterPermanentError, AdapterSendError

from .adapter import NativeAttachment, custom_emoji_parts
from .config import DiscordConfig, parse_channel

START_TIMEOUT = 20
SEND_TIMEOUT = 8
# The maximum in-place rate-limit wait is zero: hikari would otherwise
# sleep inside the REST call before any request leaves, and a delivery
# task cancelled during that wait can only seal unknown acceptance over a
# submission that never happened. A zero maximum makes every rate limit
# surface at once as RateLimitTooLongError — raised before the wire, and
# mapped to a transient error carrying retry_after so core reschedules
# the attempt instead.
RATE_LIMIT_WAIT = 0.0
REST_RETRY_DELAY = 1.0
RETRYABLE_HTTP_STATUSES = frozenset((500, 502, 503, 504))

# Discord's error code for an absent message target; other 404 codes identify
# a different missing resource and never establish the message's state.
UNKNOWN_MESSAGE_CODE = 10008


def attachment_chunks(
    item: hikari.messages.Attachment,
) -> Callable[[], AsyncIterator[bytes]]:
    """Bind one hikari attachment's CDN body as a bounded chunk source.

    The stream context closes with the generator, so a refusal mid-read or
    a cancelled transfer never leaks an open CDN response.
    """

    async def chunks() -> AsyncIterator[bytes]:
        async with item.stream() as reader:
            async for chunk in reader:
                yield chunk

    return chunks


class _RestLogSanitizer(logging.Filter):
    """Rewrite SDK REST log records that carry Discord's payload text.

    Hikari logs its rate-limit warnings with the raw ``message`` field of
    Discord's 429 body, and it logs before comparing the requested delay
    with its configured maximum — so the record fires whether the SDK
    waits or refuses and raises. Those records are rewritten to the one
    operational fact both paths share. Below warning level its REST
    logger emits the raw HTTP request and response records, headers and
    bodies included, so those records are dropped before propagation
    delivers them to diagnostics.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        if record.msg.startswith("rate limited"):
            record.msg = "Discord rate limited a REST request"
            record.args = ()
        elif record.levelno < logging.WARNING:
            return False
        return True


def _install_rest_log_sanitizer() -> None:
    rest_logger = logging.getLogger("hikari.rest")
    if not any(isinstance(f, _RestLogSanitizer) for f in rest_logger.filters):
        rest_logger.addFilter(_RestLogSanitizer())


class DeleteRefused(AdapterPermanentError):
    """Discord answered a delete with a refusal, so nothing was removed."""


class DeleteNotSubmitted(AdapterSendError):
    """Discord did not apply the delete, so nothing was removed.

    Raised for a disconnected Gateway, where no request leaves, and for a
    definitive rate-limit refusal, where the DELETE may already have
    reached Discord and been refused without being applied. A caller may
    release this attempt's own echo reservation: nothing landed, and an
    earlier or concurrent operation's reservation is not affected.
    """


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
            [
                str,
                str,
                str,
                datetime,
                str,
                str,
                str,
                tuple[str, str] | None,
                tuple[NativeAttachment, ...],
            ],
            None,
        ],
        logger: logging.Logger,
        on_typing: Callable[[str, str, datetime], Awaitable[None]] | None = None,
        on_reaction: (
            Callable[[str, str, str, str | None, str, str], None] | None
        ) = None,
        on_edit: (
            Callable[[str, str, str, datetime, str, str, str | None], None] | None
        ) = None,
        on_delete: Callable[[str, str, str], None] | None = None,
    ) -> None:
        _install_rest_log_sanitizer()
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

        def native_attachments(
            message: hikari.Message,
        ) -> tuple[NativeAttachment, ...]:
            # Message Content intent gates attachment fields on guild
            # messages; the relay requires that intent, so a message that
            # arrives without its attachment list is indistinguishable from
            # one that carries none.
            attachments: list[NativeAttachment] = []
            for item in message.attachments or ():
                duration = item.duration
                attachments.append(
                    NativeAttachment(
                        native_id=str(item.id),
                        filename=(
                            item.filename
                            if isinstance(item.filename, str) and item.filename
                            else None
                        ),
                        mime_type=(
                            item.media_type
                            if isinstance(item.media_type, str) and item.media_type
                            else None
                        ),
                        size=(
                            item.size
                            if isinstance(item.size, int)
                            and not isinstance(item.size, bool)
                            else None
                        ),
                        width=item.width,
                        height=item.height,
                        duration_ms=(
                            round(duration * 1000)
                            if isinstance(duration, (int, float))
                            and not isinstance(duration, bool)
                            else None
                        ),
                        chunks=attachment_chunks(item),
                    )
                )
            return tuple(attachments)

        async def on_create(event: hikari.GuildMessageCreateEvent) -> None:
            if (
                not self._ready
                or int(event.channel_id) not in self._channels
                or event.is_bot
                or event.is_webhook
            ):
                return
            message = event.message
            attachments = native_attachments(message)
            content = event.content
            if not content and not attachments:
                return
            member = message.member
            on_message(
                str(event.channel_id),
                str(event.message_id),
                content or "",
                message.timestamp,
                str(event.guild_id),
                str(event.author.id),
                member.display_name if member else event.author.display_name,
                reply_reference(event),
                attachments,
            )

        async def on_typing_event(event: hikari.GuildTypingEvent) -> None:
            # One composing actor per event; other bots and the relay's own
            # identity are never re-published even if the Gateway ever echoes
            # them. The start instant travels with the pulse so a replayed
            # event whose lifetime already expired is never published as a
            # fresh indicator.
            if not self._ready or int(event.channel_id) not in self._channels:
                return
            if (
                on_typing is None
                or event.member.is_bot
                or (self._self_id is not None and int(event.user_id) == self._self_id)
            ):
                return
            await on_typing(str(event.channel_id), str(event.user_id), event.timestamp)

        def reaction_token(event: hikari.GuildReactionAddEvent) -> str | None:
            # The presentation token: a Unicode character or a custom
            # <:name:id>/<a:name:id> mention. A custom id without a name has
            # no mention to present, so the id form stands in instead of
            # dropping a real reaction; unknown Unicode shapes are still
            # dropped rather than guessed.
            if event.emoji_id is None:
                name = event.emoji_name
                return name if isinstance(name, str) and name.strip() else None
            name = event.emoji_name
            if isinstance(name, str) and name:
                return f"<{'a' if event.is_animated else ''}:{name}:{event.emoji_id}>"
            return f"#{event.emoji_id}"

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

        async def on_update(event: hikari.GuildMessageUpdateEvent) -> None:
            # A canonical edit needs the edited body and its edit instant;
            # bot and webhook edits, embed/pin lazy updates, and the relay's
            # own echoes are not content edits. Partial updates deserialize
            # absent fields as hikari's UNDEFINED, so the instant and the
            # author are checked by type, never by presence alone.
            if not self._ready or int(event.channel_id) not in self._channels:
                return
            if on_edit is None or event.is_bot or event.is_webhook:
                return
            message = event.message
            if not isinstance(message.edited_timestamp, datetime):
                return
            content = message.content
            if not isinstance(content, str) or not content.strip():
                return
            author = message.author
            if author is hikari.undefined.UNDEFINED or (
                self._self_id is not None and int(author.id) == self._self_id
            ):
                return
            member = message.member
            on_edit(
                str(event.channel_id),
                str(event.message_id),
                content,
                message.edited_timestamp,
                str(event.guild_id),
                str(author.id),
                member.display_name if member else author.display_name,
            )

        async def on_delete_event(event: hikari.GuildMessageDeleteEvent) -> None:
            # Bulk clears are a separate event and stay unmapped.
            if not self._ready or int(event.channel_id) not in self._channels:
                return
            if on_delete is None:
                return
            on_delete(str(event.channel_id), str(event.message_id), str(event.guild_id))

        self._started = began
        self.bot.subscribe(hikari.StartedEvent, on_started)
        self.bot.subscribe(hikari.GuildMessageCreateEvent, on_create)
        self.bot.subscribe(hikari.GuildTypingEvent, on_typing_event)
        self.bot.subscribe(hikari.GuildReactionAddEvent, on_reaction_add)
        self.bot.subscribe(hikari.GuildMessageUpdateEvent, on_update)
        self.bot.subscribe(hikari.GuildMessageDeleteEvent, on_delete_event)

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
        returned for core to persist as an outbound ref. A custom emoji
        mention travels as Discord's ``name:id`` REST form, never as the
        raw angle-bracket token.
        """
        if not self._ready or not self.connected:
            raise AdapterSendError("Discord Gateway is disconnected")
        try:
            async with asyncio.timeout(SEND_TIMEOUT):
                parts = custom_emoji_parts(emoji)
                if parts is not None:
                    name, emoji_id = parts
                    await self.bot.rest.add_reaction(
                        channel, int(message_id), name, emoji_id=emoji_id
                    )
                else:
                    await self.bot.rest.add_reaction(channel, int(message_id), emoji)
        except hikari.RateLimitTooLongError as exc:
            raise AdapterSendError(
                "Discord requested a retry delay",
                retry_after_seconds=exc.retry_after,
            ) from None
        except hikari.NotFoundError as exc:
            if exc.code != UNKNOWN_MESSAGE_CODE:
                raise AdapterPermanentError("Discord rejected the reaction") from None
            raise AdapterPermanentError(
                "Discord cannot react to a message that no longer exists"
            ) from None
        except hikari.ClientHTTPResponseError:
            raise AdapterPermanentError("Discord rejected the reaction") from None
        except Exception:
            raise AdapterPermanentError(
                "Discord reaction acceptance is unknown; inspect the channel before replay"
            ) from None

    async def edit_message(self, channel: int, message_id: str, text: str) -> None:
        """Replace a message body; the outcome is never retried automatically.

        The edit keeps the target's native identity, so nothing is returned
        for core to persist as an outbound ref. Every failure this method
        raises is permanent at this adapter — a retried older edit could
        overwrite a newer edit already applied to the target, so core never
        reschedules one. The one internal retry runs inside the caller's
        same-target gate; a definite refusal on the first attempt is
        terminal, and the same refusal after that internal retry leaves the
        earlier submission's outcome unknown.
        """
        if not self._ready or not self.connected:
            raise AdapterSendError(
                "Discord Gateway is disconnected; the edit was not submitted",
                transient=False,
            )
        try:
            async with asyncio.timeout(SEND_TIMEOUT):
                for retry in (False, True):
                    try:
                        await self.bot.rest.edit_message(channel, int(message_id), text)
                        break
                    except hikari.RateLimitTooLongError as exc:
                        if retry:
                            raise AdapterSendError(
                                "Discord edit acceptance is unknown; inspect the channel before replay",
                                transient=False,
                                retry_after_seconds=exc.retry_after,
                            ) from None
                        # The refusal surfaced before any request left, so
                        # nothing was applied — and the edit still ends here:
                        # an automatic retry could apply this older body over
                        # a newer edit that landed in between.
                        raise AdapterSendError(
                            "Discord refused the edit behind a rate limit before"
                            " submission; edits are not retried automatically",
                            transient=False,
                            retry_after_seconds=exc.retry_after,
                        ) from None
                    except hikari.NotFoundError as exc:
                        if retry:
                            # A retry runs only after a retryable first
                            # attempt, which may already have applied; any
                            # 404 now proves nothing about that submission's
                            # outcome, whatever resource Discord names.
                            raise
                        if exc.code != UNKNOWN_MESSAGE_CODE:
                            # Only Unknown Message establishes the target's
                            # absence; any other 404 is a refusal that says
                            # nothing about the message.
                            raise AdapterPermanentError(
                                "Discord rejected the edit"
                            ) from None
                        raise AdapterPermanentError(
                            "Discord cannot edit a message that no longer exists"
                        ) from None
                    except hikari.ClientHTTPResponseError:
                        if retry:
                            # A retryable first attempt may already have
                            # applied, so a refusal now proves nothing.
                            raise
                        raise AdapterPermanentError(
                            "Discord rejected the edit"
                        ) from None
                    except hikari.HTTPError as exc:
                        retryable = (
                            isinstance(exc, hikari.HTTPResponseError)
                            and exc.status in RETRYABLE_HTTP_STATUSES
                        ) or isinstance(
                            exc.__cause__, (TimeoutError, ClientConnectionError)
                        )
                        if retry or not retryable:
                            raise
                    await asyncio.sleep(REST_RETRY_DELAY)
                else:
                    raise AssertionError(
                        "both Discord edit attempts exited without an outcome"
                    )
        except AdapterSendError:
            raise
        except Exception:
            raise AdapterPermanentError(
                "Discord edit acceptance is unknown; inspect the channel before replay"
            ) from None

    async def delete_message(self, channel: int, message_id: str) -> bool:
        """Remove a message; report whether Discord performed the delete.

        The delete keeps the target's native identity, so nothing is
        returned for core to persist as an outbound ref. A disconnected
        Gateway raises :class:`DeleteNotSubmitted` before any request
        leaves, and a definitive rate-limit refusal raises it with the
        delete unapplied even when Discord received the request, so the
        caller can release its own echo reservation without touching an
        earlier one. Only Discord's Unknown Message response establishes an
        already-absent target; any other 404 refuses the delete without
        establishing where the message went.
        """
        if not self._ready or not self.connected:
            raise DeleteNotSubmitted("Discord Gateway is disconnected")
        try:
            async with asyncio.timeout(SEND_TIMEOUT):
                await self.bot.rest.delete_message(channel, int(message_id))
        except hikari.NotFoundError as exc:
            if exc.code != UNKNOWN_MESSAGE_CODE:
                raise DeleteRefused("Discord rejected the delete") from None
            return False
        except hikari.RateLimitTooLongError as exc:
            raise DeleteNotSubmitted(
                "Discord requested a retry delay before the delete",
                retry_after_seconds=exc.retry_after,
            ) from None
        except hikari.ClientHTTPResponseError:
            raise DeleteRefused("Discord rejected the delete") from None
        except Exception:
            raise AdapterPermanentError(
                "Discord delete acceptance is unknown; inspect the channel before replay"
            ) from None
        return True

    async def send(
        self,
        channel: int,
        text: str,
        nonce: str,
        *,
        reply: str | None = None,
        attachment: tuple[bytes, str, str | None] | None = None,
        timeout: float | None = SEND_TIMEOUT,
    ) -> str:
        if not self._ready or not self.connected:
            raise AdapterSendError("Discord Gateway is disconnected")
        try:
            if timeout is None:
                # The caller owns the deadline: the attachment upload leg
                # runs under the adapter's transfer budget, which already
                # bounds the load and the wire call together.
                message = await self._create_message(
                    channel, text, nonce, reply, attachment
                )
            else:
                async with asyncio.timeout(timeout):
                    message = await self._create_message(
                        channel, text, nonce, reply, attachment
                    )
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
        self,
        channel: int,
        text: str,
        nonce: str,
        reply: str | None = None,
        attachment: tuple[bytes, str, str | None] | None = None,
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
                if attachment is not None:
                    # Raw retained bytes upload as one multipart file whose
                    # name and media type come from the canonical descriptor,
                    # never from a regenerated or source-URL-derived name.
                    data, filename, mimetype = attachment
                    kwargs["attachment"] = hikari.files.Bytes(
                        data, filename, mimetype=mimetype
                    )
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
