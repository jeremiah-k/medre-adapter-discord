"""Discord plain-text ingress and delivery."""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
from datetime import datetime
from typing import TYPE_CHECKING

from medre.core.contracts import (
    AdapterContext,
    AdapterContract,
    AdapterHandoffResult,
    AdapterInfo,
    AdapterPermanentError,
    AdapterRole,
    AdapterSendError,
    DuplicateEventError,
)
from medre.core.contracts.delivery import DeferredHandoffFailed
from medre.core.contracts.typing import TypingActivity, TypingUpdate
from medre.core.events.canonical import CanonicalEvent
from medre.core.ingress.types import DurableIngressDeferredError
from medre.core.rendering.renderer import RenderingResult

from .config import DiscordConfig, parse_channel
from .events import message_event
from .profile import CAPABILITIES, VERSION

if TYPE_CHECKING:
    from .session import DiscordSession

INGRESS_CAPACITY = 128
INGRESS_RETRY_BUDGET = 1.0
INGRESS_RETRY_INTERVAL = 0.05

# One inbound composing pulse is relayed with Discord's own indicator
# lifetime; it expires without a release message.
TYPING_PULSE_SECONDS = 10.0

# A native reply target is a positive Discord snowflake; anything else is a
# malformed payload, not a guessable reference.
_SNOWFLAKE = re.compile(r"[1-9][0-9]{0,19}")
_SNOWFLAKE_MAX = 2**64
_PAYLOAD_KEYS = frozenset({"text", "reply", "reply_must_exist", "mentions_reply"})
_REPLY_FLAGS = ("reply_must_exist", "mentions_reply")


def validate_reply_target(payload: dict[str, object]) -> str | None:
    """Read the native reply snowflake from a rendered payload, or ``None``.

    Raises :class:`AdapterPermanentError` for unexpected payload keys, a
    malformed or non-false reply trio, or non-boolean reply flags; the
    renderer, not delivery, owns that decision.
    """
    foreign = payload.keys() - _PAYLOAD_KEYS
    if foreign:
        raise AdapterPermanentError(
            f"Discord payload carries unexpected keys: {', '.join(sorted(foreign))}"
        )
    reply = payload.get("reply")
    if reply is not None and (
        not isinstance(reply, str)
        or _SNOWFLAKE.fullmatch(reply) is None
        or int(reply) >= _SNOWFLAKE_MAX
    ):
        raise AdapterPermanentError(
            "Discord reply target must be a positive snowflake string"
        )
    for flag in _REPLY_FLAGS:
        value = payload.get(flag)
        if value is not None and not isinstance(value, bool):
            raise AdapterPermanentError(f"Discord {flag} must be a boolean")
    reply_keys = {"reply", *_REPLY_FLAGS}
    present = reply_keys & payload.keys()
    if not present:
        return None
    if present != reply_keys or not isinstance(reply, str):
        raise AdapterPermanentError(
            "Discord reply payload requires reply, reply_must_exist, and mentions_reply"
        )
    if any(payload[flag] is not False for flag in _REPLY_FLAGS):
        raise AdapterPermanentError(
            "Discord reply_must_exist and mentions_reply must be false"
        )
    return reply


def send_nonce(
    result: RenderingResult,
    channel: int,
    text: str,
    reply_target: str | None,
) -> str:
    # A planned send keeps its identity across attempts. Scope the nonce to the
    # exact rendered content and its resolved reply target as well so a changed
    # payload cannot return its predecessor under nonce deduplication.
    identity = json.dumps(
        [
            result.target_adapter,
            channel,
            result.event_id,
            result.delivery_plan_id,
            text,
            reply_target,
        ],
        separators=(",", ":"),
    )
    return hashlib.sha256(identity.encode()).hexdigest()[:25]


class DiscordAdapter(AdapterContract):
    platform = "discord"
    role = AdapterRole.PRESENTATION
    _event_timestamp_granularity_us = 1_000

    def __init__(self, config: DiscordConfig) -> None:
        super().__init__()
        self._config = config.validate()
        self.adapter_id = config.adapter_id
        self._capabilities = CAPABILITIES
        self.ctx: AdapterContext | None = None
        self._session: DiscordSession | None = None
        self._ingress: asyncio.Task[None] | None = None
        self._queue: asyncio.Queue[CanonicalEvent] = asyncio.Queue(INGRESS_CAPACITY)
        self._accepting = False
        self._ingress_error = False
        self._dropped = 0

    async def start(self, ctx: AdapterContext) -> None:
        from .session import DiscordSession, startup_reason

        if self._session is not None:
            raise RuntimeError("Discord session is already started")
        if not self._config.bot_token:
            raise ValueError("Discord bot_token is required")
        if ctx.admit_inbound is None:
            raise RuntimeError("Discord requires MEDRE durable ingress")
        self.ctx = ctx
        self._mark_started(ctx)
        self._ingress_error = False
        self._accepting = True
        try:
            self._session = DiscordSession(
                self._config,
                self._on_message,
                ctx.logger,
                on_typing=self._on_typing,
            )
            await self._session.start()
            self._ingress = asyncio.create_task(
                self._consume(ctx), name=f"discord-ingress:{self.adapter_id}"
            )
        except (Exception, asyncio.CancelledError) as exc:
            try:
                await self.stop(5)
            except Exception:
                ctx.logger.warning("Discord startup resources did not close cleanly")
            if isinstance(exc, asyncio.CancelledError):
                raise
            raise RuntimeError(startup_reason(exc)) from None

    def _on_message(
        self,
        channel: str,
        message_id: str,
        text: str,
        timestamp: datetime,
        guild_id: str,
        author_id: str,
        author_name: str,
        reply_reference: tuple[str, str] | None = None,
    ) -> None:
        if not self._accepting:
            return
        event = message_event(
            self.adapter_id,
            channel=channel,
            message_id=message_id,
            text=text,
            timestamp=timestamp,
            guild_id=guild_id,
            author_id=author_id,
            author_name=author_name,
            reply_reference=reply_reference,
        )
        if self._is_stale_event(event):
            return
        try:
            self._queue.put_nowait(event)
        except asyncio.QueueFull:
            self._dropped += 1

    async def _on_typing(self, channel: str, user_id: str) -> None:
        """Relay one native composing pulse as a transient activity claim."""
        ctx = self.ctx
        if ctx is None or ctx.publish_typing is None or not self._accepting:
            return
        try:
            activity = TypingActivity(channel, user_id, True, TYPING_PULSE_SECONDS)
        except (TypeError, ValueError):
            return
        await ctx.publish_typing(activity)

    async def send_typing(self, update: TypingUpdate) -> None:
        """Apply desired relay-identity activity under native lifecycle guards."""
        session = self._session
        if (
            session is None
            or not self._accepting
            or update.target.adapter_id != self.adapter_id
        ):
            raise AdapterSendError("Discord session is unavailable")
        if update.target.channel_id not in self._config.channel_allowlist:
            raise AdapterPermanentError("Unconfigured Discord typing channel")
        if not update.typing:
            # Discord has no stop-typing endpoint; the indicator expires on
            # its own, so a clear is satisfied without a native call.
            return
        await session.trigger_typing(int(update.target.channel_id))

    async def _consume(self, ctx: AdapterContext) -> None:
        while True:
            event = await self._queue.get()
            try:
                await self._admit_with_backpressure(event)
            except asyncio.CancelledError:
                self._dropped += 1
                raise
            except DuplicateEventError:
                self._ingress_error = False
            except Exception:
                self._dropped += 1
                if not self._ingress_error:
                    ctx.logger.warning("Discord message could not be durably admitted")
                self._ingress_error = True
            else:
                self._ingress_error = False
            finally:
                self._queue.task_done()

    async def _admit_with_backpressure(self, event: CanonicalEvent) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + INGRESS_RETRY_BUDGET
        while True:
            try:
                await self.admit_inbound(event, "live")
                return
            except DurableIngressDeferredError:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    raise
                await asyncio.sleep(min(INGRESS_RETRY_INTERVAL, remaining))

    async def stop(self, timeout: float = 5.0) -> None:
        self._accepting = False
        try:
            async with asyncio.timeout(timeout):
                try:
                    if self._ingress is not None:
                        # Leave time for Gateway cleanup even with backpressure.
                        try:
                            async with asyncio.timeout(timeout - min(timeout / 2, 1.0)):
                                await self._queue.join()
                        except TimeoutError:
                            pass
                finally:
                    try:
                        if self._ingress is not None:
                            self._ingress.cancel()
                            await asyncio.gather(self._ingress, return_exceptions=True)
                            self._ingress = None
                    finally:
                        if self._session is not None:
                            await self._session.close()
                            self._session = None
        except Exception:
            raise RuntimeError("Discord session did not close cleanly") from None
        finally:
            self.ctx = None
            while not self._queue.empty():
                self._queue.get_nowait()
                self._queue.task_done()
                self._dropped += 1

    def startup_info(self) -> dict[str, object]:
        """Report held bot identity and configured scope without SDK calls."""
        facts: dict[str, object] = {
            "allowed_channels": len(self._config.channel_allowlist)
        }
        session = self._session
        if self._accepting and session is not None and session.bot_id is not None:
            facts = {"bot_id": str(session.bot_id), **facts}
        return facts

    async def health_check(self) -> AdapterInfo:
        if not self._accepting or self._session is None:
            health = "unknown"
        elif self._session.failed:
            health = "failed"
        elif self._session.connected and not self._ingress_error:
            health = "healthy"
        else:
            health = "degraded"
        return AdapterInfo(
            self.adapter_id, self.platform, self.role, VERSION, CAPABILITIES, health
        )

    def diagnostics(self) -> dict[str, object]:
        return {
            "dropped_ingress": self._dropped,
            "ingress_admission_error": self._ingress_error,
        }

    async def deliver(self, result: RenderingResult) -> AdapterHandoffResult:
        if result.target_channel not in self._config.channel_allowlist:
            raise AdapterPermanentError(
                "Discord destination must be an allowed channel"
            )
        channel = parse_channel(result.target_channel)
        text = result.payload.get("text")
        limit = CAPABILITIES.max_text_chars
        if (
            not isinstance(text, str)
            or not text.strip()
            or (limit and len(text) > limit)
        ):
            raise AdapterPermanentError(
                "Discord requires one nonempty text message of at most 2000 characters"
            )
        reply_target = validate_reply_target(result.payload)
        if self._session is None or not self._accepting:
            raise AdapterSendError("Discord session is unavailable")
        provenance = result.attempt_provenance
        ctx = self.ctx
        sink = ctx.report_delivery_feedback if ctx is not None else None
        try:
            message_id = await self._session.send(
                channel,
                text,
                send_nonce(result, channel, text, reply_target),
                reply=reply_target,
            )
        except asyncio.CancelledError:
            # The service may have accepted the request before cancellation.
            # Core accepts exact-attempt terminal feedback while in_progress.
            if provenance is not None and sink is not None:
                try:
                    async with asyncio.timeout(1.0):
                        acknowledged = await sink(
                            DeferredHandoffFailed(
                                attempt_provenance=provenance,
                                outcome="permanent_failed",
                                error="Discord send acceptance is unknown after cancellation; inspect before replay",
                            )
                        )
                    if acknowledged != "committed" and ctx is not None:
                        ctx.logger.warning(
                            "Discord cancelled-send checkpoint was not confirmed"
                        )
                except Exception:
                    if ctx is not None:
                        ctx.logger.warning("Discord cancelled-send checkpoint failed")
            raise
        return AdapterHandoffResult(
            native_message_id=message_id,
            native_channel_id=str(channel),
            confirmation_level="remote_service",
        )
