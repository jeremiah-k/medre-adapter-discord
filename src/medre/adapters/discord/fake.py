"""Network-free Discord adapter used by configuration smoke tests."""

from datetime import UTC, datetime
from itertools import count

from medre.core.contracts import (
    AdapterContext,
    AdapterContract,
    AdapterHandoffResult,
    AdapterInfo,
    AdapterPermanentError,
    AdapterRole,
    AdapterSendError,
)
from medre.core.contracts.typing import TypingUpdate
from medre.core.events.canonical import CanonicalEvent
from medre.core.events.kinds import EventKind
from medre.core.rendering.renderer import RenderingResult

from .adapter import validate_destination, validate_native_payload
from .config import SAMPLE_CHANNEL
from .events import fake_event
from .profile import CAPABILITIES, VERSION

# One allocator per adapter id, shared at module scope, feeds ingress and
# delivery: a new fake instance continues its adapter's namespace instead of
# restarting it, so ids minted for one adapter never collide across instances
# and stay unique positive decimals usable as reply targets.
_NATIVE_IDS = {}


def _next_native_id(adapter_id: str) -> str:
    allocator = _NATIVE_IDS.get(adapter_id)
    if allocator is None:
        allocator = _NATIVE_IDS[adapter_id] = count(1)
    return str(next(allocator))


class FakeDiscordAdapter(AdapterContract):
    platform = "discord"
    role = AdapterRole.PRESENTATION

    def __init__(
        self, adapter_id: str, channel_allowlist: tuple[str, ...] = (SAMPLE_CHANNEL,)
    ) -> None:
        super().__init__()
        self.adapter_id = adapter_id
        self.channel_allowlist = channel_allowlist
        self._capabilities = CAPABILITIES
        self.ctx: AdapterContext | None = None
        self.last_typing: TypingUpdate | None = None

    async def send_typing(self, update: TypingUpdate) -> None:
        """Mirror the real adapter's typing lifecycle guards."""
        if self.ctx is None or update.target.adapter_id != self.adapter_id:
            raise AdapterSendError("the Discord fake is unavailable")
        if update.target.channel_id not in self.channel_allowlist:
            raise AdapterPermanentError("Unconfigured Discord typing channel")
        if not update.typing:
            # Discord has no stop-typing endpoint; the real adapter
            # satisfies a clear before any native call, so the fake
            # records nothing for it either.
            return
        self.last_typing = update

    async def start(self, ctx: AdapterContext) -> None:
        self.ctx = ctx
        self._mark_started(ctx)

    async def stop(self, timeout: float = 5.0) -> None:
        self.ctx = None

    async def health_check(self) -> AdapterInfo:
        return AdapterInfo(
            self.adapter_id,
            self.platform,
            self.role,
            VERSION,
            CAPABILITIES,
            "healthy" if self.ctx else "unknown",
        )

    def make_event(
        self,
        *,
        text: str,
        event_kind: str,
        reply_to_native_id: str | None = None,
    ) -> CanonicalEvent:
        if event_kind != EventKind.MESSAGE_TEXT:
            raise ValueError("the Discord fake supports text messages")
        timestamp = self.ctx.clock() if self.ctx else datetime.now(UTC)
        reference = (
            (SAMPLE_CHANNEL, reply_to_native_id)
            if reply_to_native_id is not None
            else None
        )
        return fake_event(
            self.adapter_id,
            text,
            timestamp,
            message_id=_next_native_id(self.adapter_id),
            reply_reference=reference,
        )

    async def deliver(self, result: RenderingResult) -> AdapterHandoffResult:
        if not self.ctx:
            raise AdapterPermanentError("the Discord fake is stopped")
        # Share the real adapter's destination and payload gates so both
        # refuse the same misrouted or malformed deliveries.
        validate_destination(result.target_channel, self.channel_allowlist)
        operation = validate_native_payload(result.payload)
        text = result.payload.get("text")
        if operation is None or operation.kind in ("reply", "edit"):
            limit = CAPABILITIES.max_text_chars
            if (
                not isinstance(text, str)
                or not text.strip()
                or (limit and len(text) > limit)
            ):
                raise AdapterPermanentError(
                    "Discord requires one nonempty text message of at most 2000 characters"
                )
        # A native reaction, edit, or delete leaves its target in place and
        # mints no new native message identity; text-bearing sends mint
        # fresh ids that round-trip as targets.
        if operation is None or operation.kind == "reply":
            native_id = _next_native_id(self.adapter_id)
        else:
            native_id = None
        return AdapterHandoffResult(
            native_message_id=native_id,
            native_channel_id=result.target_channel or SAMPLE_CHANNEL,
            confirmation_level="remote_service",
        )
