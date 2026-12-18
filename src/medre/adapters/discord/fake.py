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
)
from medre.core.events.canonical import CanonicalEvent
from medre.core.events.kinds import EventKind
from medre.core.rendering.renderer import RenderingResult

from .adapter import validate_reply_target
from .config import SAMPLE_CHANNEL
from .events import fake_event
from .profile import CAPABILITIES, VERSION


class FakeDiscordAdapter(AdapterContract):
    platform = "discord"
    role = AdapterRole.PRESENTATION

    def __init__(self, adapter_id: str) -> None:
        super().__init__()
        self.adapter_id = adapter_id
        self._capabilities = CAPABILITIES
        self.ctx: AdapterContext | None = None
        # One allocator feeds ingress and delivery so a fake's own IDs never
        # collide and stay unique positive decimals reusable as reply targets.
        self._native_ids = count(1)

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
            message_id=str(next(self._native_ids)),
            reply_reference=reference,
        )

    async def deliver(self, result: RenderingResult) -> AdapterHandoffResult:
        if not self.ctx:
            raise AdapterPermanentError("the Discord fake is stopped")
        # Share the real adapter's reply-payload gate so both refuse the same
        # malformed payloads.
        validate_reply_target(result.payload)
        return AdapterHandoffResult(
            native_message_id=str(next(self._native_ids)),
            native_channel_id=result.target_channel or SAMPLE_CHANNEL,
            confirmation_level="remote_service",
        )
