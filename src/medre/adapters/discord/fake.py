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
from medre.core.events import EventKind
from medre.core.events.attachments import AttachmentDescriptor
from medre.core.events.canonical import CanonicalEvent
from medre.core.rendering.renderer import RenderingResult

from .adapter import (
    attachment_descriptor_from_event_payload,
    deliver_retained_attachment,
    validate_attachment_caption,
    validate_destination,
    validate_native_payload,
    validate_text_body,
)
from .config import SAMPLE_CHANNEL
from .events import fake_event, file_event
from .profile import CAPABILITIES, VERSION

# One allocator per adapter id, shared at module scope, feeds ingress and
# delivery: a new fake instance continues its adapter's namespace instead of
# restarting it, so ids minted for one adapter never collide across instances
# and stay unique positive decimals usable as reply targets.
_NATIVE_IDS = {}

# The delivery history is a bounded observation surface, like every family
# fake's tracking lists: it records the measured facts of each seam-driven
# load, never the verified byte payloads themselves.
_MAX_DELIVERED_ATTACHMENTS = 1000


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
        # Measured facts of the retained attachment loads the fake performed
        # for delivery — content reference, filename, and measured byte
        # length — recorded so parity tests can assert the same seam-driven
        # load the real adapter performs before any upload. The verified
        # bytes stay in the seam's bounded retention; the fake retains no
        # byte copies and caps this history.
        self.delivered_attachments: list[dict[str, object]] = []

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
        attachment: tuple[bytes, str] | None = None,
    ) -> CanonicalEvent:
        timestamp = self.ctx.clock() if self.ctx else datetime.now(UTC)
        reference = (
            (SAMPLE_CHANNEL, reply_to_native_id)
            if reply_to_native_id is not None
            else None
        )
        message_id = _next_native_id(self.adapter_id)
        if event_kind == EventKind.MESSAGE_TEXT:
            if attachment is not None:
                raise ValueError("a Discord text message carries no attachment")
            return fake_event(
                self.adapter_id,
                text,
                timestamp,
                message_id=message_id,
                reply_reference=reference,
            )
        if event_kind == EventKind.MESSAGE_FILE:
            if attachment is None:
                raise ValueError("a Discord file message carries attachment bytes")
            data, filename = attachment
            descriptor = AttachmentDescriptor(
                kind="file", filename=filename, size_bytes=len(data)
            )
            return file_event(
                self.adapter_id,
                channel=SAMPLE_CHANNEL,
                message_id=message_id,
                text=text,
                timestamp=timestamp,
                guild_id="1",
                author_id="2",
                author_name="Example sender",
                attachment=descriptor.to_declared_payload(),
                native_attachment_id=None,
                attachment_count=1,
                reply_reference=reference,
            )
        raise ValueError("the Discord fake supports text and file messages only")

    async def deliver(self, result: RenderingResult) -> AdapterHandoffResult:
        # Share the real adapter's destination and payload gates so both
        # refuse the same misrouted or malformed deliveries — ahead of the
        # availability verdict, exactly like the real adapter, so a
        # malformed payload keeps its permanent refusal even when the fake
        # is stopped.
        validate_destination(result.target_channel, self.channel_allowlist)
        operation = validate_native_payload(result.payload)
        attachment_ref = result.payload.get("attachment")
        text = result.payload.get("text")
        if operation is None or operation.kind == "reply":
            if attachment_ref is not None:
                validate_attachment_caption(text)
            else:
                validate_text_body(text)
        elif operation.kind == "edit":
            validate_text_body(text)
        else:
            text = None
        if self.ctx is None:
            # A stopped fake mirrors the stopped real adapter's send
            # contract: a send that never left is transient for every
            # operation core may reschedule, and terminal for an edit — a
            # retried older edit could overwrite a newer edit already
            # applied to the target.
            raise AdapterSendError(
                "the Discord fake is stopped",
                transient=operation is None or operation.kind != "edit",
            )
        # A native reaction, edit, or delete leaves its target in place and
        # mints no new native message identity; text-bearing sends — with or
        # without an attachment — mint fresh ids that round-trip as targets.
        if operation is None or operation.kind == "reply":
            if attachment_ref is not None:
                descriptor = attachment_descriptor_from_event_payload(result.payload)

                async def record(data: bytes) -> None:
                    self.delivered_attachments.append(
                        {
                            "content_ref": descriptor.content_ref,
                            "filename": descriptor.filename,
                            "size_bytes": len(data),
                        }
                    )
                    del self.delivered_attachments[:-_MAX_DELIVERED_ATTACHMENTS]

                await deliver_retained_attachment(
                    self.ctx, result.event_id, descriptor.content_ref or "", record
                )
            native_id = _next_native_id(self.adapter_id)
        else:
            native_id = None
        return AdapterHandoffResult(
            native_message_id=native_id,
            native_channel_id=result.target_channel or SAMPLE_CHANNEL,
            confirmation_level="remote_service",
        )
