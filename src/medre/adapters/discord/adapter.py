"""Discord plain-text ingress and delivery."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import re
import unicodedata
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any, Literal, TypeVar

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
from medre.core.events.attachments import (
    AttachmentDescriptor,
    AttachmentDescriptorError,
    attachment_descriptor_from_event_payload,
)
from medre.core.events.canonical import CanonicalEvent
from medre.core.ingress import (
    AttachmentContentUnavailableError,
    AttachmentRuntimeSeam,
    AttachmentTransferPermitTimeoutError,
    InboundAttachmentContent,
)
from medre.core.ingress.types import DurableIngressDeferredError
from medre.core.rendering.renderer import RenderingResult
from msgspec.structs import replace as replace_event

from .config import DiscordConfig, parse_channel
from .events import delete_event, edit_event, file_event, message_event, reaction_event
from .profile import CAPABILITIES, VERSION

if TYPE_CHECKING:
    from .session import DiscordSession

INGRESS_CAPACITY = 128
INGRESS_RETRY_BUDGET = 1.0
INGRESS_RETRY_INTERVAL = 0.05

# Gateway delete events carry no author, so the relay remembers the native
# ids its own delete operations touched; the echo never becomes an event.
_RELAY_DELETE_MEMORY = 256

# One inbound composing pulse is relayed with Discord's own indicator
# lifetime; it expires without a release message.
TYPING_PULSE_SECONDS = 10.0


# A native relation target is a positive Discord snowflake; anything else is a
# malformed payload, not a guessable reference.
_SNOWFLAKE = re.compile(r"[1-9][0-9]{0,19}")
_SNOWFLAKE_MAX = 2**64
_REPLY_FLAGS = ("reply_must_exist", "mentions_reply")
# Each payload is exactly one closed operation shape; the renderer emits one
# of these sets and nothing else passes the shared gate. An attachment rides
# the message-create operation: it may carry a caption alone, with the reply
# trio, or neither — never a reaction or a mutation, which touch an existing
# message in place.
_PLAIN_KEYS = frozenset({"text"})
_REPLY_KEYS = frozenset({"text", "reply", *_REPLY_FLAGS})
_REACTION_KEYS = frozenset({"reaction", "reaction_target"})
_EDIT_KEYS = frozenset({"text", "edit"})
_DELETE_KEYS = frozenset({"delete"})
_FILE_KEYS = frozenset({"attachment"})
_PAYLOAD_KEYS = (
    _PLAIN_KEYS | _REPLY_KEYS | _REACTION_KEYS | _EDIT_KEYS | _DELETE_KEYS | _FILE_KEYS
)
_OPERATION_KEYS: dict[str, frozenset[str]] = {
    "reply": _REPLY_KEYS,
    "reaction": _REACTION_KEYS,
    "edit": _EDIT_KEYS,
    "delete": _DELETE_KEYS,
}

# A reaction key travels verbatim as a Discord emoji token; anything
# carrying layout bytes is not an emoji and never reaches the wire.
_EMOJI_TOKEN_MAX_CHARS = 128


_MEDIA_KIND_PREFIXES = (("image", "image"), ("audio", "audio"), ("video", "video"))


def attachment_kind(mime_type: object) -> str:
    """Map a Discord media type onto the canonical attachment kind.

    Discord declares the media type on every attachment; a missing or
    unrecognized type stays an opaque file instead of guessing a media
    kind the bytes never claimed.
    """
    if isinstance(mime_type, str):
        for prefix, kind in _MEDIA_KIND_PREFIXES:
            if mime_type.startswith(prefix + "/"):
                return kind
    return "file"


class AttachmentFetchRefused(Exception):
    """One bounded attachment transfer refused with a canonical reason.

    The canonical reason doubles as the descriptor-only ``unavailable_reason``
    the inbound admission records; the adapter maps it, never the underlying
    SDK or CDN exception text.
    """

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def declared_descriptor(attachment: "NativeAttachment") -> AttachmentDescriptor:
    """Build the wire-declared descriptor for one native attachment."""
    return AttachmentDescriptor(
        kind=attachment_kind(attachment.mime_type),
        filename=attachment.filename,
        mime_type=attachment.mime_type,
        size_bytes=attachment.size,
        width=attachment.width,
        height=attachment.height,
        duration_ms=attachment.duration_ms,
    )


class NativeAttachment:
    """One native message attachment before canonical decode.

    ``chunks`` is a bounded byte source provided by the SDK boundary; the
    adapter owns the transfer decision and never assumes the bytes exist
    until the source returned them inside the configured budget.
    """

    __slots__ = (
        "native_id",
        "filename",
        "mime_type",
        "size",
        "width",
        "height",
        "duration_ms",
        "chunks",
    )

    def __init__(
        self,
        *,
        native_id: str | None,
        filename: str | None,
        mime_type: str | None,
        size: int | None,
        width: int | None,
        height: int | None,
        duration_ms: int | None,
        chunks: Callable[[], AsyncIterator[bytes]],
    ) -> None:
        self.native_id = native_id
        self.filename = filename
        self.mime_type = mime_type
        self.size = size
        self.width = width
        self.height = height
        self.duration_ms = duration_ms
        self.chunks = chunks


@dataclass(frozen=True, slots=True)
class _InboundWork:
    """One queued inbound decode: its event and its pending transfer."""

    event: CanonicalEvent
    attachment: NativeAttachment | None = None
    descriptor: AttachmentDescriptor | None = None


class _EditGate:
    """One edit target's lock and its explicit waiter count.

    Entries live in the adapter's per-target map only while a task holds the
    lock or waits for it; the releaser prunes an entry once the last waiter
    has left and the lock is unlocked, so idle targets accumulate no locks.
    No private asyncio state is read, and a cancelled waiter leaves the
    counts consistent.
    """

    __slots__ = ("lock", "waiters")

    def __init__(self) -> None:
        self.lock = asyncio.Lock()
        self.waiters = 0


@dataclass(frozen=True, slots=True)
class NativeOperation:
    """One native payload operation carried by a rendered payload."""

    kind: Literal["reply", "reaction", "edit", "delete"]
    target: str
    key: str | None = None


def snowflake_target(value: object) -> str | None:
    """Return *value* when it is a positive Discord snowflake string."""
    if (
        not isinstance(value, str)
        or _SNOWFLAKE.fullmatch(value) is None
        or int(value) >= _SNOWFLAKE_MAX
    ):
        return None
    return value


_CUSTOM_EMOJI = re.compile(r"<a?:(?P<name>[A-Za-z0-9_]{1,32}):(?P<id>[0-9]{1,20})>")


def custom_emoji_parts(token: str) -> tuple[str, int] | None:
    """Split a custom emoji mention into its REST name and id, or ``None``.

    Discord's reaction endpoint accepts a custom emoji only as its
    ``name:id`` key, so callers convert the ``<:name:id>`` mention before
    the wire; passing the mention verbatim would quote its angle brackets.
    The captured id must be a positive snowflake: an out-of-range number
    is not a Discord emoji and never selects the native reaction path.
    """
    match = _CUSTOM_EMOJI.fullmatch(token)
    if match is None or snowflake_target(match["id"]) is None:
        return None
    return match["name"], int(match["id"])


# Unicode emoji live almost entirely in the symbol categories. VS16 completes
# text-presentation sequences, the enclosing keycap completes the ASCII-base
# keycap emoji (1️⃣, #️⃣, *️⃣), and ZWJ joins multi-codepoint emoji; letter and
# number code points in other scripts are text, never reaction keys. The
# modifier-symbol category counts only as its emoji members — the skin-tone
# and hair modifiers — never as the bare ASCII spacing symbols it also
# carries. A handful of emoji live outside the symbol categories entirely —
# the math-category arrow and the punctuation- and letter-category
# interrobang and information marks — and count as emoji only in their
# fully-qualified VS16 form, never as the bare text symbols.
_EMOJI_BASE_CATEGORIES = frozenset({"So"})
_EMOJI_QUALIFIED_BASES = frozenset("\u2194\u203c\u2049\u2139")
_EMOJI_MODIFIER_CODEPOINTS = frozenset(
    [*range(0x1F3FB, 0x1F400), *range(0x1F9B0, 0x1F9B4)]
)
_KEYCAP_BASE = "0123456789#*"
# A flag emoji is a pair of regional indicators: each indicator is one
# symbol code point, and the pair travels as one Discord reaction.
_REGIONAL_INDICATORS = frozenset(chr(cp) for cp in range(0x1F1E6, 0x1F200))


def is_discord_emoji_token(key: object) -> bool:
    """Return whether *key* is renderable as one Discord reaction emoji.

    Discord attaches Unicode emoji (symbol code points, optionally joined by
    VS16, completed as keycap sequences, completed as the fully-qualified
    form of the arrow, interrobang, and information marks, ZWJ-joined
    into one multi-codepoint emoji, or one regional-indicator pair
    forming a flag) and custom ``<:name:id>`` tokens;
    whitespace, control, or surrogate bytes, non-symbol script text such as
    ``你好``, bare text symbols like the math arrow, bare ASCII reaction
    codes like ``+1``, and a second symbol standing beside an unjoined
    first one fail before the wire.
    """
    if not isinstance(key, str) or not key or len(key) > _EMOJI_TOKEN_MAX_CHARS:
        return False
    # Custom mentions go through the same parser the REST call uses, so
    # the token gate and the wire agree on which ids are real snowflakes.
    if custom_emoji_parts(key) is not None:
        return True
    has_symbol = False
    # Whether the last base ended with a ZWJ, so the next base continues
    # the same emoji instead of starting a second one.
    joined = False
    # Whether one regional indicator has opened an uncompleted pair.
    flag_open = False
    index = 0
    while index < len(key):
        char = key[index]
        if char in _KEYCAP_BASE and key[index + 1 : index + 3] == "\ufe0f\u20e3":
            # The ASCII base is emoji only together with its variation
            # selector and enclosing keycap.
            if has_symbol and not joined:
                return False
            has_symbol, joined = True, False
            index += 3
            continue
        if char in _EMOJI_QUALIFIED_BASES and key[index + 1 : index + 2] == "\ufe0f":
            # Bases outside the symbol categories are emoji only together
            # with their variation selector.
            if has_symbol and not joined:
                return False
            has_symbol, joined = True, False
            index += 2
            continue
        if char in _REGIONAL_INDICATORS:
            # A flag is exactly two regional indicators: the first opens
            # the pair, the second completes it, and a third indicator
            # starts a second emoji instead of joining the pair.
            if flag_open:
                flag_open = False
            elif has_symbol:
                return False
            else:
                flag_open = True
            has_symbol, joined = True, False
            index += 1
            continue
        if char.isspace() or unicodedata.category(char) in {"Cc", "Cs", "Zl", "Zp"}:
            return False
        category = unicodedata.category(char)
        if category in _EMOJI_BASE_CATEGORIES:
            # One token is one complete emoji sequence: a second symbol is
            # a separate emoji unless a ZWJ joins it to the previous base.
            if has_symbol and not joined:
                return False
            has_symbol, joined = True, False
            if (
                char == "\U0001f3f4"
                and "\U000e0020" <= key[index + 1 : index + 2] <= "\U000e007f"
            ):
                # The black flag base opens the RGI emoji tag sequences: a
                # run of tag characters closed by the cancel tag names one
                # subdivision flag (England, Scotland, Wales, and the
                # cancel-tag black flag). A run without its cancel tag, or
                # carrying any byte other than a tag character before the
                # cancel, is not an emoji and keeps the token invalid.
                run = key[index + 1 :]
                end = run.find("\U000e007f")
                if end == -1 or any(
                    not ("\U000e0020" <= c <= "\U000e007e") for c in run[:end]
                ):
                    return False
                index += 1 + end + 1
                continue
        elif ord(char) in _EMOJI_MODIFIER_CODEPOINTS:
            # A skin-tone or hair modifier extends the current sequence.
            joined = False
        elif char == "\u200d":
            if not has_symbol:
                return False
            joined = True
        elif char == "\ufe0f":
            joined = False
        else:
            # An enclosing keycap completes only the ASCII-base keycap
            # sequence above; beside any other base it is punctuation
            # bytes, not a reaction, and the token keeps its prose form.
            return False
        index += 1
    return has_symbol and not joined and not flag_open


def validate_destination(target_channel: object, allowlist: tuple[str, ...]) -> None:
    """Refuse a delivery destination outside the configured channel allowlist.

    Shared by the real adapter and the offline fake so both refuse the same
    misrouted destinations.
    """
    if target_channel not in allowlist:
        raise AdapterPermanentError("Discord destination must be an allowed channel")


def validate_native_payload(payload: dict[str, object]) -> NativeOperation | None:
    """Read the one native operation from a rendered payload, or ``None``.

    Raises :class:`AdapterPermanentError` for keys outside the payload's one
    operation shape, a malformed operation shape, or a non-false reply trio;
    the renderer, not delivery, owns that decision.
    """
    foreign = payload.keys() - _PAYLOAD_KEYS
    if foreign:
        raise AdapterPermanentError(
            f"Discord payload carries unexpected keys: {', '.join(sorted(foreign))}"
        )
    if "attachment" in payload:
        validate_retained_attachment(payload["attachment"])
    operations = [
        key for key in ("reply", "reaction", "edit", "delete") if key in payload
    ]
    reply = payload.get("reply")
    if reply is not None and snowflake_target(reply) is None:
        raise AdapterPermanentError(
            "Discord reply target must be a positive snowflake string"
        )
    for flag in _REPLY_FLAGS:
        value = payload.get(flag)
        if value is not None and not isinstance(value, bool):
            raise AdapterPermanentError(f"Discord {flag} must be a boolean")
    if not operations:
        extra = payload.keys() - _PLAIN_KEYS - _FILE_KEYS
        if extra:
            if extra <= set(_REPLY_FLAGS):
                raise AdapterPermanentError(
                    "Discord reply payload requires reply, reply_must_exist, and mentions_reply"
                )
            raise AdapterPermanentError(
                "Discord plain-text payload carries unexpected keys: "
                + ", ".join(sorted(extra))
            )
        return None
    if len(operations) > 1:
        raise AdapterPermanentError(
            "Discord payload carries one native operation, not several"
        )
    operation = operations[0]
    allowed = _OPERATION_KEYS[operation]
    if operation == "reply" and "attachment" in payload:
        allowed = allowed | _FILE_KEYS
    extra = payload.keys() - allowed
    if extra:
        raise AdapterPermanentError(
            f"Discord {operation} payload carries unexpected keys: "
            + ", ".join(sorted(extra))
        )
    if operation == "reply":
        if "attachment" in payload:
            required = {"reply", *_REPLY_FLAGS}
            if not required <= payload.keys() or not isinstance(reply, str):
                raise AdapterPermanentError(
                    "Discord reply payload requires reply, reply_must_exist, and mentions_reply"
                )
        elif payload.keys() != _REPLY_KEYS or not isinstance(reply, str):
            raise AdapterPermanentError(
                "Discord reply payload requires reply, reply_must_exist, and mentions_reply"
            )
        if any(payload[flag] is not False for flag in _REPLY_FLAGS):
            raise AdapterPermanentError(
                "Discord reply_must_exist and mentions_reply must be false"
            )
        return NativeOperation("reply", reply)
    if operation in ("edit", "delete"):
        return validate_mutation_target(payload, operation)
    if "reaction" not in payload or "reaction_target" not in payload:
        raise AdapterPermanentError(
            "Discord reaction payload requires reaction and reaction_target"
        )
    key = payload["reaction"]
    if not is_discord_emoji_token(key):
        raise AdapterPermanentError(
            "Discord reaction key must be a bounded emoji token without whitespace"
        )
    target = snowflake_target(payload["reaction_target"])
    if target is None:
        raise AdapterPermanentError(
            "Discord reaction target must be a positive snowflake string"
        )
    return NativeOperation("reaction", target, key=key)


def validate_text_body(text: object) -> None:
    """Refuse a body that cannot serve as a Discord text message.

    Shared by the real adapter and the offline fake so an edit-specific
    change can never make the fake accept a payload the real adapter
    rejects. Text rules are SDK-free by design.
    """
    limit = CAPABILITIES.max_text_chars
    if not isinstance(text, str) or not text.strip() or (limit and len(text) > limit):
        raise AdapterPermanentError(
            "Discord requires one nonempty text message of at most 2000 characters"
        )


def validate_mutation_target(payload: dict[str, object], op: str) -> NativeOperation:
    """Validate one edit/delete target; the payload carries no other keys."""
    target = snowflake_target(payload.get(op))
    if target is None:
        raise AdapterPermanentError(
            f"Discord {op} target must be a positive snowflake string"
        )
    if op == "delete" and "text" in payload:
        raise AdapterPermanentError("Discord delete payload carries no text")
    if op == "edit" and not isinstance(payload.get("text"), str):
        raise AdapterPermanentError(
            "Discord edit payload requires edit and a text replacement body"
        )
    return NativeOperation(op, target)


def send_nonce(
    result: RenderingResult,
    channel: int,
    text: str,
    reply_target: str | None,
    attachment_ref: str | None = None,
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
            attachment_ref,
        ],
        separators=(",", ":"),
    )
    return hashlib.sha256(identity.encode()).hexdigest()[:25]


async def _release_after_read(
    read_task: asyncio.Future[Any],
    permit_cm: contextlib.AbstractAsyncContextManager[None],
) -> None:
    """Release one transfer permit only after its stalled read stops.

    The deadline or a cancellation cuts the waiter, not the worker: this
    reaper keeps the permit held until the actual read finishes, so the
    concurrency limit still counts the read that is still running and no
    replacement read can start in its place.
    """
    try:
        await read_task
    except Exception:  # nosec B110 - the stalled result is discarded
        pass
    finally:
        await permit_cm.__aexit__(None, None, None)


# Reapers that keep a transfer permit held while a stalled blob read
# drains past its deadline. Strong references only: asyncio keeps weak
# ones and would drop a running task.
_STALLED_READS: set[asyncio.Task[None]] = set()


def _reap_after_read(read_task: asyncio.Future[Any], permit_cm: Any) -> None:
    """Hand one held permit to a reaper until the actual read stops."""
    reaper = asyncio.ensure_future(_release_after_read(read_task, permit_cm))
    reaper.add_done_callback(_STALLED_READS.discard)
    _STALLED_READS.add(reaper)


_T = TypeVar("_T")


async def deliver_retained_attachment(
    ctx: AdapterContext | None,
    event_id: str,
    content_ref: str,
    send: Callable[[bytes], Awaitable[_T]],
) -> _T:
    """Deliver retained attachment bytes through the runtime seam.

    The runtime seam owns the transfer budgets: one bounded permit bounds
    concurrency across the whole runtime and the configured transfer
    deadline bounds the load and the send together — the upload counts
    against the same budget as its fetch, and ``send`` runs inside that
    span as the only wire step. Refusals are permanent when the content
    can never come back (policy disabled, association missing, blob gone,
    integrity failed, a measured length beyond the current per-attachment
    ceiling) and transient when the transfer only ran out of budget before
    the wire (permits, a deadline that expired during the load). The load
    is re-checked against the current cap because the content access
    verifies association and integrity, never the limit: retained content
    admitted under a larger cap can outlive a reduced one, and the
    descriptor's declared size is not the authority. A deadline that
    expired after ``send`` was entered may have put the multipart request
    on the wire, so it classifies as permanent acceptance-unknown —
    replaying would post a second message, because the nonce is advisory —
    while one that expired before it stays transient. Shared by the real
    adapter and the fake.
    """
    seam = ctx.attachments if ctx is not None else None
    if seam is None or not seam.policy.enabled:
        raise AdapterPermanentError(
            "Discord attachment delivery requires the runtime attachment policy to be enabled"
        )
    entered_send = False

    async def send_once(data: bytes) -> _T:
        nonlocal entered_send
        # Set only once the call may have put the request on the wire — the
        # same post-wire distinction the cancellation arm of the real send
        # draws with its submitted flag.
        entered_send = True
        return await send(data)

    permit_cm = seam.permits.acquire()
    held = False
    try:
        await permit_cm.__aenter__()
        held = True
        load_task = asyncio.ensure_future(
            seam.content.load_for_event(event_id, content_ref)
        )
        async with asyncio.timeout(seam.policy.transfer_timeout_seconds):
            try:
                stored = await asyncio.shield(load_task)
            except asyncio.CancelledError:
                # The deadline or a shutdown cancellation cut the waiter,
                # not the load: the worker keeps draining past this wait,
                # so the permit must keep counting the stalled transfer —
                # hand it to a reaper that releases only once the actual
                # load stops.
                held = False
                _reap_after_read(load_task, permit_cm)
                raise
            # The measured length is the authority a descriptor can
            # never override, and this refusal lands before the send:
            # nothing reached the wire, so it is permanent, never
            # acceptance-unknown.
            if len(stored.data) > seam.policy.max_attachment_bytes:
                raise AdapterPermanentError(
                    "Discord attachment content exceeds the configured"
                    " per-attachment byte ceiling"
                ) from None
            return await send_once(stored.data)
    except AttachmentContentUnavailableError as exc:
        raise AdapterPermanentError(
            f"Discord attachment content is unavailable: {exc.reason}"
        ) from None
    except AttachmentTransferPermitTimeoutError:
        raise AdapterSendError(
            "Discord attachment transfer could not acquire a permit"
        ) from None
    except TimeoutError:
        if entered_send:
            raise AdapterPermanentError(
                "Discord attachment upload acceptance is unknown after the"
                " configured transfer deadline; inspect the channel before replay"
            ) from None
        raise AdapterSendError(
            "Discord attachment transfer exceeded the configured deadline"
        ) from None
    finally:
        if held:
            await permit_cm.__aexit__(None, None, None)


def validate_retained_attachment(value: object) -> str:
    """Validate one rendered attachment descriptor; return its content ref.

    A rendered attachment payload may only ask for durable retained bytes:
    a malformed descriptor, an unavailable state, or a content reference
    outside the canonical form is a renderer defect the delivery gate
    refuses permanently. Shared by the real adapter and the offline fake.
    """
    try:
        descriptor = AttachmentDescriptor.from_payload(value)
    except AttachmentDescriptorError as exc:
        raise AdapterPermanentError(
            f"Discord attachment payload is malformed: {exc}"
        ) from None
    if not descriptor.retained or descriptor.content_ref is None:
        raise AdapterPermanentError(
            "Discord attachment payload must reference retained content"
        )
    return descriptor.content_ref


def validate_attachment_caption(text: object) -> None:
    """Validate the optional caption on a delivered attachment payload.

    An attachment send may carry no caption at all; a caption that exists
    obeys the same character bound as a text message. Shared by the real
    adapter and the offline fake.
    """
    limit = CAPABILITIES.max_text_chars
    if text is None:
        return
    if not isinstance(text, str) or (limit and len(text) > limit):
        raise AdapterPermanentError(
            "Discord attachment caption must be text of at most 2000 characters"
        )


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
        self._queue: asyncio.Queue[_InboundWork] = asyncio.Queue(INGRESS_CAPACITY)
        self._accepting = False
        self._ingress_error = False
        self._dropped = 0
        # Each entry holds one claim per outstanding delete attempt, so an
        # attempt's release never touches a concurrent attempt's claim.
        self._relay_deleted: dict[str, dict[object, None]] = {}
        # The claims of delete attempts still awaiting their outcome, kept
        # apart from the bounded memory: only settled reservations evict,
        # so a slow request's held notice cannot be discarded while its
        # outcome is still owed.
        self._pending_deletes: set[object] = set()
        # At most one held notification per remembered target: a Gateway
        # delete that arrives while the relay's own request is pending may
        # be that request's echo, so it waits for the claims to settle
        # instead of being discarded outright.
        self._held_deletes: dict[str, tuple[str, str, datetime]] = {}
        self._edit_gates: dict[tuple[int, str], _EditGate] = {}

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
                on_reaction=self._on_reaction,
                on_edit=self._on_edit,
                on_delete=self._on_delete,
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
        attachments: tuple[NativeAttachment, ...] = (),
    ) -> None:
        if not self._accepting:
            return
        if not attachments:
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
            self._admit(event)
            return
        # One message, one canonical event: the first native attachment is
        # the primary one and the total count rides the native metadata
        # namespace, so a multi-attachment message never silently pretends
        # to carry one file.
        primary = attachments[0]
        descriptor = declared_descriptor(primary)
        event = file_event(
            self.adapter_id,
            channel=channel,
            message_id=message_id,
            text=text,
            timestamp=timestamp,
            guild_id=guild_id,
            author_id=author_id,
            author_name=author_name,
            attachment=descriptor.to_declared_payload(),
            native_attachment_id=primary.native_id,
            attachment_count=len(attachments),
            reply_reference=reply_reference,
        )
        self._admit(event, attachment=primary, descriptor=descriptor)

    def _admit(
        self,
        event: CanonicalEvent,
        *,
        attachment: NativeAttachment | None = None,
        descriptor: AttachmentDescriptor | None = None,
    ) -> None:
        if not self._accepting:
            return
        if self._is_stale_event(event):
            return
        try:
            self._queue.put_nowait(_InboundWork(event, attachment, descriptor))
        except asyncio.QueueFull:
            self._dropped += 1

    def _remember_relay_delete(self, message_id: str, claim: object) -> None:
        # A second claim refreshes the target's eviction position without
        # dropping its first claim, so the newest reservation survives the
        # bounded memory and its echo suppression is never evicted early.
        claims = self._relay_deleted.pop(message_id, None)
        if claims is None:
            self._relay_deleted[message_id] = {claim: None}
        else:
            claims[claim] = None
            self._relay_deleted[message_id] = claims
        self._pending_deletes.add(claim)
        # Only settled reservations evict: a pending claim's target stays
        # outside the bounded memory's reach, so its held notice is never
        # discarded while its outcome is still owed. Pending targets may
        # hold the memory past its cap until their outcomes settle.
        overflowing = len(self._relay_deleted) - _RELAY_DELETE_MEMORY
        if overflowing > 0:
            settled = [
                target
                for target, held in self._relay_deleted.items()
                if not any(pending in self._pending_deletes for pending in held)
            ]
            for target in settled[:overflowing]:
                del self._relay_deleted[target]
                # The evicted target holds no pending claim: its held notice
                # was the echo of a performed delete, and discarding it is
                # the suppression that claim promised.
                self._held_deletes.pop(target, None)

    def _forget_relay_delete(self, message_id: str, claim: object) -> None:
        """Drop one attempt's claim; the entry survives any other claim.

        Releasing the last claim settles the target: a delete notification
        the pending claim had held is admitted now, because every outcome
        that releases a claim proves the relay's request placed nothing
        that landed and the notice was a foreign deletion.
        """
        self._pending_deletes.discard(claim)
        claims = self._relay_deleted.get(message_id)
        if claims is not None:
            claims.pop(claim, None)
            if not claims:
                del self._relay_deleted[message_id]
                notice = self._held_deletes.pop(message_id, None)
                if notice is not None:
                    self._admit_held_delete(message_id, notice)

    def _settle_relay_delete(self, claim: object) -> None:
        """End one attempt's pending marker; the claim itself survives.

        Outcomes that release a claim prove the request placed nothing
        that landed. Every other outcome — success, unknown acceptance,
        timeout, cancellation — keeps its claim for echo suppression, and
        only the pending marker ends: no further outcome is owed, so the
        target may evict again like any settled reservation.
        """
        self._pending_deletes.discard(claim)

    def _admit_held_delete(
        self, message_id: str, notice: tuple[str, str, datetime]
    ) -> None:
        """Admit one delete notification a pending claim had held."""
        ctx = self.ctx
        if ctx is None:
            return
        channel, guild_id, received_at = notice
        event = delete_event(
            self.adapter_id,
            channel=channel,
            message_id=message_id,
            timestamp=received_at,
            guild_id=guild_id,
        )
        self._admit(event)

    @contextlib.asynccontextmanager
    async def _edit_target_gate(self, channel: int, target: str) -> AsyncIterator[None]:
        """Hold this deliver call against same-target edits until it ends.

        The gate covers the whole ``edit_message`` call including its
        internal retry cycle, so a slower older attempt can never apply
        after a newer edit of the same target.
        """
        key = (channel, target)
        gate = self._edit_gates.get(key)
        if gate is None:
            gate = _EditGate()
            self._edit_gates[key] = gate
        gate.waiters += 1
        try:
            await gate.lock.acquire()
        except BaseException:
            gate.waiters -= 1
            self._prune_edit_gate(key, gate)
            raise
        gate.waiters -= 1
        try:
            yield
        finally:
            gate.lock.release()
            self._prune_edit_gate(key, gate)

    def _prune_edit_gate(self, key: tuple[int, str], gate: _EditGate) -> None:
        if (
            gate.waiters == 0
            and not gate.lock.locked()
            and self._edit_gates.get(key) is gate
        ):
            del self._edit_gates[key]

    def _on_edit(
        self,
        channel: str,
        message_id: str,
        text: str,
        edited_at: datetime,
        guild_id: str,
        author_id: str,
        author_name: str | None,
    ) -> None:
        """Map one native content edit onto its canonical edited event."""
        if not self._accepting or self.ctx is None:
            return
        event = edit_event(
            self.adapter_id,
            channel=channel,
            message_id=message_id,
            text=text,
            timestamp=edited_at,
            guild_id=guild_id,
            author_id=author_id,
            author_name=author_name,
        )
        self._admit(event)

    def _on_delete(self, channel: str, message_id: str, guild_id: str) -> None:
        """Map one native message delete onto its canonical deleted event."""
        if not self._accepting or self.ctx is None:
            return
        if message_id in self._relay_deleted:
            # A relay delete is still outstanding, so this notification may
            # be its own echo. Keep one notice with its receive instant:
            # if every claim then settles without the delete applying, the
            # notice is admitted as the foreign deletion it reports; if a
            # relay request succeeds, the notice stays suppressed with the
            # claim that owns it.
            self._held_deletes.setdefault(
                message_id, (channel, guild_id, self.ctx.clock())
            )
            return
        event = delete_event(
            self.adapter_id,
            channel=channel,
            message_id=message_id,
            timestamp=self.ctx.clock(),
            guild_id=guild_id,
        )
        self._admit(event)

    def _on_reaction(
        self,
        channel: str,
        message_id: str,
        user_id: str,
        author_name: str | None,
        guild_id: str,
        key: str,
    ) -> None:
        """Map one native reaction add onto its canonical reacted event.

        Reactions are adds-only under the recorded posture: the identity
        names the reaction fact (actor, key) alone, so a redelivered
        addition collapses onto the original event and a removed-then-
        repeated reaction is suppressed as the same fact — the recorded
        asymmetry until a transition identity lands. No canonical removal
        is published.
        """
        if not self._accepting or self.ctx is None:
            return
        event = reaction_event(
            self.adapter_id,
            channel=channel,
            message_id=message_id,
            key=key,
            timestamp=self.ctx.clock(),
            guild_id=guild_id,
            author_id=user_id,
            author_name=author_name,
        )
        self._admit(event)

    async def _on_typing(
        self, channel: str, user_id: str, started_at: datetime
    ) -> None:
        """Relay one native composing pulse as a transient activity claim.

        Discord stamps the instant composing started and can replay a
        missed event on resume: a pulse whose lifetime already expired is
        dropped, and a live one publishes only the time it has left, so
        the destination never shows a member typing after they stopped.
        """
        ctx = self.ctx
        if ctx is None or ctx.publish_typing is None or not self._accepting:
            return
        remaining = TYPING_PULSE_SECONDS - (ctx.clock() - started_at).total_seconds()
        if remaining <= 0:
            return
        try:
            activity = TypingActivity(
                channel, user_id, True, min(remaining, TYPING_PULSE_SECONDS)
            )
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
            work = await self._queue.get()
            try:
                await self._admit_with_backpressure(work)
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

    async def _resolve_inbound_transfer(
        self, work: _InboundWork, acquire_budget: float | None = None
    ) -> tuple[CanonicalEvent, InboundAttachmentContent | None]:
        """Resolve one queued decode's attachment transfer under the seam.

        The runtime seam owns the transfer budgets: no transfer starts while
        the attachment policy is disabled, a declared size beyond the
        per-attachment ceiling never leaves the wire readable, and a fetch
        holds one bounded permit inside the configured transfer deadline.
        A transfer that did not complete admits the descriptor-only event
        with the honest stable reason instead of guessing at bytes. A
        transfer that only ran out of budget — permit contention, a
        deadline that cut the read — is transient and retries inside this
        admission's budget, matching core's permit doctrine and the
        delivery leg's own classification.
        """
        event, attachment, descriptor = work.event, work.attachment, work.descriptor
        if attachment is None or descriptor is None:
            return event, None
        seam = self.ctx.attachments if self.ctx is not None else None
        if seam is None or not seam.policy.enabled:
            return self._descriptor_only(event, descriptor, "policy_disabled")
        ceiling = seam.policy.max_attachment_bytes
        if attachment.size is not None and attachment.size > ceiling:
            # The declared size refuses before the wire: an attachment that
            # announces itself beyond the ceiling is never downloaded.
            return self._descriptor_only(event, descriptor, "oversized")
        try:
            data = await self._bounded_read(seam, attachment, ceiling, acquire_budget)
        except AttachmentFetchRefused as refused:
            return self._descriptor_only(event, descriptor, refused.reason)
        except TimeoutError as busy:
            # Permit expiry subclasses TimeoutError, and a deadline that cut
            # the read mid-body raises the bare family: both are transient
            # budget pressure core's doctrine keeps out of the terminal
            # verdict — the delivery leg classifies the same pair transient —
            # so they re-raise into the admission's retry budget instead of
            # consuming the event as fetch_exhausted on the first attempt.
            raise DurableIngressDeferredError(
                event.event_id, ("transfer_busy",)
            ) from busy
        if len(data) > ceiling:
            # The measured length is the authority a lying declared size can
            # never override; the bytes are dropped, never stored.
            return self._descriptor_only(event, descriptor, "oversized")
        return event, InboundAttachmentContent(data=data, declared_size=attachment.size)

    def _descriptor_only(
        self,
        event: CanonicalEvent,
        descriptor: AttachmentDescriptor,
        reason: str,
    ) -> tuple[CanonicalEvent, None]:
        ctx = self.ctx
        if ctx is not None:
            ctx.logger.warning(
                "Discord attachment admitted descriptor-only (%s)", reason
            )
        unavailable = descriptor.with_unavailable(reason).to_payload()
        resolved = replace_event(
            event, payload={**event.payload, "attachment": unavailable}
        )
        return resolved, None

    async def _bounded_read(
        self,
        seam: AttachmentRuntimeSeam,
        attachment: NativeAttachment,
        ceiling: int,
        acquire_budget: float | None = None,
    ) -> bytes:
        """Read the native attachment's bytes inside the seam's budgets.

        The source streams through a running accumulator that refuses once
        the bytes pass the per-attachment ceiling, so a body beyond the cap
        is never fully buffered. SDK and CDN failures sanitize into one
        refused outcome; they never propagate with exception text into the
        canonical stream.
        """
        buffer = bytearray()
        try:
            permit_cm = seam.permits.acquire()
            if acquire_budget is None:
                await permit_cm.__aenter__()
            else:
                # A busy gate must not stall one admission for the
                # permit's own long wait: the acquisition is bounded by
                # the admission's remaining retry budget, and its expiry
                # surfaces through the same TimeoutError family as
                # permit contention — transient budget pressure.
                async with asyncio.timeout(acquire_budget):
                    await permit_cm.__aenter__()
            try:
                async with asyncio.timeout(seam.policy.transfer_timeout_seconds):
                    # aclosing binds the stream context to this permit
                    # scope: a refusal mid-read closes the reader here
                    # instead of leaving an open CDN response to finalizer
                    # timing.
                    async with contextlib.aclosing(attachment.chunks()) as chunks:
                        async for chunk in chunks:
                            buffer.extend(chunk)
                            if len(buffer) > ceiling:
                                raise AttachmentFetchRefused("oversized")
            finally:
                await permit_cm.__aexit__(None, None, None)
        except (AttachmentFetchRefused, TimeoutError):
            # A refused read stays terminal as raised; the TimeoutError
            # family — permit expiry subclasses it, the configured deadline
            # raises it — is transient budget pressure that propagates to
            # the admission's retry ownership instead of terminalizing.
            raise
        except Exception:
            raise AttachmentFetchRefused("fetch_exhausted") from None
        return bytes(buffer)

    async def _admit_with_backpressure(self, work: _InboundWork) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + INGRESS_RETRY_BUDGET
        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                # The transfer stayed budget-blocked past this admission's
                # retry window: the honest terminal is the exhausted
                # descriptor, not a silent drop.
                event, carried = self._descriptor_only(
                    work.event, work.descriptor, "fetch_exhausted"
                )
            else:
                try:
                    event, carried = await self._resolve_inbound_transfer(
                        work, remaining
                    )
                except DurableIngressDeferredError:
                    await asyncio.sleep(min(INGRESS_RETRY_INTERVAL, remaining))
                    continue
            break
        # The admission gate gets its own retry window: a slow-but-legal
        # transfer spent the resolution budget above and must not shorten
        # the gate's wait here.
        deadline = loop.time() + INGRESS_RETRY_BUDGET
        while True:
            try:
                await self.admit_inbound(event, "live", attachment=carried)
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
        validate_destination(result.target_channel, self._config.channel_allowlist)
        channel = parse_channel(result.target_channel)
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
        if self._session is None or not self._accepting:
            # An edit is never resubmitted automatically: a retried older
            # edit could overwrite a newer edit already applied to the
            # target, so the edit's unavailability is terminal at this
            # adapter while every referential operation stays retryable.
            raise AdapterSendError(
                "Discord session is unavailable",
                transient=operation is None or operation.kind != "edit",
            )
        from .session import DeleteNotSubmitted, DeleteRefused

        provenance = result.attempt_provenance
        ctx = self.ctx
        sink = ctx.report_delivery_feedback if ctx is not None else None
        # Set only once the call may have put a request on the wire: a task
        # cancelled before that point has not submitted anything, so core
        # keeps the attempt reclaimable instead of sealing an
        # unknown-acceptance verdict over a send that never left.
        submitted = False
        try:
            if operation is None or operation.kind == "reply":
                reply_target = operation.target if operation is not None else None
                if attachment_ref is None:
                    submitted = True
                    native_id = await self._session.send(
                        channel,
                        text,
                        send_nonce(result, channel, text, reply_target),
                        reply=reply_target,
                    )
                else:
                    # The retained bytes travel through the runtime seam's
                    # budgets before and while the request is on the wire:
                    # one bounded permit and the configured transfer deadline
                    # cover the load and the upload together, and core's
                    # integrity verification stands between the event and
                    # the wire. The session binds locally so the upload uses
                    # exactly the availability this call observed.
                    descriptor = attachment_descriptor_from_event_payload(
                        result.payload
                    )
                    session = self._session
                    nonce = send_nonce(
                        result,
                        channel,
                        text or "",
                        reply_target,
                        descriptor.content_ref,
                    )

                    async def upload(data: bytes) -> str:
                        nonlocal submitted
                        submitted = True
                        # The upload leg runs under this function's own
                        # transfer deadline, which bounds the load and the
                        # wire call together; the fixed text-send timeout
                        # must not cut a legal multipart upload short.
                        return await session.send(
                            channel,
                            text or "",
                            nonce,
                            reply=reply_target,
                            attachment=(
                                data,
                                descriptor.filename or "attachment",
                                descriptor.mime_type,
                            ),
                            timeout=None,
                        )

                    native_id = await deliver_retained_attachment(
                        self.ctx, result.event_id, descriptor.content_ref or "", upload
                    )
            elif operation.kind == "edit":
                # An edit replaces the target in place and mints no new
                # native message identity of its own. Same-target edits
                # serialize across the whole REST call, and every edit
                # failure is permanent at this adapter — core never
                # reschedules one, so no older body can apply after a
                # newer edit landed.
                async with self._edit_target_gate(channel, operation.target):
                    # The gate is held across the whole REST call, so only a
                    # cancellation after acquiring it can interrupt a
                    # submission; a task cancelled while waiting has not
                    # called into the session and stays reclaimable.
                    #
                    # Core drains in-flight deliveries before stopping
                    # adapters, but a shutdown drain that runs out its
                    # deadline abandons them instead of joining them, so
                    # this call can resume after stop() cleared the session.
                    # Availability is judged again once the target is held,
                    # and the session is bound locally so the REST call uses
                    # exactly the availability this call observed.
                    session = self._session
                    if session is None or not self._accepting:
                        raise AdapterSendError(
                            "Discord session is unavailable; the edit was"
                            " not submitted",
                            transient=False,
                        )
                    submitted = True
                    await session.edit_message(channel, operation.target, text or "")
                native_id = None
            elif operation.kind == "delete":
                # A delete the relay performs itself echoes back as a
                # Gateway event without an author; hold the target's
                # reservation before the call, because the echo can arrive
                # before the HTTP response does. Each attempt holds its own
                # claim and releases exactly that claim when its outcome
                # proves it placed nothing that landed: a definite
                # non-submission or refusal, or an Unknown Message answer
                # saying another actor performed the delete. A concurrent
                # attempt's claim survives, so its echo suppression is never
                # cleared from under it; success, unknown acceptance,
                # timeout, and cancellation keep their claims.
                claim = object()
                self._remember_relay_delete(operation.target, claim)
                try:
                    submitted = True
                    performed = await self._session.delete_message(
                        channel, operation.target
                    )
                except (DeleteNotSubmitted, DeleteRefused):
                    self._forget_relay_delete(operation.target, claim)
                    raise
                finally:
                    # The attempt's outcome is known, or no outcome will
                    # come; the pending marker ends either way, so the
                    # target may evict again like any settled reservation.
                    self._settle_relay_delete(claim)
                if not performed:
                    self._forget_relay_delete(operation.target, claim)
                native_id = None
            else:
                # A reaction attaches to the target in place and mints no
                # new native message identity of its own.
                submitted = True
                await self._session.add_reaction(
                    channel, operation.target, operation.key or ""
                )
                native_id = None
        except asyncio.CancelledError:
            # The service may have accepted the request before cancellation.
            # Core accepts exact-attempt terminal feedback while in_progress.
            # A cancellation before the request left keeps the attempt
            # reclaimable: nothing landed, so core's own recovery owns it.
            # The SDK is configured never to wait out a rate limit in
            # place, so its calls have no in-place pre-submission wait for
            # a cancellation to land in; a cancellation inside the wire
            # setup itself is indistinguishable from one after submission
            # and stays sealed here.
            if submitted and provenance is not None and sink is not None:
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
            native_message_id=native_id,
            native_channel_id=str(channel),
            confirmation_level="remote_service",
        )
