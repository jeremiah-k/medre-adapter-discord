"""Discord plain-text ingress and delivery."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import re
import time
import unicodedata
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Literal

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
from .events import delete_event, edit_event, message_event, reaction_event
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

# Reaction removals are remembered so a member re-adding the same emoji mints
# a new event identity while a replayed addition collapses onto the original;
# the memory is bounded and not persisted, like the delete memory. Identity
# scope is the cleared-or-evicted scope itself — a message a moderator
# cleared, or the emoji a per-emoji clear ended or whose removal record
# evicted — so an unrelated clear or eviction elsewhere never mints an
# untouched reaction a new identity. The scopes and their floors are bounded
# too; their overflow folds into the process floor, which every default
# reads from and which starts above every epoch an earlier process issued.
_REACTION_EPOCH_MEMORY = 256

# A native relation target is a positive Discord snowflake; anything else is a
# malformed payload, not a guessable reference.
_SNOWFLAKE = re.compile(r"[1-9][0-9]{0,19}")
_SNOWFLAKE_MAX = 2**64
_REPLY_FLAGS = ("reply_must_exist", "mentions_reply")
# Each payload is exactly one closed operation shape; the renderer emits one
# of these sets and nothing else passes the shared gate.
_PLAIN_KEYS = frozenset({"text"})
_REPLY_KEYS = frozenset({"text", "reply", *_REPLY_FLAGS})
_REACTION_KEYS = frozenset({"reaction", "reaction_target"})
_EDIT_KEYS = frozenset({"text", "edit"})
_DELETE_KEYS = frozenset({"delete"})
_PAYLOAD_KEYS = _PLAIN_KEYS | _REPLY_KEYS | _REACTION_KEYS | _EDIT_KEYS | _DELETE_KEYS
_OPERATION_KEYS: dict[str, frozenset[str]] = {
    "reply": _REPLY_KEYS,
    "reaction": _REACTION_KEYS,
    "edit": _EDIT_KEYS,
    "delete": _DELETE_KEYS,
}

# A reaction key travels verbatim as a Discord emoji token; anything
# carrying layout bytes is not an emoji and never reaches the wire.
_EMOJI_TOKEN_MAX_CHARS = 128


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
        extra = payload.keys() - _PLAIN_KEYS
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
    extra = payload.keys() - _OPERATION_KEYS[operation]
    if extra:
        raise AdapterPermanentError(
            f"Discord {operation} payload carries unexpected keys: "
            + ", ".join(sorted(extra))
        )
    if operation == "reply":
        if payload.keys() != _REPLY_KEYS or not isinstance(reply, str):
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
        # Removal records: (channel, message, user, occurrence) -> the next
        # epoch that occurrence's addition reads. An occurrence is a Unicode
        # sequence or a custom emoji id, rename-stable.
        self._reaction_epochs: dict[tuple[str, str, str, str], int] = {}
        # The floor per identity scope: (channel, message, occurrence), with
        # "" as the whole-message scope a moderator clear advances and the
        # occurrence scope a per-emoji clear or an evicted removal record
        # advances. Absent entries read the process floor.
        self._reaction_scoped_floors: dict[tuple[str, str, str], int] = {}
        # The process floor every default reads from, seeded past every
        # epoch an earlier process issued: a restart forgets the records
        # and scopes, so the seed is what keeps a re-addition after a
        # restart from re-issuing an identity durable deduplication
        # already holds.
        self._reaction_epoch_floor = time.time_ns()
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
                on_reaction_removed=self._on_reaction_removed,
                on_reactions_cleared=self._on_reactions_cleared,
                on_reactions_cleared_emoji=self._on_reactions_cleared_emoji,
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
        self._admit(event)

    def _admit(self, event: CanonicalEvent) -> None:
        if not self._accepting:
            return
        if self._is_stale_event(event):
            return
        try:
            self._queue.put_nowait(event)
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

    def _default_reaction_epoch(
        self, channel: str, message_id: str, occurrence: str
    ) -> int:
        """The epoch an unrecorded occurrence on this message reads.

        An untouched reaction defaults to its message's stable scopes, so
        an unrelated clear or eviction elsewhere never mints it a new
        identity; a scope a clear or eviction advanced defaults above
        every identity that scope ended.
        """
        return max(
            self._reaction_epoch_floor,
            self._reaction_scoped_floors.get((channel, message_id, ""), 0),
            self._reaction_scoped_floors.get((channel, message_id, occurrence), 0),
        )

    def _on_reaction_removed(
        self, channel: str, message_id: str, user_id: str, occurrence: str
    ) -> None:
        """Record one removal as the next same-emoji addition's new identity."""
        key = (channel, message_id, user_id, occurrence)
        count = self._reaction_epochs.pop(
            key, self._default_reaction_epoch(channel, message_id, occurrence)
        )
        self._reaction_epochs[key] = count + 1
        while len(self._reaction_epochs) > _REACTION_EPOCH_MEMORY:
            oldest = next(iter(self._reaction_epochs))
            count = self._reaction_epochs.pop(oldest)
            # The evicted pair's own emoji scope resumes above every
            # identity it used; other emoji on the message keep theirs.
            scope = (oldest[0], oldest[1], oldest[3])
            floor = self._reaction_scoped_floors.get(scope, 0)
            if count > floor:
                self._reaction_scoped_floors[scope] = count
        while len(self._reaction_scoped_floors) > _REACTION_EPOCH_MEMORY:
            oldest_scope = next(iter(self._reaction_scoped_floors))
            floor = self._reaction_scoped_floors.pop(oldest_scope)
            # The scoped floors themselves are bounded; their overflow
            # folds into the process floor, which stays above every
            # identity the folded scopes ended.
            if floor > self._reaction_epoch_floor:
                self._reaction_epoch_floor = floor

    def _on_reactions_cleared(self, channel: str, message_id: str) -> None:
        """End every reaction occurrence on a message a moderator cleared.

        The cleared message's records and emoji scopes fold into its own
        message scope and that scope advances, so a member re-adding any
        emoji afterwards mints an identity no earlier addition used — a
        tracked pair through its folded count, an untracked one through
        the scope advance alone. Reactions on other messages keep their
        identities: their scopes never move. No canonical removal is
        published for the clear.
        """
        base = self._reaction_scoped_floors.get(
            (channel, message_id, ""), self._reaction_epoch_floor
        )
        prefix = (channel, message_id)
        for key in [k for k in self._reaction_epochs if k[:2] == prefix]:
            count = self._reaction_epochs.pop(key)
            if count > base:
                base = count
        for key in [
            k for k in self._reaction_scoped_floors if k[:2] == prefix and k[2] != ""
        ]:
            floor = self._reaction_scoped_floors.pop(key)
            if floor > base:
                base = floor
        self._reaction_scoped_floors[(channel, message_id, "")] = base + 1

    def _on_reactions_cleared_emoji(
        self, channel: str, message_id: str, occurrence: str
    ) -> None:
        """End the occurrences of one emoji a moderator cleared.

        Only the cleared emoji's own scope advances: occurrences of other
        emoji on the message keep their identities, so their unchanged
        additions still replay onto their own events. No canonical removal
        is published for the clear.
        """
        # The scope resumes past the default its additions actually read —
        # the message scope included — or the advance would not move the
        # re-addition's identity at all.
        base = self._default_reaction_epoch(channel, message_id, occurrence)
        prefix = (channel, message_id)
        for key in [
            k for k in self._reaction_epochs if k[:2] == prefix and k[3] == occurrence
        ]:
            count = self._reaction_epochs.pop(key)
            if count > base:
                base = count
        self._reaction_scoped_floors[(channel, message_id, occurrence)] = base + 1

    def _on_reaction(
        self,
        channel: str,
        message_id: str,
        user_id: str,
        author_name: str | None,
        guild_id: str,
        key: str,
        occurrence: str,
    ) -> None:
        """Map one native reaction add onto its canonical reacted event."""
        if not self._accepting or self.ctx is None:
            return
        epoch = self._reaction_epochs.get(
            (channel, message_id, user_id, occurrence),
            self._default_reaction_epoch(channel, message_id, occurrence),
        )
        event = reaction_event(
            self.adapter_id,
            channel=channel,
            message_id=message_id,
            key=key,
            timestamp=self.ctx.clock(),
            guild_id=guild_id,
            author_id=user_id,
            author_name=author_name,
            epoch=epoch,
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
        validate_destination(result.target_channel, self._config.channel_allowlist)
        channel = parse_channel(result.target_channel)
        operation = validate_native_payload(result.payload)
        text = result.payload.get("text")
        if operation is None or operation.kind in ("reply", "edit"):
            validate_text_body(text)
        else:
            text = None
        if self._session is None or not self._accepting:
            raise AdapterSendError("Discord session is unavailable")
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
                submitted = True
                native_id = await self._session.send(
                    channel,
                    text,
                    send_nonce(result, channel, text, reply_target),
                    reply=reply_target,
                )
            elif operation.kind == "edit":
                # An edit replaces the target in place and mints no new
                # native message identity of its own. Same-target edits
                # serialize across the whole REST call, so an older retry
                # can never apply after a newer edit.
                async with self._edit_target_gate(channel, operation.target):
                    # The gate is held across the whole REST call, so only a
                    # cancellation after acquiring it can interrupt a
                    # submission; a task cancelled while waiting has not
                    # called into the session and stays retryable.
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
                        raise AdapterSendError("Discord session is unavailable")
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
