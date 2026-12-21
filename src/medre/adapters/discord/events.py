"""Discord message identity and SDK-free canonical event mapping."""

import hashlib
from collections.abc import Mapping
from datetime import datetime, timezone

from medre.adapters.metadata import current_namespace, versioned_namespace
from medre.core.events.canonical import (
    CanonicalEvent,
    EventRelation,
    NativeRef,
)
from medre.core.events.kinds import EventKind
from medre.core.events.metadata import EventMetadata, NativeMetadata

from .config import SAMPLE_CHANNEL


def namespace(data: Mapping[str, object]) -> Mapping[str, object]:
    return current_namespace(data, "discord", 1)


def versioned(data: Mapping[str, object]) -> Mapping[str, object]:
    return versioned_namespace(data, "discord")


def attribution(
    data: dict[str, object], *, source_transport_id: str | None = None
) -> dict[str, str | None]:
    sender = namespace(data).get("author_id")
    label = namespace(data).get("author_name")
    return {
        "source_sender_id": sender if isinstance(sender, str) else None,
        "source_sender_label": label if isinstance(label, str) else None,
    }


def message_event(
    adapter_id: str,
    *,
    channel: str,
    message_id: str,
    text: str,
    timestamp: datetime,
    guild_id: str,
    author_id: str,
    author_name: str,
    reply_reference: tuple[str, str] | None = None,
) -> CanonicalEvent:
    relations: tuple[EventRelation, ...] = ()
    if reply_reference is not None:
        # A typed reply link only. The canonical target stays unresolved and
        # no destination fact is fabricated here; core binds it at planning.
        ref_channel, ref_message = reply_reference
        relations = (
            EventRelation(
                relation_type="reply",
                target_event_id=None,
                target_native_ref=NativeRef(adapter_id, ref_channel, ref_message),
                key=None,
                fallback_text=None,
            ),
        )
    return CanonicalEvent(
        event_id=f"discord:{adapter_id}:{channel}:{message_id}",
        event_kind=EventKind.MESSAGE_TEXT,
        schema_version=1,
        timestamp=timestamp,
        source_adapter=adapter_id,
        source_transport_id="discord",
        source_channel_id=channel,
        parent_event_id=None,
        lineage=(),
        relations=relations,
        payload={"text": text},
        metadata=EventMetadata(
            native=NativeMetadata(
                data={
                    "discord": {
                        "schema_version": 1,
                        "guild_id": guild_id,
                        "author_id": author_id,
                        "author_name": author_name,
                    }
                }
            )
        ),
        source_native_ref=NativeRef(adapter_id, channel, message_id),
    )


def file_event(
    adapter_id: str,
    *,
    channel: str,
    message_id: str,
    text: str,
    timestamp: datetime,
    guild_id: str,
    author_id: str,
    author_name: str,
    attachment: dict[str, object],
    native_attachment_id: str | None,
    attachment_count: int,
    reply_reference: tuple[str, str] | None = None,
) -> CanonicalEvent:
    """One native message file transfer with its primary attachment.

    A Discord message carries its attachments beside any caption text; the
    first native attachment is the primary one and the total count is kept
    in the adapter's native metadata namespace so a multi-attachment
    message never silently pretends to carry one file. The descriptor is
    the core-owned canonical seam: transport provenance (CDN URLs,
    attachment ids) stays out of it and lives in the native namespace.
    """
    relations: tuple[EventRelation, ...] = ()
    if reply_reference is not None:
        ref_channel, ref_message = reply_reference
        relations = (
            EventRelation(
                relation_type="reply",
                target_event_id=None,
                target_native_ref=NativeRef(adapter_id, ref_channel, ref_message),
                key=None,
                fallback_text=None,
            ),
        )
    native: dict[str, object] = {
        "schema_version": 1,
        "guild_id": guild_id,
        "author_id": author_id,
        "author_name": author_name,
        "attachment_count": attachment_count,
    }
    if native_attachment_id is not None:
        native["attachment_id"] = native_attachment_id
    payload: dict[str, object] = {"attachment": attachment}
    if text:
        payload["text"] = text
    return CanonicalEvent(
        event_id=f"discord:{adapter_id}:{channel}:{message_id}",
        event_kind=EventKind.MESSAGE_FILE,
        schema_version=1,
        timestamp=timestamp,
        source_adapter=adapter_id,
        source_transport_id="discord",
        source_channel_id=channel,
        parent_event_id=None,
        lineage=(),
        relations=relations,
        payload=payload,
        metadata=EventMetadata(native=NativeMetadata(data={"discord": native})),
        source_native_ref=NativeRef(adapter_id, channel, message_id),
    )


def reaction_event(
    adapter_id: str,
    *,
    channel: str,
    message_id: str,
    key: str,
    timestamp: datetime,
    guild_id: str,
    author_id: str,
    author_name: str | None = None,
) -> CanonicalEvent:
    """One reaction attached to a stored native message.

    Discord reactions carry no event identity of their own, so the digest of
    (actor, key) names one deterministic event per reaction fact; Gateway
    redelivery collapses onto it instead of admitting a second event. The
    posture is adds-only under the recorded decision: a removed-then-repeated
    reaction is suppressed as the same fact it re-asserts — the documented
    asymmetry until a transition identity lands — and no canonical removal is
    decoded.
    """
    digest = hashlib.sha256(f"{author_id}\0{key}".encode()).hexdigest()[:16]
    native: dict[str, object] = {
        "schema_version": 1,
        "guild_id": guild_id,
        "author_id": author_id,
    }
    if author_name:
        native["author_name"] = author_name
    return CanonicalEvent(
        event_id=f"discord:{adapter_id}:{channel}:{message_id}:react:{digest}",
        event_kind=EventKind.MESSAGE_REACTED,
        schema_version=1,
        timestamp=timestamp,
        source_adapter=adapter_id,
        source_transport_id="discord",
        source_channel_id=channel,
        parent_event_id=None,
        lineage=(),
        relations=(
            EventRelation(
                relation_type="reaction",
                target_event_id=None,
                target_native_ref=NativeRef(adapter_id, channel, message_id),
                key=key,
                fallback_text=None,
            ),
        ),
        payload={"key": key},
        metadata=EventMetadata(native=NativeMetadata(data={"discord": native})),
        source_native_ref=NativeRef(
            adapter_id, channel, f"{message_id}:react:{digest}"
        ),
    )


def edit_event(
    adapter_id: str,
    *,
    channel: str,
    message_id: str,
    text: str,
    timestamp: datetime,
    guild_id: str,
    author_id: str,
    author_name: str | None = None,
) -> CanonicalEvent:
    """One content edit of a stored native message.

    The edited-at instant plus the exact replacement body name the
    deterministic event identity, so Gateway redelivery of the same edit
    collapses onto one event, distinct bodies inside one instant become
    distinct events, and identical redelivered bodies stay collapsed. The
    instant is normalized to UTC before hashing, so equivalent offset
    spellings of one instant hash identically: the identity names the
    instant, not its spelling.

    Without a provider transition identity, an A→B→A sequence inside one
    instant is intrinsically ambiguous and still collapses onto the last
    body. The edit mints no native ref of its own: the (adapter, channel,
    message) triple must keep binding uniquely to the original message
    event, and nothing in the Gateway can address an edit instance
    natively.
    """
    prefix = (
        f"discord:{adapter_id}:{channel}:{message_id}:edit:"
        f"{timestamp.astimezone(timezone.utc).isoformat()}"
    )
    # The digest is scoped to this event's own prefix, so repeated short
    # texts never share a global fingerprint; it is not secrecy.
    digest = hashlib.sha256(
        prefix.encode("utf-8") + b"\x00" + text.encode("utf-8")
    ).hexdigest()[:32]
    native: dict[str, object] = {
        "schema_version": 1,
        "guild_id": guild_id,
        "author_id": author_id,
    }
    if author_name:
        native["author_name"] = author_name
    return CanonicalEvent(
        event_id=f"{prefix}:{digest}",
        event_kind=EventKind.MESSAGE_EDITED,
        schema_version=1,
        timestamp=timestamp,
        source_adapter=adapter_id,
        source_transport_id="discord",
        source_channel_id=channel,
        parent_event_id=None,
        lineage=(),
        relations=(
            EventRelation(
                relation_type="edit",
                target_event_id=None,
                target_native_ref=NativeRef(adapter_id, channel, message_id),
                key=None,
                fallback_text=None,
            ),
        ),
        payload={"text": text},
        metadata=EventMetadata(native=NativeMetadata(data={"discord": native})),
        source_native_ref=None,
    )


def delete_event(
    adapter_id: str,
    *,
    channel: str,
    message_id: str,
    timestamp: datetime,
    guild_id: str,
) -> CanonicalEvent:
    """One native message deletion, deterministic and idempotent per id."""
    return CanonicalEvent(
        event_id=f"discord:{adapter_id}:{channel}:{message_id}:delete",
        event_kind=EventKind.MESSAGE_DELETED,
        schema_version=1,
        timestamp=timestamp,
        source_adapter=adapter_id,
        source_transport_id="discord",
        source_channel_id=channel,
        parent_event_id=None,
        lineage=(),
        relations=(
            EventRelation(
                relation_type="delete",
                target_event_id=None,
                target_native_ref=NativeRef(adapter_id, channel, message_id),
                key=None,
                fallback_text=None,
            ),
        ),
        payload={},
        metadata=EventMetadata(
            native=NativeMetadata(
                data={"discord": {"schema_version": 1, "guild_id": guild_id}}
            )
        ),
        source_native_ref=NativeRef(adapter_id, channel, f"{message_id}:delete"),
    )


def fake_event(
    adapter_id: str,
    text: str,
    timestamp: datetime,
    *,
    message_id: str,
    reply_reference: tuple[str, str] | None = None,
) -> CanonicalEvent:
    return message_event(
        adapter_id,
        channel=SAMPLE_CHANNEL,
        message_id=message_id,
        text=text,
        timestamp=timestamp,
        guild_id="1",
        author_id="2",
        author_name="Example sender",
        reply_reference=reply_reference,
    )
