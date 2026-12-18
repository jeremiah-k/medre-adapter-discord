"""Discord message identity and SDK-free canonical event mapping."""

from collections.abc import Mapping
from datetime import datetime
from itertools import count

from medre.adapters.metadata import current_namespace, versioned_namespace
from medre.core.events.canonical import (
    CanonicalEvent,
    EventRelation,
    NativeRef,
)
from medre.core.events.kinds import EventKind
from medre.core.events.metadata import EventMetadata, NativeMetadata

from .config import SAMPLE_CHANNEL

# Fake message IDs are unique positive decimal strings so a fake-produced
# ID can be reused as a reply target through every snowflake gate.
_FAKE_MESSAGE_IDS = count(1)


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


def fake_event(
    adapter_id: str,
    text: str,
    timestamp: datetime,
    *,
    reply_reference: tuple[str, str] | None = None,
) -> CanonicalEvent:
    return message_event(
        adapter_id,
        channel=SAMPLE_CHANNEL,
        message_id=str(next(_FAKE_MESSAGE_IDS)),
        text=text,
        timestamp=timestamp,
        guild_id="1",
        author_id="2",
        author_name="Example sender",
        reply_reference=reply_reference,
    )
