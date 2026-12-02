"""Cross-transport sender attribution in the Discord renderer.

The default (unset) ``relay_prefix`` composes
``[{origin_code}] {sender}/{origin_label}: `` from projected source data,
with the ``/{origin_label}`` segment omitted when no label resolved. The
origin code names the ORIGIN transport. Same-transport and unknown-origin
sources render the untagged sender; an explicit empty ``relay_prefix``
disables attribution; any other string is a strict custom template. The
Discord character budget bounds prefix plus text, never the prefix alone.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timezone
from typing import Any

import pytest
from medre.core.events import (
    CanonicalEvent,
    EventKind,
    EventMetadata,
    EventRelation,
    NativeMetadata,
)
from medre.core.rendering.renderer import RenderingContext
from msgspec.structs import replace as replace_event

from medre.adapters.discord.config import SAMPLE_CHANNEL, DiscordConfig
from medre.adapters.discord.renderer import DiscordRenderer

TARGET = "ds-bridge"
CHANNEL = SAMPLE_CHANNEL
DISCORD_TEXT_CHARS = 2_000


def message(
    native: dict[str, object] | None = None,
    sender: str = "@sam:example.org",
    text: str = "Hello from Matrix",
) -> CanonicalEvent:
    metadata = (
        EventMetadata(native=NativeMetadata(data=native)) if native else EventMetadata()
    )
    return CanonicalEvent(
        event_id="attribution-proof",
        event_kind="message.created",
        schema_version=1,
        timestamp=datetime.now(timezone.utc),
        source_adapter="source",
        source_transport_id=sender,
        source_channel_id="!room:example.org",
        parent_event_id=None,
        lineage=(),
        relations=(),
        payload={"text": text},
        metadata=metadata,
    )


def project(**fields: Any):
    def _project(*a: Any, **kw: Any) -> dict[str, str | None]:
        return {"source_sender_label": "River", **fields}

    return _project


@pytest.fixture
def renderer(monkeypatch):
    monkeypatch.setattr(
        "medre.adapters.discord.renderer.project_source_fields",
        project(source_platform="matrix"),
    )
    return DiscordRenderer(configs={TARGET: DiscordConfig(TARGET, (CHANNEL,))})


async def render(renderer, event=None, **ctx_overrides):
    return await renderer.render(
        message() if event is None else event,
        RenderingContext(
            target_adapter=TARGET,
            target_platform="discord",
            delivery_strategy="direct",
            **ctx_overrides,
        ),
    )


@pytest.mark.parametrize("kind", [EventKind.SYSTEM_AUDIT, EventKind.MESSAGE_FILE])
def test_non_text_event_does_not_select_renderer(renderer, kind):
    event = replace_event(message(), event_kind=kind)
    ctx = RenderingContext(
        target_adapter=TARGET,
        target_platform="discord",
        delivery_strategy="direct",
    )
    assert not renderer.can_render(event, ctx)
    assert renderer.can_render(message(), ctx)


async def test_matrix_source_renders_origin_code_with_label(renderer):
    result = await render(renderer, source_origin_label="MatrixRoom")
    assert result.payload["text"] == "[MA] River/MatrixRoom: Hello from Matrix"
    assert result.metadata["relay_prefix_rendered"] == "[MA] River/MatrixRoom: "
    assert result.metadata["relay_prefix_template"] == "[MA] {sender}/{origin_label}: "


async def test_presence_keeps_the_event_description(renderer):
    event = replace_event(
        message(),
        event_kind="presence.changed",
        payload={"user": "River", "status": "away"},
    )
    assert (await render(renderer, event)).payload[
        "text"
    ] == "[MA] River: River is now away"


async def test_direct_delivery_keeps_relation_context(renderer):
    event = replace_event(
        message(),
        relations=(
            EventRelation(
                relation_type="thread",
                target_event_id="earlier",
                target_native_ref=None,
                key=None,
                fallback_text="Earlier topic",
            ),
        ),
    )
    result = await render(renderer, event)
    assert result.fallback_applied == "relation_thread"
    assert (
        result.payload["text"]
        == "[MA] River: [thread on: Earlier topic] Hello from Matrix"
    )


async def test_prefix_and_message_share_the_utf8_byte_budget(renderer):
    event = message(text="🌍🌍")
    limit = len("[MA] River: 🌍".encode("utf-8"))
    result = await render(renderer, event, max_text_bytes=limit)
    assert result.payload["text"] == "[MA] River: 🌍"
    assert result.truncated


async def test_attribution_does_not_supply_a_missing_body(renderer):
    assert (await render(renderer, message(text=""))).payload["text"] == ""


async def test_matrix_source_without_label_omits_the_label_segment(renderer):
    result = await render(renderer)
    assert result.payload["text"] == "[MA] River: Hello from Matrix"
    assert result.metadata["relay_prefix_template"] == "[MA] {sender}: "


async def test_mesh_source_carries_its_own_origin_tag(renderer, monkeypatch):
    monkeypatch.setattr(
        "medre.adapters.discord.renderer.project_source_fields",
        project(source_platform="meshtastic"),
    )
    result = await render(renderer, source_origin_label="AptMesh")
    assert result.payload["text"] == "[MT] River/AptMesh: Hello from Matrix"


async def test_discord_source_renders_untagged(renderer, monkeypatch):
    monkeypatch.setattr(
        "medre.adapters.discord.renderer.project_source_fields",
        project(source_platform="discord"),
    )
    result = await render(renderer, source_origin_label="MatrixRoom")
    assert result.payload["text"] == "River: Hello from Matrix"


async def test_simplexchat_source_renders_the_sc_origin_tag(renderer, monkeypatch):
    monkeypatch.setattr(
        "medre.adapters.discord.renderer.project_source_fields",
        project(source_platform="simplexchat"),
    )
    result = await render(renderer, source_origin_label="SimpleX Group")
    assert result.payload["text"] == "[SC] River/SimpleX Group: Hello from Matrix"


async def test_unknown_origin_renders_the_bare_sender(renderer, monkeypatch):
    monkeypatch.setattr(
        "medre.adapters.discord.renderer.project_source_fields",
        project(source_platform=None),
    )
    result = await render(renderer, source_origin_label="MatrixRoom")
    assert result.payload["text"] == "River: Hello from Matrix"


async def test_empty_prefix_disables_attribution(renderer):
    renderer._configs[TARGET] = replace(renderer._configs[TARGET], relay_prefix="")
    result = await render(renderer, source_origin_label="MatrixRoom")
    assert result.payload["text"] == "Hello from Matrix"
    assert not any(key.startswith("relay_prefix_") for key in result.metadata)


async def test_custom_template_is_strict(renderer, monkeypatch):
    monkeypatch.setattr(
        "medre.adapters.discord.renderer.project_source_fields",
        project(source_sender_label="Riverside"),
    )
    renderer._configs[TARGET] = replace(
        renderer._configs[TARGET], relay_prefix="{sender5}: "
    )
    result = await render(renderer, source_origin_label="MatrixRoom")
    assert result.payload["text"] == "River: Hello from Matrix"


async def test_custom_template_rejects_unknown_placeholders(renderer):
    renderer._configs[TARGET] = replace(
        renderer._configs[TARGET], relay_prefix="{unsupported}: "
    )
    with pytest.raises(ValueError, match="Invalid relay_prefix"):
        await render(renderer)


async def test_prefix_counts_against_the_char_budget(renderer):
    result = await render(renderer, max_text_chars=30, source_origin_label="MatrixRoom")
    text = result.payload["text"]
    assert text.startswith("[MA] River/MatrixRoom: ")
    assert len(text) <= 30
    assert result.metadata["truncated"]
    assert result.metadata["max_text_chars"] == 30


async def test_discord_bound_bounds_the_composed_body(renderer):
    long_text = "x" * 5_000
    bounded = await renderer.render(
        message(text=long_text),
        RenderingContext(
            target_adapter=TARGET,
            target_platform="discord",
            delivery_strategy="direct",
            source_origin_label="MatrixRoom",
        ),
    )
    text = bounded.payload["text"]
    assert text.startswith("[MA] River/MatrixRoom: ")
    assert len(text) == DISCORD_TEXT_CHARS
    assert bounded.metadata["truncated"]
    assert bounded.metadata["max_text_chars"] == DISCORD_TEXT_CHARS


def test_config_relay_prefix_default_selects_composed_attribution():
    config = DiscordConfig(TARGET, (CHANNEL,)).validate()
    assert config.relay_prefix is None
    assert config.origin_label == ""
    assert replace(config, relay_prefix=None).validate().relay_prefix is None
    assert replace(config, relay_prefix="").validate().relay_prefix == ""


def test_config_relay_prefix_template_validation():
    with pytest.raises(ValueError, match="Invalid relay_prefix"):
        replace(
            DiscordConfig(TARGET, (CHANNEL,)), relay_prefix="{unsupported}"
        ).validate()
    with pytest.raises(ValueError, match="relay_prefix"):
        replace(DiscordConfig(TARGET, (CHANNEL,)), relay_prefix=True).validate()


@pytest.mark.parametrize(
    "budget",
    [
        {"max_text_chars": len("[MA] River: ")},
        {"max_text_bytes": len("[MA] River: ") + 1},
    ],
)
async def test_budget_cannot_leave_only_attribution(renderer, budget):
    with pytest.raises(ValueError, match="no room for the message body"):
        await render(renderer, message(text="🌍"), **budget)


async def test_unusable_sender_leaves_no_prefix_metadata(renderer, monkeypatch):
    from medre.core.rendering.attribution import RelayAttribution

    monkeypatch.setattr(
        "medre.adapters.discord.renderer.resolve_relay_attribution",
        lambda *args, **kwargs: RelayAttribution(
            source_platform="matrix",
            source_sender_label="\x07",
            source_sender_short_label="   ",
        ),
    )
    result = await render(renderer)
    assert result.payload["text"] == "Hello from Matrix"
    assert not any(key.startswith("relay_prefix_") for key in result.metadata)
