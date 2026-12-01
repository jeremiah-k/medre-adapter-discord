"""Discord renderer for target-specific event rendering.

The :class:`DiscordRenderer` converts canonical events into
Discord-ready content payloads (``{"text": ...}`` for one channel
message).

The renderer is initialised with a mapping of adapter IDs to
:class:`~medre.adapters.discord.config.DiscordConfig` instances. At
render time the config for *target_adapter* is resolved from this
mapping — an unknown target raises :class:`KeyError`.

**Cross-transport sender attribution.** With the default (unset)
``relay_prefix`` the renderer composes the shared attribution prefix
from projected source data: foreign sources render
``[{origin_code}] {sender}/{origin_label}: `` — e.g. ``[MA]
River/MatrixRoom: `` — with the ``/{origin_label}`` segment omitted
when no origin label resolved. The origin code names the ORIGIN
transport (``MA`` Matrix, ``BC`` bitchat, ``TG`` Telegram, ``DS``
Discord, ``MC`` MeshCore, ``MT`` Meshtastic, ``LX`` LXMF, ``XM`` XMPP,
``SC`` SimpleX, ``CM`` Chatmail). Same-transport sources and sources
with no projected platform render the untagged ``{sender}: ``. An
explicitly empty ``relay_prefix`` disables attribution entirely; any
other string is a strict custom template.

Discord bounds one message to 2000 characters, and the adapter's
delivery gate refuses longer bodies. The renderer therefore truncates
prefix plus text within the effective character budget (the smaller of
the rendering context budget and the Discord bound) instead of cutting
only the body — the prefix always counts against the budget.
Truncation is reported in rendering metadata, never hidden.
"""

from __future__ import annotations

from dataclasses import replace
from typing import TYPE_CHECKING, Any, Mapping, cast

from medre.adapters.metadata import project_source_fields
from medre.core.events import CanonicalEvent
from medre.core.rendering.attribution import (
    TRUNCATABLE_RELAY_LABELS,
    RelayAttribution,
    format_checked_relay_prefix,
    resolve_relay_attribution,
)
from medre.core.rendering.renderer import (
    FallbackApplied,
    RenderingContext,
    RenderingResult,
)
from medre.core.rendering.text import TextRenderer
from medre.core.rendering.text_helpers import (
    extract_event_text,
    truncate_text,
    truncate_text_bytes,
)

if TYPE_CHECKING:
    from .config import DiscordConfig

_TEXT_RENDERER = TextRenderer()

# One Discord message carries at most 2000 characters. The adapter's
# capability declaration (``CAPABILITIES.max_text_chars``) and delivery
# gate enforce the same bound.
TEXT_CHARS_LIMIT = 2_000

# Origin codes by source platform. The tag names the ORIGIN transport of
# a relayed message: ``[MA]`` marks a Matrix source even on a Discord
# target.
_ORIGIN_CODES: dict[str, str] = {
    "matrix": "MA",
    "bitchat": "BC",
    "telegram": "TG",
    "discord": "DS",
    "meshcore": "MC",
    "meshtastic": "MT",
    "lxmf": "LX",
    "xmpp": "XM",
    "simplexchat": "SC",
    "chatmail": "CM",
}


def _sender_fallback_label(attr: RelayAttribution, event: CanonicalEvent) -> str:
    """Resolve the most human sender label available, never non-printable."""
    sender = (
        attr.source_sender_label
        or attr.source_sender_short_label
        or attr.source_sender_id
        or event.source_transport_id
        or event.source_adapter
    )
    if not sender.isprintable():
        sender = (
            attr.source_sender_id or event.source_transport_id or event.source_adapter
        )
    return sender


def _composed_default_template(attr: RelayAttribution) -> str:
    """Pick the default attribution template from projected origin data.

    Foreign sources carry the origin-code tag and the ``/{origin_label}``
    segment when a label resolved; the same transport and unknown origins
    render the untagged sender.
    """
    platform = attr.source_platform
    code = _ORIGIN_CODES.get(platform) if platform is not None else None
    if code is None or platform == "discord":
        return "{sender}: "
    if attr.source_origin_label:
        return f"[{code}] {{sender}}/{{origin_label}}: "
    return f"[{code}] {{sender}}: "


class DiscordRenderer:
    """Renderer for Discord channel targets.

    Produces content dicts with ``text`` for one channel message.
    """

    name: str = "discord"
    """Platform name this renderer handles (used by the rendering pipeline
    when a platform registry is available)."""

    _PLATFORM: str = "discord"

    def __init__(
        self,
        *,
        configs: Mapping[str, "DiscordConfig"],
        source_attribution: dict[str, Any] | None = None,
    ) -> None:
        if not configs:
            raise ValueError(
                "DiscordRenderer requires at least one adapter config. "
                "Pass a non-empty configs mapping."
            )
        self._configs: dict[str, DiscordConfig] = dict(configs)
        self._source_attribution: dict[str, Any] = dict(source_attribution or {})

    def can_render(self, event: CanonicalEvent, ctx: RenderingContext) -> bool:
        """Return ``True`` for Discord targets with a registered config."""
        return (
            ctx.target_platform == self._PLATFORM
            and ctx.target_adapter in self._configs
            and _TEXT_RENDERER.can_render(event, ctx)
        )

    async def render(
        self,
        event: CanonicalEvent,
        ctx: RenderingContext,
    ) -> RenderingResult:
        """Render a canonical event into a Discord content payload."""
        target_adapter = ctx.target_adapter
        try:
            adapter_config = self._configs[target_adapter]
        except KeyError:
            raise KeyError(
                f"No DiscordConfig registered for target_adapter "
                f"{target_adapter!r}. Known adapters: "
                f"{sorted(self._configs.keys())}"
            ) from None

        text = extract_event_text(event)
        is_fallback = ctx.delivery_strategy == "fallback_text"

        prefix_template = adapter_config.relay_prefix
        apply_prefix = prefix_template != "" and bool(text.strip())
        rendered_prefix = ""
        prefix_formatting_error: str | None = None
        prefix_vars_used: tuple[str, ...] = ()
        prefix_vars_missing: tuple[str, ...] = ()
        prefix_vars_unknown: tuple[str, ...] = ()

        if apply_prefix:
            src_attr_cfg = self._source_attribution.get(event.source_adapter)
            native_data: dict[str, object] = {}
            if event.metadata and event.metadata.native:
                native_data = dict(event.metadata.native.data)

            platform_hint = (
                getattr(src_attr_cfg, "platform", None) if src_attr_cfg else None
            )
            projected = project_source_fields(
                native_data,
                source_adapter=event.source_adapter,
                source_transport_id=event.source_transport_id,
                platform_hint=platform_hint,
            )

            attr = resolve_relay_attribution(
                event,
                source_origin_label=ctx.source_origin_label,
                configured_origin_label=getattr(src_attr_cfg, "origin_label", None),
                source_attribution=ctx.source_attribution,
                projected_fields=projected,
            )
            if prefix_template is None:
                sender = _sender_fallback_label(attr, event)
                attr = replace(attr, source_sender_label=sender)
                prefix_template = _composed_default_template(attr)
            prefix_result = format_checked_relay_prefix(
                prefix_template, attr, truncatable=TRUNCATABLE_RELAY_LABELS
            )
            rendered_prefix = prefix_result.rendered_prefix
            prefix_formatting_error = prefix_result.formatting_error
            prefix_vars_used = prefix_result.variables_used
            prefix_vars_missing = prefix_result.missing_variables
            prefix_vars_unknown = prefix_result.unknown_variables
            if prefix_formatting_error:
                raise ValueError(f"Invalid relay_prefix: {prefix_formatting_error}")
            text = rendered_prefix + text

        selected_max_text_chars = (
            ctx.max_text_chars if ctx.max_text_chars is not None else TEXT_CHARS_LIMIT
        )
        max_text_chars = max(0, min(selected_max_text_chars, TEXT_CHARS_LIMIT))

        original_length = len(text)
        text, truncated_chars = truncate_text(text, max_text_chars=max_text_chars)
        text, truncated_bytes, _, _ = truncate_text_bytes(text, ctx.max_text_bytes)
        was_truncated = truncated_chars or truncated_bytes

        content: dict[str, object] = {"text": text}

        metadata: dict[str, object] = {
            "renderer": self.name,
            "original_length": original_length,
            "rendered_length": len(text),
            "max_text_chars": max_text_chars,
            "truncated": was_truncated,
        }

        relation = event.relations[0] if event.relations else None
        fallback_applied: FallbackApplied | None = None
        if is_fallback:
            fallback_applied = "strategy_fallback_text"
            if relation is not None:
                metadata["strategy_relation_type"] = relation.relation_type
        elif relation is not None:
            # FallbackApplied has one relation_ label per canonical relation type.
            fallback_applied = cast(
                FallbackApplied, f"relation_{relation.relation_type}"
            )

        if apply_prefix:
            metadata["relay_prefix_template"] = prefix_template
            metadata["relay_prefix_rendered"] = rendered_prefix
            metadata["relay_prefix_variables_used"] = prefix_vars_used
            metadata["relay_prefix_missing_variables"] = prefix_vars_missing
            metadata["relay_prefix_unknown_variables"] = prefix_vars_unknown
            metadata["relay_prefix_formatting_error"] = prefix_formatting_error

        return RenderingResult(
            event_id=event.event_id,
            target_adapter=target_adapter,
            target_channel=ctx.target_channel,
            payload=content,
            metadata=metadata,
            truncated=was_truncated,
            fallback_applied=fallback_applied,
        )


def build_discord_renderer(
    *,
    runtime_configs: Mapping[str, Any],
    all_runtime_configs: Mapping[str, Mapping[str, Any]],
    source_attribution: Mapping[str, Any],
) -> DiscordRenderer | None:
    """Build the registered Discord renderer for runtime assembly."""
    del all_runtime_configs
    configs: dict[str, DiscordConfig] = {}
    for rtc in runtime_configs.values():
        if not getattr(rtc, "enabled", False):
            continue
        config = rtc.config
        if config is None:
            continue
        configs[rtc.adapter_id] = config
    if not configs:
        return None
    return DiscordRenderer(
        configs=configs,
        source_attribution=dict(source_attribution),
    )
