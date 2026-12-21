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

**Native replies.** Under direct delivery a single ``reply`` relation
resolves through the core destination-scoped resolver
(:func:`~medre.core.rendering.relations.destination_native_message_id`).
A bound target emits ``reply`` (the destination snowflake) plus
``reply_must_exist=False`` and ``mentions_reply=False`` in the payload —
Discord then sends a normal message when the target has vanished, so the
budget-checked body remains the readable content — and the relation is
represented so no inline reply prose is duplicated. An unresolved or
wrong-scope target keeps the readable inline quote and reports
``fallback_applied="relation_reply"``.

**Native reactions.** A ``message.reacted`` event whose single relation
carries an explicit emoji key and a destination-scoped target renders
``reaction`` (the key, verbatim) plus ``reaction_target`` and no body
text: Discord attaches one emoji to the target message. Keys Discord
cannot express (bare ASCII reaction codes such as ``+1`` or non-emoji
script text), events of any other kind, unresolved or wrong-scope
targets, extra relations, and the ``fallback_text`` strategy all keep
the readable ``reacted <key> to <target>`` prose under
``fallback_applied="relation_reaction"``.

**Native mutations.** A ``message.edited`` event whose single ``edit``
relation is bound to a destination-scoped target renders the
budget-checked replacement body plus ``edit`` (the destination
snowflake); a ``message.deleted`` event whose bound ``delete`` relation
is the event's only relation renders ``delete`` alone, with no body.
Both are represented on the wire without inline
``[edited]``/``[delete of: …]`` prose. Mutations never act on unproven
targets: events of any other kind, unbound or out-of-scope facts, extra
relations on deletes, and the ``fallback_text`` strategy keep the
readable prose form, and core's delivery gate suppresses unbound
mutations before rendering. When a mutation is the payload's native
operation, a reply relation keeps its readable context in the body
instead of emitting a second operation the delivery gate would refuse.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Mapping, cast

from medre.adapters.metadata import project_source_fields
from medre.core.events import CanonicalEvent, EventKind, EventRelation
from medre.core.events.attachments import attachment_descriptor_from_event_payload
from medre.core.rendering.attribution import (
    TRUNCATABLE_RELAY_LABELS,
    format_checked_relay_prefix,
    format_default_relay_prefix,
    resolve_relay_attribution,
)
from medre.core.rendering.relations import (
    destination_native_message_id,
    reaction_key,
)
from medre.core.rendering.renderer import (
    FallbackApplied,
    RenderingContext,
    RenderingResult,
)
from medre.core.rendering.text import TextRenderer
from medre.core.rendering.text_helpers import (
    compose_relation_text,
    extract_event_text,
    extract_message_body,
    truncate_text,
    truncate_text_bytes,
)

from .adapter import is_discord_emoji_token, snowflake_target

if TYPE_CHECKING:
    from .config import DiscordConfig

_TEXT_RENDERER = TextRenderer()

# One Discord message carries at most 2000 characters. The adapter's
# capability declaration (``CAPABILITIES.max_text_chars``) and delivery
# gate enforce the same bound.
TEXT_CHARS_LIMIT = 2_000


def _mutation_fact_bound_owned(relation: EventRelation) -> bool:
    """Whether the relation carries a ``bound_owned`` destination fact.

    ``bound`` is referential authority, not mutation authority, and core's
    resolver accepts either bound status, so the renderer checks the fact
    status itself instead of leaning on core's Phase 2.75 gate alone: a
    native edit or delete must be proven owned, never merely referenced.
    """
    fact = relation.target_fact
    return fact is not None and fact.status == "bound_owned"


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
            and (
                event.event_kind == EventKind.MESSAGE_FILE
                or _TEXT_RENDERER.can_render(event, ctx)
            )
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

        is_fallback = ctx.delivery_strategy == "fallback_text"

        # A ``message.file`` event renders natively only when its primary
        # descriptor references durable retained content under direct
        # delivery; a descriptor-only state, the fallback strategy, and a
        # policy that never retained the bytes all keep the readable prose
        # form — content is never fabricated.
        file_descriptor = None
        native_attachment = False
        if event.event_kind == EventKind.MESSAGE_FILE:
            file_descriptor = attachment_descriptor_from_event_payload(event.payload)
            if file_descriptor is None:
                raise ValueError("Discord file event carries no attachment descriptor")
            native_attachment = file_descriptor.retained and not is_fallback

        # A bound edit replaces the target message's body natively; a bound
        # delete removes it. Mutations render natively only when the event
        # kind matches the relation and a bound_owned fact proves the
        # destination target: require_fact refuses the factless bare ref,
        # and the explicit bound_owned status check refuses a merely bound
        # fact — referential authority, not mutation authority. Neither
        # check leans on core's Phase 2.75 gate alone, so the prose branches
        # below stay the honest degradation.
        native_edit: tuple[EventRelation, str] | None = None
        native_delete: tuple[EventRelation, str] | None = None
        if not is_fallback and ctx.target_channel:
            edits = [rel for rel in event.relations if rel.relation_type == "edit"]
            deletes = [rel for rel in event.relations if rel.relation_type == "delete"]
            if len(edits) == 1 and event.event_kind == EventKind.MESSAGE_EDITED:
                edit_target = destination_native_message_id(
                    edits[0], target_adapter, ctx.target_channel, require_fact=True
                )
                if (
                    # The resolver scopes by adapter and channel but returns
                    # the stored reference verbatim, so only a positive
                    # Discord snowflake selects the native form; anything
                    # else keeps the readable prose instead of a payload the
                    # delivery gate would permanently refuse.
                    edit_target is not None
                    and snowflake_target(edit_target) is not None
                    and _mutation_fact_bound_owned(edits[0])
                ):
                    native_edit = (edits[0], edit_target)
            elif (
                len(deletes) == 1
                and len(event.relations) == 1
                and event.event_kind == EventKind.MESSAGE_DELETED
            ):
                delete_target = destination_native_message_id(
                    deletes[0], target_adapter, ctx.target_channel, require_fact=True
                )
                if (
                    delete_target is not None
                    and snowflake_target(delete_target) is not None
                    and _mutation_fact_bound_owned(deletes[0])
                ):
                    native_delete = (deletes[0], delete_target)
        # Under direct delivery one reply relation may resolve to a
        # destination-scoped native message ID; everything else keeps the
        # composed inline relation prose. When a mutation is the payload's
        # native operation, the reply keeps its readable context in the body
        # instead of emitting a second operation the delivery gate refuses.
        replies = [rel for rel in event.relations if rel.relation_type == "reply"]
        reply_relation = replies[0] if len(replies) == 1 else None
        native_reply_id: str | None = None
        if not is_fallback and reply_relation is not None and ctx.target_channel:
            native_reply_id = destination_native_message_id(
                reply_relation, target_adapter, ctx.target_channel
            )
        if native_edit is not None or native_delete is not None:
            native_reply_id = None
        # A reaction renders natively only when it is a reacted event's
        # single relation and its target resolves in this destination: a
        # reaction send carries no body text, so any other relation's or
        # kind's readable context must keep the prose form.
        native_reaction: tuple[EventRelation, str, str] | None = None
        if (
            not is_fallback
            and native_reply_id is None
            and native_edit is None
            and ctx.target_channel
            and event.event_kind == EventKind.MESSAGE_REACTED
            and len(event.relations) == 1
            and event.relations[0].relation_type == "reaction"
        ):
            relation = event.relations[0]
            try:
                key = reaction_key(relation)
            except ValueError:
                key = None
            if key is not None and is_discord_emoji_token(key):
                reaction_target = destination_native_message_id(
                    relation, target_adapter, ctx.target_channel
                )
                # The same deliverability demand as the mutations: a
                # resolved target outside the snowflake shape keeps the
                # prose form.
                if (
                    reaction_target is not None
                    and snowflake_target(reaction_target) is not None
                ):
                    native_reaction = (relation, reaction_target, key)
        represented = (
            *(
                (reply_relation,)
                if reply_relation is not None and native_reply_id is not None
                else ()
            ),
            *(native_edit[:1] if native_edit is not None else ()),
            *(native_delete[:1] if native_delete is not None else ()),
            *(native_reaction[:1] if native_reaction is not None else ()),
        )
        body = extract_message_body(event)
        if represented:
            text = compose_relation_text(event, body, represented=represented)
        else:
            text = extract_event_text(event)
        if file_descriptor is not None and not native_attachment:
            # The unavailable state describes the attachment honestly: the
            # source-declared name in a bounded prose marker, with the
            # caption kept as the readable content.
            marker = (
                f"[file] {file_descriptor.filename}"
                if file_descriptor.filename
                else "[file]"
            )
            text = f"{marker}: {text}" if text.strip() else marker
        # A native edit replaces the target's body, so every relation's
        # inline context — reply prose, thread prose, reaction prose — is
        # prose inside the replacement payload: the body reserves the
        # budget and the prose survives only beside it.
        relation_prose = ""
        if native_edit is not None and any(
            rel not in represented for rel in event.relations
        ):
            if body and text.endswith(body):
                relation_prose = text[: -len(body) - 1]
            elif not body:
                relation_prose = text

        prefix_template = adapter_config.relay_prefix
        has_body = bool(text)
        apply_prefix = prefix_template != "" and bool(text.strip())
        resolved_prefix_template = ""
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
                prefix_result = format_default_relay_prefix(
                    attr, target_platform=self._PLATFORM
                )
            else:
                prefix_result = format_checked_relay_prefix(
                    prefix_template, attr, truncatable=TRUNCATABLE_RELAY_LABELS
                )
            resolved_prefix_template = prefix_result.template_used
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
        if relation_prose and (
            len(rendered_prefix) + len(relation_prose) + 1 + len(body) > max_text_chars
            or (
                ctx.max_text_bytes is not None
                and len(text.encode("utf-8")) > ctx.max_text_bytes
            )
        ):
            # The replacement body reserves both budgets: the relation prose
            # drops from the edited body instead of the body yielding to it.
            text = rendered_prefix + body
            relation_prose = ""

        original_length = len(text)
        text, truncated_chars = truncate_text(text, max_text_chars=max_text_chars)
        text, truncated_bytes, _, _ = truncate_text_bytes(text, ctx.max_text_bytes)
        was_truncated = truncated_chars or truncated_bytes
        # A body-less edit payload would replace the target's body with a
        # prose fragment, so refuse while any retained prose still covers
        # everything past the prefix — or while the surviving fragment past
        # the prefix and retained prose is whitespace only: the length check
        # alone would still pass a payload whose body space survived
        # truncation and blank out the target's body.
        prose_room = len(rendered_prefix) + (
            (len(relation_prose) + 1) if relation_prose else 0
        )
        # A native edit must carry its replacement fragment even when the
        # composed text is empty: an empty payload would only meet the
        # delivery gate's permanent refusal there, so the render refuses
        # first and the event keeps its prose degradation instead.
        if (has_body or native_edit is not None) and (
            len(text) <= prose_room or not text[prose_room:].strip()
        ):
            raise ValueError("Discord text budget leaves no room for the message body")

        content: dict[str, object] = {}
        if native_reaction is not None:
            content["reaction"] = native_reaction[2]
            content["reaction_target"] = native_reaction[1]
        elif native_delete is not None:
            content["delete"] = native_delete[1]
        else:
            content["text"] = text
            if native_attachment and file_descriptor is not None:
                content["attachment"] = file_descriptor.to_payload()
        if native_edit is not None:
            content["edit"] = native_edit[1]
        if native_reply_id is not None:
            content["reply"] = native_reply_id
            content["reply_must_exist"] = False
            content["mentions_reply"] = False

        if native_delete is not None:
            discord_operation = "delete_message"
        elif native_edit is not None:
            discord_operation = "edit_message"
        elif native_reaction is not None:
            discord_operation = "add_reaction"
        else:
            discord_operation = "create_message"
        metadata: dict[str, object] = {
            "renderer": self.name,
            "discord_operation": discord_operation,
            "original_length": original_length,
            "rendered_length": len(text),
            "max_text_chars": max_text_chars,
            "truncated": was_truncated,
        }

        relation = next(
            (rel for rel in event.relations if rel not in represented), None
        )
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

        if resolved_prefix_template:
            metadata["relay_prefix_template"] = resolved_prefix_template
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
