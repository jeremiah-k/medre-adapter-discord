"""Cross-transport sender attribution and native replies in the Discord renderer.

The default (unset) ``relay_prefix`` composes
``[{origin_code}] {sender}/{origin_label}: `` from projected source data,
with the ``/{origin_label}`` segment omitted when no label resolved. The
origin code names the ORIGIN transport. Same-transport and unknown-origin
sources render the untagged sender; an explicit empty ``relay_prefix``
disables attribution; any other string is a strict custom template. The
Discord character budget bounds prefix plus text, never the prefix alone.

A reply relation under direct delivery resolves through the core
destination-scoped resolver; a bound target emits the native reply payload
(``reply``/``reply_must_exist``/``mentions_reply``) without duplicating the
inline reply prose, while unresolved or wrong-scope targets keep the
readable inline quote under ``relation_reply``.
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
    NativeRef,
)
from medre.core.events.attachments import AttachmentDescriptor
from medre.core.events.canonical import RelationTargetFact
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
    ctx_overrides.setdefault("delivery_strategy", "direct")
    return await renderer.render(
        message() if event is None else event,
        RenderingContext(
            target_adapter=TARGET,
            target_platform="discord",
            **ctx_overrides,
        ),
    )


def reply(
    *,
    ref: NativeRef | None = None,
    fact: RelationTargetFact | None = None,
    fallback_text: str | None = "Earlier topic",
) -> CanonicalEvent:
    relation = EventRelation(
        relation_type="reply",
        target_event_id="canonical-target",
        target_native_ref=ref,
        key=None,
        fallback_text=fallback_text,
        target_fact=fact,
    )
    return replace_event(message(), relations=(relation,))


async def test_bound_reply_renders_the_native_payload(renderer):
    event = reply(ref=NativeRef(TARGET, CHANNEL, "111"))
    result = await render(renderer, event, target_channel=CHANNEL)
    assert result.payload == {
        "text": "[MA] River: Hello from Matrix",
        "reply": "111",
        "reply_must_exist": False,
        "mentions_reply": False,
    }
    assert result.fallback_applied is None


async def test_bound_fact_renders_the_native_payload(renderer):
    fact = RelationTargetFact(
        status="bound",
        adapter=TARGET,
        native_channel_id=CHANNEL,
        native_message_id="222",
    )
    result = await render(renderer, reply(fact=fact), target_channel=CHANNEL)
    assert result.payload["reply"] == "222"
    assert result.payload["reply_must_exist"] is False
    assert result.payload["mentions_reply"] is False
    assert "replying to" not in result.payload["text"]
    assert result.fallback_applied is None


async def test_native_reply_body_shares_the_char_budget(renderer):
    event = reply(ref=NativeRef(TARGET, CHANNEL, "111"), fallback_text=None)
    result = await render(renderer, event, target_channel=CHANNEL, max_text_chars=20)
    assert result.payload["text"] == "[MA] River: Hello fr"
    assert len(result.payload["text"]) == 20
    assert result.payload["reply"] == "111"
    assert result.metadata["truncated"] is True


@pytest.mark.parametrize(
    "event",
    [
        reply(),  # no native target resolved
        reply(ref=NativeRef(TARGET, "999", "111")),  # different channel
        reply(ref=NativeRef("tg-bridge", CHANNEL, "111")),  # different adapter
        reply(
            fact=RelationTargetFact(
                status="out_of_scope",
                adapter=TARGET,
                native_channel_id=CHANNEL,
                native_message_id="111",
            )
        ),
    ],
)
async def test_unresolved_reply_keeps_readable_inline_text(renderer, event):
    result = await render(renderer, event, target_channel=CHANNEL)
    assert result.payload == {
        "text": "[MA] River: [replying to: Earlier topic] Hello from Matrix"
    }
    assert result.fallback_applied == "relation_reply"


def reaction(
    *,
    key: str = "\U0001f44d",
    ref: NativeRef | None = None,
    fact: RelationTargetFact | None = None,
    fallback_text: str | None = "Earlier topic",
    total: int = 1,
) -> CanonicalEvent:
    relation = EventRelation(
        relation_type="reaction",
        target_event_id="canonical-target",
        target_native_ref=ref,
        key=key,
        fallback_text=fallback_text,
        target_fact=fact,
    )
    return replace_event(
        message(),
        event_kind=EventKind.MESSAGE_REACTED,
        payload={"key": key},
        relations=(relation, *(((relation,) * (total - 1)) if total > 1 else ())),
    )


async def test_bound_reaction_renders_the_native_payload(renderer):
    event = reaction(ref=NativeRef(TARGET, CHANNEL, "111"))
    result = await render(renderer, event, target_channel=CHANNEL)
    assert result.payload == {
        "reaction": "\U0001f44d",
        "reaction_target": "111",
    }
    assert result.fallback_applied is None
    assert result.metadata["discord_operation"] == "add_reaction"


async def test_bound_fact_renders_the_native_reaction_payload(renderer):
    fact = RelationTargetFact(
        status="bound_owned",
        adapter=TARGET,
        native_channel_id=CHANNEL,
        native_message_id="222",
    )
    result = await render(renderer, reaction(fact=fact), target_channel=CHANNEL)
    assert result.payload == {"reaction": "\U0001f44d", "reaction_target": "222"}


async def test_only_reacted_events_render_a_native_reaction(renderer):
    # An authored message that merely carries a reaction relation keeps its
    # body: a native reaction artifact cannot carry the text too.
    event = replace_event(
        reaction(ref=NativeRef(TARGET, CHANNEL, "111")),
        event_kind="message.created",
        payload={"text": "Hello from Matrix"},
    )
    result = await render(renderer, event, target_channel=CHANNEL)
    assert set(result.payload) == {"text"}
    assert "Hello from Matrix" in result.payload["text"]
    assert "reaction" not in result.payload
    assert result.fallback_applied == "relation_reaction"


async def test_custom_emoji_key_reaches_the_payload_verbatim(renderer):
    event = reaction(key="<:shake:999>", ref=NativeRef(TARGET, CHANNEL, "111"))
    result = await render(renderer, event, target_channel=CHANNEL)
    assert result.payload["reaction"] == "<:shake:999>"


@pytest.mark.parametrize(
    "key",
    [
        "<:wave:18446744073709551616>",  # 2**64: past the snowflake range
        "<:wave:0123>",  # not a positive decimal identity
    ],
)
async def test_out_of_range_custom_emoji_id_keeps_readable_prose(renderer, key):
    # A mention whose captured id is not a positive snowflake is not a
    # Discord emoji: the reaction keeps its readable prose instead of
    # selecting a native delivery the API would refuse.
    event = reaction(key=key, ref=NativeRef(TARGET, CHANNEL, "111"))
    result = await render(renderer, event, target_channel=CHANNEL)
    assert "reaction" not in result.payload
    assert result.fallback_applied == "relation_reaction"


async def test_largest_in_range_custom_emoji_id_renders_natively(renderer):
    # 2**64 - 1 is a valid snowflake and stays on the native path.
    event = reaction(
        key="<:wave:18446744073709551615>", ref=NativeRef(TARGET, CHANNEL, "111")
    )
    result = await render(renderer, event, target_channel=CHANNEL)
    assert result.payload["reaction"] == "<:wave:18446744073709551615>"


async def test_fully_qualified_arrow_key_renders_the_native_reaction(renderer):
    # The math-category arrow is an emoji only in its fully-qualified VS16
    # form; the destination-resolved reaction renders natively instead of
    # degrading to prose.
    event = reaction(key="\u2194\ufe0f", ref=NativeRef(TARGET, CHANNEL, "111"))
    result = await render(renderer, event, target_channel=CHANNEL)
    assert result.payload["reaction"] == "\u2194\ufe0f"


async def test_unrenderable_reaction_key_keeps_readable_prose(renderer):
    event = reaction(key="+1", ref=NativeRef(TARGET, CHANNEL, "111"))
    result = await render(renderer, event, target_channel=CHANNEL)
    assert result.payload["text"].startswith("[MA] River: reacted +1 to")
    assert result.fallback_applied == "relation_reaction"


@pytest.mark.parametrize(
    "key",
    [
        "👍👍",  # two symbols standing side by side are two emoji
        "👍🏻👍",  # a modifier ends its sequence; the next base is a second
        "👍\u200d",  # a ZWJ with no joined base is an incomplete sequence
        "\U0001f1fa",  # one regional indicator is an incomplete flag pair
        "\U0001f1fa\U0001f1f8\U0001f1f4\U0001f1f7",  # two flags are two emoji
        "\U0001f1fa\U0001f1f8\U0001f44d",  # a flag and a symbol are two emoji
        "\U0001f600\u20e3",  # a keycap mark completes only a keycap base
        "1\u20e3",  # the keycap sequence needs its variation selector too
        "\U0001f3f4\U000e0067\U000e0062",  # a tag run without its cancel tag
        "\U0001f44d\U000e0067\U000e007f",  # tag characters follow only the flag base
        "\U0001f3f4\U000e0067x\U000e007f",  # a non-tag byte inside the tag run
        (
            "\U0001f3f4\U000e0067\U000e0062\U000e0065\U000e006e\U000e0067\U000e007f"
            "\U0001f44d"
        ),  # a completed tag sequence and a symbol are two emoji
    ],
)
async def test_multi_emoji_keys_keep_readable_prose(renderer, key):
    # A reaction send carries exactly one emoji; a key holding several
    # sequences is not one reaction, so the prose form carries it.
    from medre.adapters.discord.adapter import is_discord_emoji_token

    assert is_discord_emoji_token(key) is False
    event = reaction(key=key, ref=NativeRef(TARGET, CHANNEL, "111"))
    result = await render(renderer, event, target_channel=CHANNEL)
    assert "reaction" not in result.payload
    assert result.fallback_applied == "relation_reaction"


@pytest.mark.parametrize(
    "key",
    [
        "👍",  # single unqualified symbol
        "1️⃣",  # completed keycap sequence
        "\u2194\ufe0f",  # fully-qualified arrow
        "👍\ufe0f",  # VS16-completed symbol
        "👍\U0001f3fb",  # skin-tone modifier completes the same sequence
        "👨\u200d👩\u200d👧",  # one ZWJ-joined family emoji
        "\U0001f1fa\U0001f1f8",  # one regional-indicator pair forms a flag
        "\U0001f3f4\U000e007f",  # the cancel-tag black flag completes a tag sequence
        "\U0001f3f4\U000e0067\U000e0062\U000e0065\U000e006e\U000e0067\U000e007f",
        # ...the England flag: one RGI tag sequence is one emoji
        "\U0001f3f4\U000e0067\U000e0062\U000e0073\U000e0063\U000e0074\U000e007f",
        # ...the Scotland flag
        "\U0001f3f4\U000e0067\U000e0062\U000e0073\U000e0077\U000e0079\U000e007f",
        # ...the Wales flag
    ],
)
async def test_single_sequence_keys_render_natively(renderer, key):
    from medre.adapters.discord.adapter import is_discord_emoji_token

    assert is_discord_emoji_token(key) is True
    event = reaction(key=key, ref=NativeRef(TARGET, CHANNEL, "111"))
    result = await render(renderer, event, target_channel=CHANNEL)
    assert result.payload["reaction"] == key


@pytest.mark.parametrize(
    "event",
    [
        reaction(),  # no native target resolved
        reaction(ref=NativeRef(TARGET, "999", "111")),  # different channel
        reaction(ref=NativeRef("tg-bridge", CHANNEL, "111")),  # different adapter
        # more than one reaction relation, each with a resolvable target
        reaction(total=2, ref=NativeRef(TARGET, CHANNEL, "111")),
    ],
)
async def test_unresolved_reaction_keeps_readable_prose(renderer, event):
    result = await render(renderer, event, target_channel=CHANNEL)
    assert set(result.payload) == {"text"}
    assert "reacted \U0001f44d to" in result.payload["text"]
    assert result.fallback_applied == "relation_reaction"


@pytest.mark.parametrize(
    "kind",
    ["edit", "delete"],
)
async def test_non_snowflake_mutation_target_keeps_readable_prose(renderer, kind):
    # The destination resolver returns a stored reference verbatim, so a
    # bound target outside the snowflake shape cannot select the native
    # mutation: the relation keeps readable prose instead of a payload the
    # delivery gate would permanently refuse.
    event = mutation(
        kind,
        fact=RelationTargetFact(
            status="bound_owned",
            adapter=TARGET,
            native_channel_id=CHANNEL,
            native_message_id="not-a-snowflake",
        ),
    )
    result = await render(renderer, event, target_channel=CHANNEL)
    assert set(result.payload) == {"text"}
    assert result.fallback_applied == f"relation_{kind}"


async def test_non_snowflake_reaction_target_keeps_readable_prose(renderer):
    # The same deliverability demand applies to the reaction target: a raw
    # reference resolving to a non-snowflake id keeps the prose form.
    event = reaction(ref=NativeRef(TARGET, CHANNEL, "not-a-snowflake"))
    result = await render(renderer, event, target_channel=CHANNEL)
    assert set(result.payload) == {"text"}
    assert "reacted \U0001f44d to" in result.payload["text"]
    assert result.fallback_applied == "relation_reaction"


async def test_fallback_strategy_never_emits_the_native_reaction(renderer):
    event = reaction(ref=NativeRef(TARGET, CHANNEL, "111"))
    result = await render(
        renderer, event, target_channel=CHANNEL, delivery_strategy="fallback_text"
    )
    assert set(result.payload) == {"text"}
    assert result.fallback_applied == "strategy_fallback_text"
    assert result.metadata["strategy_relation_type"] == "reaction"


async def test_reaction_requires_one_relation_in_total(renderer):
    thread_relation = EventRelation(
        relation_type="thread",
        target_event_id="earlier",
        target_native_ref=None,
        key=None,
        fallback_text="Earlier topic",
    )
    event = replace_event(
        reaction(ref=NativeRef(TARGET, CHANNEL, "111")),
        relations=(
            *reaction(ref=NativeRef(TARGET, CHANNEL, "111")).relations,
            thread_relation,
        ),
    )
    result = await render(renderer, event, target_channel=CHANNEL)
    assert "reaction" not in result.payload
    assert "[thread on: Earlier topic]" in result.payload["text"]
    assert "reacted \U0001f44d to" in result.payload["text"]


async def test_reaction_prose_shares_the_char_budget(renderer):
    long_key = "\U0001f44d" * 2_000
    event = reaction(
        key=long_key, ref=NativeRef(TARGET, CHANNEL, "111"), fallback_text=None
    )
    result = await render(renderer, event, target_channel=CHANNEL)
    assert len(result.payload["text"]) == DISCORD_TEXT_CHARS
    assert result.metadata["truncated"] is True


def mutation(
    kind: str,
    *,
    text: str | None = "Hello from Matrix",
    ref: NativeRef | None = None,
    fact: RelationTargetFact | None = None,
    fallback_text: str | None = "Earlier topic",
) -> CanonicalEvent:
    relation = EventRelation(
        relation_type=kind,
        target_event_id="canonical-target",
        target_native_ref=ref,
        key=None,
        fallback_text=fallback_text,
        target_fact=fact,
    )
    payload: dict[str, object] = {}
    if text is not None:
        payload["text"] = text
    return replace_event(
        message(),
        event_kind=(
            EventKind.MESSAGE_EDITED if kind == "edit" else EventKind.MESSAGE_DELETED
        ),
        payload=payload,
        relations=(relation,),
    )


async def test_bound_owned_edit_renders_the_native_payload(renderer):
    event = mutation(
        "edit",
        fact=RelationTargetFact(
            status="bound_owned",
            adapter=TARGET,
            native_channel_id=CHANNEL,
            native_message_id="111",
        ),
    )
    result = await render(renderer, event, target_channel=CHANNEL)
    assert result.payload["text"] == "[MA] River: Hello from Matrix"
    assert result.payload["edit"] == "111"
    assert "[edited]" not in result.payload["text"]
    assert "[edit of" not in result.payload["text"]
    assert result.fallback_applied is None
    assert result.metadata["discord_operation"] == "edit_message"


async def test_bound_owned_fact_renders_the_native_edit(renderer):
    fact = RelationTargetFact(
        status="bound_owned",
        adapter=TARGET,
        native_channel_id=CHANNEL,
        native_message_id="222",
    )
    result = await render(renderer, mutation("edit", fact=fact), target_channel=CHANNEL)
    assert result.payload["edit"] == "222"


@pytest.mark.parametrize(
    "kind",
    ["edit", "delete"],
)
async def test_only_mutation_events_render_a_native_mutation(renderer, kind):
    # An event of another kind that carries a bound mutation relation keeps
    # the readable prose; a native artifact cannot be driven by a relation
    # alone. The mutation carries a bound_owned fact so the kind guard, not
    # the fact gate, is the sole refusal reason under test.
    event = replace_event(
        mutation(
            kind,
            text=None,
            fact=RelationTargetFact(
                status="bound_owned",
                adapter=TARGET,
                native_channel_id=CHANNEL,
                native_message_id="111",
            ),
        ),
        event_kind="message.created",
    )
    result = await render(renderer, event, target_channel=CHANNEL)
    assert set(result.payload) == {"text"}
    assert f"[{kind} of: Earlier topic]" in result.payload["text"]
    assert result.fallback_applied == f"relation_{kind}"


async def test_an_edit_suppresses_the_native_reply_and_keeps_its_context(renderer):
    # One mutation is the payload's native operation; the reply keeps its
    # readable context in the edited body instead of a second operation the
    # delivery gate refuses. The event is the same edit-with-reply pair the
    # budget tests exercise, so a setup change moves every test together.
    event = edit_with_reply()
    result = await render(renderer, event, target_channel=CHANNEL)
    assert set(result.payload) == {"text", "edit"}
    assert "[replying to: Earlier topic]" in result.payload["text"]
    assert result.payload["edit"] == "111"
    assert result.fallback_applied == "relation_reply"


def edit_with_reply() -> CanonicalEvent:
    edit_fact = RelationTargetFact(
        status="bound_owned",
        adapter=TARGET,
        native_channel_id=CHANNEL,
        native_message_id="111",
    )
    return replace_event(
        mutation("edit", fact=edit_fact),
        relations=(
            reply(ref=NativeRef(TARGET, CHANNEL, "222")).relations[0],
            mutation("edit", fact=edit_fact).relations[0],
        ),
    )


async def test_edit_budget_reserves_the_replacement_body(renderer):
    # Prefix plus reply prose leave no room for the body at this budget, so
    # the prose drops and the body keeps the budget; the payload is never a
    # body-less edit.
    result = await render(
        renderer, edit_with_reply(), target_channel=CHANNEL, max_text_chars=24
    )
    assert result.payload["edit"] == "111"
    assert "[replying to" not in result.payload["text"]
    assert result.payload["text"] == "[MA] River: Hello from M"
    assert result.metadata["truncated"] is True
    assert result.fallback_applied == "relation_reply"


async def test_edit_budget_that_fits_prefix_and_body_drops_only_the_prose(renderer):
    # The body reserves the budget first: a budget that holds prefix and
    # body but not the reply prose delivers the intact body with the edit
    # attached.
    result = await render(
        renderer, edit_with_reply(), target_channel=CHANNEL, max_text_chars=29
    )
    assert result.payload == {
        "text": "[MA] River: Hello from Matrix",
        "edit": "111",
    }
    assert result.metadata["truncated"] is False


async def test_edit_byte_budget_that_fits_prefix_and_body_drops_only_the_prose(
    renderer,
):
    # The byte budget decides the prose drop like the character budget: a
    # budget that holds prefix and body in bytes but not the reply prose
    # delivers the intact body instead of raising on the prose's bytes.
    result = await render(
        renderer, edit_with_reply(), target_channel=CHANNEL, max_text_bytes=29
    )
    assert result.payload == {
        "text": "[MA] River: Hello from Matrix",
        "edit": "111",
    }
    assert result.metadata["truncated"] is False


def edit_with_thread() -> CanonicalEvent:
    edit_fact = RelationTargetFact(
        status="bound_owned",
        adapter=TARGET,
        native_channel_id=CHANNEL,
        native_message_id="111",
    )
    thread = EventRelation(
        relation_type="thread",
        target_event_id="canonical-target",
        target_native_ref=None,
        key=None,
        fallback_text="Earlier topic",
        target_fact=None,
    )
    return replace_event(
        mutation("edit", fact=edit_fact),
        relations=(thread, mutation("edit", fact=edit_fact).relations[0]),
    )


async def test_edit_budget_reserves_the_body_from_thread_prose(renderer):
    # A thread relation beside a native edit is relation prose too: it
    # drops when the budget cannot hold it beside the body, and the
    # replacement is never a fragment of the thread prose.
    result = await render(
        renderer, edit_with_thread(), target_channel=CHANNEL, max_text_chars=29
    )
    assert result.payload == {
        "text": "[MA] River: Hello from Matrix",
        "edit": "111",
    }
    assert "[thread on" not in result.payload["text"]
    assert result.metadata["truncated"] is False


async def test_thread_prose_survives_when_both_budgets_fit(renderer):
    # A thread relation that fits beside the body under both budgets keeps
    # its readable context in the replacement body.
    result = await render(renderer, edit_with_thread(), target_channel=CHANNEL)
    assert result.payload["text"] == (
        "[MA] River: [thread on: Earlier topic] Hello from Matrix"
    )
    assert result.payload["edit"] == "111"


async def test_edit_budget_leaving_no_room_for_the_body_is_refused(renderer):
    # A budget that cannot hold the body alone must refuse, not ship a
    # prose fragment as the replacement body.
    with pytest.raises(ValueError, match="no room for the message body"):
        await render(
            renderer, edit_with_reply(), target_channel=CHANNEL, max_text_chars=12
        )


async def test_edit_budget_leaving_only_whitespace_body_is_refused(renderer):
    # A budget that truncates the body to a single blank would pass the
    # length check and still blank the target's body out, because the
    # attribution prefix keeps the payload nonblank: with the 12-character
    # prefix, a body of " Hello" and a 13-character limit, exactly one body
    # space survives truncation. The surviving body fragment itself must
    # hold a non-whitespace character, and a body whose first character
    # survives still renders.
    edit_fact = RelationTargetFact(
        status="bound_owned",
        adapter=TARGET,
        native_channel_id=CHANNEL,
        native_message_id="111",
    )
    event = mutation("edit", text=" Hello", fact=edit_fact)
    with pytest.raises(ValueError, match="no room for the message body"):
        await render(renderer, event, target_channel=CHANNEL, max_text_chars=13)
    result = await render(
        renderer, edit_with_reply(), target_channel=CHANNEL, max_text_chars=14
    )
    assert result.payload["text"] == "[MA] River: He"
    assert result.payload["edit"] == "111"


async def test_bodyless_edit_carrying_only_reply_prose_is_refused(renderer):
    # An edited event with no replacement body renders its reply context as
    # prose only; sending it would replace the target's body with that
    # prose, so the renderer refuses.
    edit_fact = RelationTargetFact(
        status="bound_owned",
        adapter=TARGET,
        native_channel_id=CHANNEL,
        native_message_id="111",
    )
    event = replace_event(
        mutation("edit", text=None, fact=edit_fact),
        relations=(
            reply(ref=NativeRef(TARGET, CHANNEL, "222")).relations[0],
            mutation("edit", text=None, fact=edit_fact).relations[0],
        ),
    )
    with pytest.raises(ValueError, match="no room for the message body"):
        await render(renderer, event, target_channel=CHANNEL)


async def test_bodyless_native_edit_without_prose_is_refused(renderer):
    # A bound_owned edit whose event carries no replacement body and no
    # other relation composes an empty text; the delivery gate would
    # permanently refuse that payload, so the renderer refuses here and
    # the event keeps its prose degradation instead.
    edit_fact = RelationTargetFact(
        status="bound_owned",
        adapter=TARGET,
        native_channel_id=CHANNEL,
        native_message_id="111",
    )
    event = mutation("edit", text=None, fact=edit_fact)
    with pytest.raises(ValueError, match="no room for the message body"):
        await render(renderer, event, target_channel=CHANNEL)


async def test_bound_owned_delete_renders_the_native_payload(renderer):
    event = mutation(
        "delete",
        text=None,
        fact=RelationTargetFact(
            status="bound_owned",
            adapter=TARGET,
            native_channel_id=CHANNEL,
            native_message_id="111",
        ),
    )
    result = await render(renderer, event, target_channel=CHANNEL)
    assert result.payload == {"delete": "111"}
    assert result.fallback_applied is None
    assert result.metadata["discord_operation"] == "delete_message"
    assert not any(key.startswith("relay_prefix_") for key in result.metadata)


@pytest.mark.parametrize(
    "kind",
    ["edit", "delete"],
)
async def test_unbound_mutations_keep_readable_prose(renderer, kind):
    # The edit case carries a replacement body, so the missing binding —
    # not a missing body — is the reason the payload keeps prose.
    result = await render(
        renderer,
        mutation(kind, text=None if kind == "delete" else "Hello from Matrix"),
        target_channel=CHANNEL,
    )
    assert set(result.payload) == {"text"}
    assert f"[{kind} of: Earlier topic]" in result.payload["text"]
    assert result.fallback_applied == f"relation_{kind}"


@pytest.mark.parametrize(
    "kind",
    ["edit", "delete"],
)
async def test_raw_ref_mutations_keep_readable_prose(renderer, kind):
    # Q13: a bare exact-scope ref without a bound_owned fact never renders
    # a native mutation — the renderer refuses it itself instead of leaning
    # on core's Phase 2.75 gate alone.
    # The edit case carries a replacement body, so the bare reference —
    # not a missing body — is the reason the payload keeps prose.
    event = mutation(
        kind,
        text=None if kind == "delete" else "Hello from Matrix",
        ref=NativeRef(TARGET, CHANNEL, "111"),
    )
    result = await render(renderer, event, target_channel=CHANNEL)
    assert set(result.payload) == {"text"}
    assert f"[{kind} of: Earlier topic]" in result.payload["text"]
    assert result.fallback_applied == f"relation_{kind}"


@pytest.mark.parametrize(
    "kind",
    ["edit", "delete"],
)
async def test_bound_mutation_fact_keeps_readable_prose(renderer, kind):
    # Q13: ``bound`` is referential authority, not mutation authority, and
    # core's resolver accepts either bound status — so the renderer checks
    # bound_owned itself and a hand-built bound fact degrades to prose.
    # The edit case carries a replacement body, so the merely bound fact —
    # not a missing body — is the reason the payload keeps prose.
    event = mutation(
        kind,
        text=None if kind == "delete" else "Hello from Matrix",
        fact=RelationTargetFact(
            status="bound",
            adapter=TARGET,
            native_channel_id=CHANNEL,
            native_message_id="111",
        ),
    )
    result = await render(renderer, event, target_channel=CHANNEL)
    assert set(result.payload) == {"text"}
    assert f"[{kind} of: Earlier topic]" in result.payload["text"]
    assert result.fallback_applied == f"relation_{kind}"


@pytest.mark.parametrize(
    "kind",
    ["edit", "delete"],
)
async def test_wrong_destination_mutation_fact_keeps_readable_prose(renderer, kind):
    # A bound_owned fact bound to another destination proves ownership of a
    # different channel, never this one: the destination-scoped resolver
    # refuses it and the mutation degrades to readable prose instead of
    # mutating a message this destination cannot address.
    # The edit case carries a replacement body, so the wrong destination —
    # not a missing body — is the reason the payload keeps prose.
    event = mutation(
        kind,
        text=None if kind == "delete" else "Hello from Matrix",
        fact=RelationTargetFact(
            status="bound_owned",
            adapter=TARGET,
            native_channel_id="999",
            native_message_id="111",
        ),
    )
    result = await render(renderer, event, target_channel=CHANNEL)
    assert set(result.payload) == {"text"}
    assert f"[{kind} of: Earlier topic]" in result.payload["text"]
    assert result.fallback_applied == f"relation_{kind}"
    assert "edit" not in result.payload
    assert "delete" not in result.payload


async def test_out_of_scope_mutation_fact_keeps_readable_prose(renderer):
    event = mutation(
        "edit",
        fact=RelationTargetFact(
            status="out_of_scope",
            adapter=TARGET,
            native_channel_id=CHANNEL,
            native_message_id="111",
        ),
    )
    result = await render(renderer, event, target_channel=CHANNEL)
    assert "edit" not in result.payload
    assert result.fallback_applied == "relation_edit"


@pytest.mark.parametrize(
    "kind",
    ["edit", "delete"],
)
async def test_fallback_strategy_never_emits_the_native_mutation(renderer, kind):
    # A bound_owned fact keeps the fact gate satisfied so the fallback
    # strategy guard, not the fact gate, is the sole refusal reason under
    # test.
    event = mutation(
        kind,
        text=None if kind == "delete" else "Hello from Matrix",
        fact=RelationTargetFact(
            status="bound_owned",
            adapter=TARGET,
            native_channel_id=CHANNEL,
            native_message_id="111",
        ),
    )
    # The edit case carries a replacement body, so the fallback strategy —
    # not a missing body — is the reason the payload keeps prose.
    result = await render(
        renderer, event, target_channel=CHANNEL, delivery_strategy="fallback_text"
    )
    assert set(result.payload) == {"text"}
    assert result.fallback_applied == "strategy_fallback_text"
    assert result.metadata["strategy_relation_type"] == kind


async def test_kind_marker_survives_without_a_mutation_relation(renderer):
    event = replace_event(
        message(), event_kind=EventKind.MESSAGE_EDITED, payload={"text": "New body"}
    )
    result = await render(renderer, event, target_channel=CHANNEL)
    assert result.payload["text"] == "[MA] River: [edited] New body"


async def test_fallback_strategy_never_emits_the_native_payload(renderer):
    event = reply(ref=NativeRef(TARGET, CHANNEL, "111"))
    result = await render(
        renderer, event, target_channel=CHANNEL, delivery_strategy="fallback_text"
    )
    assert result.payload["text"] == (
        "[MA] River: [replying to: Earlier topic] Hello from Matrix"
    )
    assert set(result.payload) == {"text"}
    assert result.fallback_applied == "strategy_fallback_text"
    assert result.metadata["strategy_relation_type"] == "reply"


async def test_reply_needs_exactly_one_reply_relation(renderer):
    relation = reply(ref=NativeRef(TARGET, CHANNEL, "111")).relations[0]
    event = replace_event(message(), relations=(relation, relation))
    result = await render(renderer, event, target_channel=CHANNEL)
    assert "reply" not in result.payload
    assert "[replying to: Earlier topic]" in result.payload["text"]
    assert result.fallback_applied == "relation_reply"


async def test_unrepresented_relations_still_report_their_fallback(renderer):
    thread_relation = EventRelation(
        relation_type="thread",
        target_event_id="earlier",
        target_native_ref=None,
        key=None,
        fallback_text="Earlier topic",
    )
    reply_event = reply(ref=NativeRef(TARGET, CHANNEL, "111"))
    event = replace_event(
        reply_event,
        relations=(*reply_event.relations, thread_relation),
    )
    result = await render(renderer, event, target_channel=CHANNEL)
    assert result.payload["reply"] == "111"
    assert "[thread on: Earlier topic]" in result.payload["text"]
    assert result.fallback_applied == "relation_thread"


@pytest.mark.parametrize("kind", [EventKind.SYSTEM_AUDIT])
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


HELLO_REF = (
    "sha256:" + "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
)


def file_event_payload(
    *,
    caption: str = "",
    retained: bool = True,
    **fields: object,
) -> CanonicalEvent:
    payload: dict[str, object] = {}
    if caption:
        payload["text"] = caption
    if retained:
        payload["attachment"] = AttachmentDescriptor(
            kind="file",
            filename="notes.txt",
            mime_type="text/plain",
            size_bytes=5,
            content_ref=HELLO_REF,
        ).to_payload()
    else:
        payload["attachment"] = (
            AttachmentDescriptor(kind="file", filename="notes.txt", size_bytes=5)
            .with_unavailable("oversized")
            .to_payload()
        )
    payload.update(fields)
    return CanonicalEvent(
        event_id="discord:ds-bridge:123456789012345678:61",
        event_kind=EventKind.MESSAGE_FILE,
        schema_version=1,
        timestamp=datetime.now(timezone.utc),
        source_adapter="source",
        source_transport_id="matrix",
        source_channel_id="!room:example.org",
        parent_event_id=None,
        lineage=(),
        relations=(),
        payload=payload,
        metadata=EventMetadata(),
    )


async def test_file_events_render_for_discord_targets(renderer):
    assert renderer.can_render(
        file_event_payload(),
        RenderingContext(
            target_adapter=TARGET,
            target_platform="discord",
            delivery_strategy="direct",
        ),
    )
    assert not renderer.can_render(
        file_event_payload(),
        RenderingContext(
            target_adapter="other-bridge",
            target_platform="discord",
            delivery_strategy="direct",
        ),
    )


async def test_retained_attachment_renders_the_native_payload(renderer):
    result = await render(
        renderer, file_event_payload(caption="see notes"), target_channel=CHANNEL
    )
    assert result.payload["attachment"]["content_ref"] == HELLO_REF
    assert result.payload["attachment"]["filename"] == "notes.txt"
    assert result.payload["text"] == "[MA] River: see notes"
    assert result.metadata["discord_operation"] == "create_message"
    assert result.fallback_applied is None


async def test_attachment_only_render_carries_no_caption_text(renderer):
    result = await render(renderer, file_event_payload(), target_channel=CHANNEL)
    assert result.payload["attachment"]["content_ref"] == HELLO_REF
    assert result.payload["text"] == ""
    assert result.metadata["discord_operation"] == "create_message"


async def test_unavailable_attachment_renders_readable_prose(renderer):
    result = await render(
        renderer,
        file_event_payload(caption="see notes", retained=False),
        target_channel=CHANNEL,
    )
    assert "attachment" not in result.payload
    assert "notes.txt" in result.payload["text"]
    assert "see notes" in result.payload["text"]


async def test_fallback_strategy_keeps_attachment_prose(renderer):
    result = await render(
        renderer,
        file_event_payload(retained=True),
        target_channel=CHANNEL,
        delivery_strategy="fallback_text",
    )
    assert "attachment" not in result.payload
    assert "notes.txt" in result.payload["text"]


async def test_bound_reply_renders_with_the_attachment(renderer):
    relation = EventRelation(
        relation_type="reply",
        target_event_id="canonical-target",
        target_native_ref=NativeRef(TARGET, CHANNEL, "111"),
        key=None,
        fallback_text=None,
    )
    event = replace_event(file_event_payload(), relations=(relation,))
    result = await render(renderer, event, target_channel=CHANNEL)
    assert result.payload["attachment"]["content_ref"] == HELLO_REF
    assert result.payload["reply"] == "111"
    assert result.payload["reply_must_exist"] is False
    assert result.payload["mentions_reply"] is False
