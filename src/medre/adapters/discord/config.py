"""SDK-free configuration for a Discord bot."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, Self, cast

from medre.config.model import GenericAdapterRuntimeConfig
from medre.core.rendering.attribution import (
    TRUNCATABLE_RELAY_LABELS,
    validate_relay_prefix,
)

SAMPLE_CHANNEL = "123456789012345678"


def parse_channel(value: object) -> int:
    """Read a canonical positive Discord snowflake without coercion."""
    if (
        not isinstance(value, str)
        or re.fullmatch(r"[1-9][0-9]{0,19}", value) is None
        or int(value) >= 2**64
    ):
        raise ValueError("expected a quoted Discord channel ID")
    return int(value)


@dataclass(frozen=True, slots=True)
class DiscordConfig:
    """Configuration for one Discord bot serving an explicit channel allowlist.

    ``origin_label`` is the platform-neutral source label other transports
    render for messages originating here. ``relay_prefix`` controls the
    outbound attribution prefix: unset (``None``, the default) selects the
    renderer-composed cross-transport attribution
    (``[{origin_code}] {sender}/{origin_label}: ``), an explicit empty
    string disables attribution, and any other string is a strict custom
    template prepended to outbound text.

    Referential policy: a reply or reaction whose raw native reference
    matches this adapter and the destination channel exactly renders
    natively even without a core binding fact — Discord declares
    default-allow for raw referential targets, and there is deliberately
    no configuration knob to narrow it. Negative or out-of-scope bindings
    still refuse to prose. Mutations (edits and deletes) are outside this
    policy: they always require a ``bound_owned`` target fact.
    """

    adapter_id: str
    channel_allowlist: tuple[str, ...]
    bot_token: str = field(default="", repr=False)
    origin_label: str = ""
    relay_prefix: str | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Self:
        return cast(
            Self,
            GenericAdapterRuntimeConfig.from_transport_dict(
                data.get("adapter_id", "discord"),
                data,
                transport="discord",
                config_cls=cls,
            ).config,
        )

    def validate(self) -> Self:
        if not isinstance(self.bot_token, str):
            raise ValueError("bot_token must be a string")
        channels = self.channel_allowlist
        if not isinstance(channels, tuple) or not channels:
            raise ValueError("channel_allowlist must contain at least one channel ID")
        for channel in channels:
            parse_channel(channel)
        if len(set(channels)) != len(channels):
            raise ValueError("channel_allowlist contains duplicate IDs")
        if isinstance(self.origin_label, bool) or not isinstance(
            self.origin_label, str
        ):
            raise ValueError(
                f"origin_label must be a string, got {type(self.origin_label).__name__}"
            )
        if isinstance(self.relay_prefix, bool) or (
            self.relay_prefix is not None and not isinstance(self.relay_prefix, str)
        ):
            raise ValueError("relay_prefix must be a string or unset")
        try:
            validate_relay_prefix(
                self.relay_prefix, truncatable=TRUNCATABLE_RELAY_LABELS
            )
        except ValueError as exc:
            raise ValueError(str(exc)) from exc
        return self
