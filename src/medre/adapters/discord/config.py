"""SDK-free configuration for a Discord bot."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, Self, cast

from medre.config.model import GenericAdapterRuntimeConfig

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
    adapter_id: str
    channel_allowlist: tuple[str, ...]
    bot_token: str = field(default="", repr=False)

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
        return self
