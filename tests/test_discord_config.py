import sys
from importlib.metadata import entry_points

import pytest
from medre.config.model import GenericAdapterRuntimeConfig
from medre.testing.fakes import assert_fake_contract

from medre.adapters.discord.config import DiscordConfig
from medre.adapters.discord.plugin import adapter_spec


def test_installed_spec_and_fake_are_sdk_free():
    entry = next(
        ep for ep in entry_points(group="medre.adapters") if ep.name == "discord"
    )
    spec = entry.load()()
    sample = spec.sample_config.load()()
    runtime = GenericAdapterRuntimeConfig.from_transport_dict(
        "discord_test",
        dict(sample.config),
        transport="discord",
        config_cls=spec.config.load(),
    )
    assert runtime.config.channel_allowlist == (sample.channel,)
    assert spec == adapter_spec()
    assert spec.support_secret_fields == ("bot_token",)
    assert_fake_contract(spec)
    assert "hikari" not in sys.modules


@pytest.mark.parametrize(
    "channels", [(), (True,), ("001",), ("0",), ("1", "1"), ("18446744073709551616",)]
)
def test_invalid_channel_allowlist(channels):
    with pytest.raises(ValueError):
        DiscordConfig("bridge", channels).validate()


def test_token_is_absent_from_config_repr():
    assert "example-secret" not in repr(
        DiscordConfig("bridge", ("1",), "example-secret")
    )
