import os
import pty
import subprocess
import sys

import pytest

from medre.adapters.discord.config import DiscordConfig


def test_registration_import_does_not_load_configuration_or_storage():
    subprocess.run(
        [
            sys.executable,
            "-c",
            """
import sys
from importlib.metadata import entry_points

entry = next(ep for ep in entry_points(group="medre.adapters") if ep.name == "discord")
spec = entry.load()()
assert spec.transport == "discord"
assert "medre.adapters.discord.config" not in sys.modules
assert not any(name == "medre.core.storage" or name.startswith("medre.core.storage.")
               for name in sys.modules)
""",
        ],
        check=True,
        timeout=15,
    )


def test_installed_spec_and_fake_are_sdk_free():
    subprocess.run(
        [
            sys.executable,
            "-c",
            """
import sys
from importlib.metadata import entry_points
from medre.config.model import GenericAdapterRuntimeConfig
from medre.testing.fakes import assert_fake_contract
from medre.adapters.discord.plugin import adapter_spec

entry = next(ep for ep in entry_points(group="medre.adapters") if ep.name == "discord")
spec = entry.load()()
sample = spec.sample_config.load()()
runtime = GenericAdapterRuntimeConfig.from_transport_dict(
    "discord_test", dict(sample.config), transport="discord", config_cls=spec.config.load()
)
assert runtime.config.channel_allowlist == (sample.channel,)
assert spec == adapter_spec()
assert spec.support_secret_fields == ("bot_token",)
assert_fake_contract(spec)
assert "hikari" not in sys.modules
""",
        ],
        check=True,
        timeout=15,
    )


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


def test_native_setup_reports_no_provider_prompts(tmp_path):
    """Discord declares no native form, so core reports the absence cleanly."""
    output = tmp_path / "bridge.yaml"
    master, slave = pty.openpty()
    try:
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "medre",
                "config",
                "native",
                "--transport",
                "discord",
                "--adapter-id",
                "discord_bridge",
                "--output",
                str(output),
            ],
            capture_output=True,
            stdin=slave,
            timeout=15,
            text=True,
        )
    finally:
        os.close(master)
        os.close(slave)
    assert result.returncode == 2
    assert "has no provider-declared native setup prompts" in result.stderr
    assert "matrix-discord" not in result.stdout
    assert "matrix-discord" not in result.stderr
    assert not output.exists()
