"""Declarative entry point for the Discord adapter."""

from medre.adapter_spec import (
    AdapterSample,
    AdapterSpec,
    SymbolRef,
)


def sample_config() -> AdapterSample:
    from .config import SAMPLE_CHANNEL

    return AdapterSample(
        config={"channel_allowlist": [SAMPLE_CHANNEL]}, channel=SAMPLE_CHANNEL
    )


def adapter_spec() -> AdapterSpec:
    package = "medre.adapters.discord"
    return AdapterSpec(
        transport="discord",
        # Declared literally; reading the core constant would hide API mismatches.
        api_version=1,
        config=SymbolRef(f"{package}.config", "DiscordConfig"),
        runtime_config=None,
        adapter=SymbolRef(f"{package}.adapter", "DiscordAdapter"),
        fake_adapter=SymbolRef(f"{package}.fake", "FakeDiscordAdapter"),
        renderer_factory=SymbolRef(f"{package}.renderer", "build_discord_renderer"),
        dependency_probe=None,
        distribution="hikari",
        import_names=("hikari",),
        sdk_import_roots=("hikari",),
        native_namespace_reader=SymbolRef(f"{package}.events", "namespace"),
        versioned_namespace_reader=SymbolRef(f"{package}.events", "versioned"),
        attribution_projector=SymbolRef(f"{package}.events", "attribution"),
        sample_config=SymbolRef(f"{package}.plugin", "sample_config"),
        support_secret_fields=("bot_token",),
        support_endpoint_fields=("channel_allowlist",),
    )
