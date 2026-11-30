"""Declarative entry point for the Discord adapter."""

from medre.adapter_spec import (
    ADAPTER_API_VERSION,
    AdapterSample,
    AdapterSpec,
    SymbolRef,
)

from .config import SAMPLE_CHANNEL


def sample_config() -> AdapterSample:
    return AdapterSample(
        config={"channel_allowlist": [SAMPLE_CHANNEL]}, channel=SAMPLE_CHANNEL
    )


def adapter_spec() -> AdapterSpec:
    package = "medre.adapters.discord"
    return AdapterSpec(
        transport="discord",
        api_version=ADAPTER_API_VERSION,
        config=SymbolRef(f"{package}.config", "DiscordConfig"),
        runtime_config=None,
        adapter=SymbolRef(f"{package}.adapter", "DiscordAdapter"),
        fake_adapter=SymbolRef(f"{package}.fake", "FakeDiscordAdapter"),
        renderer_factory=None,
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
