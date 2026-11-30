"""Capability declaration shared by real and fake Discord instances."""

from importlib.metadata import version

from medre.core.contracts import AdapterCapabilities

VERSION = version("medre-adapter-discord")
CAPABILITIES = AdapterCapabilities(
    replies="unsupported",
    reactions="unsupported",
    edits="unsupported",
    deletes="unsupported",
    direct_messages=False,
    max_text_chars=2_000,
)
