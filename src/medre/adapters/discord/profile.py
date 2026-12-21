"""Capability declaration shared by real and fake Discord instances."""

from importlib.metadata import version

from medre.core.contracts import AdapterCapabilities

VERSION = version("medre-adapter-discord")
CAPABILITIES = AdapterCapabilities(
    replies="native",
    reactions="native",
    edits="native",
    deletes="native",
    attachments=True,
    direct_messages=False,
    max_text_chars=2_000,
    typing=True,
)
