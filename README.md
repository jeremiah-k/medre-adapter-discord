# MEDRE Discord adapter

Bridge plain-text messages between Discord guild text channels and other MEDRE
adapters. The bot receives only from configured channels and sends with Discord
mentions disabled.

See the [setup guide](docs/setup.md) for bot permissions, token configuration,
and a [bidirectional Matrix route](examples/matrix-discord.yaml).

## Capabilities

Bidirectional text in explicitly listed guild text channels, up to 2,000 characters
per outbound message. Outbound mentions are disabled. Direct messages, threads,
forum posts, replies, reactions, edits, deletes, attachments, and typing
notifications are outside this release.

## Development

See [CONTRIBUTING.md](CONTRIBUTING.md) for package tests and release validation.
