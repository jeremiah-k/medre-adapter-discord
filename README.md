# MEDRE Discord adapter

Bring a Discord server text channel into a Matrix room or radio conversation
with [MEDRE](https://github.com/jeremiah-k/medre). A Discord bot reads and sends
plain text in the channels you choose. Relayed text keeps its sender
attribution, and Discord mentions are disabled on outgoing messages.

## Install

Use Python 3.11 through 3.15. Install MEDRE and the Discord adapter into the
same Python environment.

```bash
python -m pip install medre medre-adapter-discord
```

With [uv](https://docs.astral.sh/uv/getting-started/installation/), MEDRE
can install the adapter into its managed environment.

```bash
uv tool install --python 3.12 medre
medre adapters install discord
```

## Set up a route

You'll need a Discord bot token and the Message Content Intent. Follow the [setup guide](docs/setup.md) to
configure the bot and try the [two-way Matrix example](examples/matrix-discord.yaml).
The example uses Python 3.12 or later for the Matrix adapter.

## Messages and attribution

Discord allows up to 2,000 characters per outbound message, including the
relay prefix. The adapter also respects the route's byte budget. It supports
regular server text channels listed in the configuration. Direct messages,
threads, and forum posts are outside its scope.

Replies, reactions, edits, deletes, attachments, and typing notifications
are outside this release.

A message from Matrix can appear as `[MA] River: See you at six`. Add an
`origin_label` to the source adapter to show a name like `[MA] River/Workshop:`.
On the destination adapter, omit `relay_prefix` for the default, use
`relay_prefix: ""` to turn the prefix off, or provide a custom template. The
renderer refuses a message if the prefix leaves no space for any of its body.

## Development

See [CONTRIBUTING.md](CONTRIBUTING.md) for package tests and release validation.
