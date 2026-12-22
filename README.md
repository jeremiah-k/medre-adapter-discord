# MEDRE Discord adapter

Bring a Discord server text channel into another chat or radio conversation
with [MEDRE](https://github.com/jeremiah-k/medre). A Discord bot reads and sends
plain text in the channels you choose. Relayed text keeps its sender
attribution, and Discord mentions are disabled on outgoing messages.

## Install

The adapter supports Python 3.11 through 3.15. Install MEDRE with
[uv](https://docs.astral.sh/uv/getting-started/installation/) and add the
adapter to MEDRE's managed environment:

```bash
uv tool install medre
medre adapters install discord
```

To manage the Python environment yourself, install both distributions from
PyPI into the same environment:

```bash
python -m pip install medre medre-adapter-discord
```

## Set up a route

You'll need a Discord bot token and the Message Content Intent. The
[setup guide](docs/setup.md) configures the bot, authors the Discord
connection, and pairs it with a second adapter through guided configuration.
A [two-way Matrix example](examples/matrix-discord.yaml) is available as an
optional worked pairing, and the
[example index](examples/README.md) lists every shipped pairing template
for this adapter.

## Messages and attribution

Discord allows up to 2,000 characters per outbound message, including the
relay prefix. The adapter also respects the route's byte budget. It supports
regular server text channels listed in the configuration. Direct messages,
threads, and forum posts are outside its scope.

Replies and reactions deliver natively when their target resolves in the
destination channel — including from the raw native reference alone, with
no core binding fact. Allowing those raw referential targets is this
adapter's declared policy: an exact adapter-and-channel match drives the
native form, while a negative or out-of-scope binding degrades to readable
prose. A native reply never pings the original author, and a vanished
target sends as a plain message. Typing is relayed in both directions:
composing members in allowed channels feed the relay's transient typing
state, and routes that forward typing pulse the native indicator. Members
reacting in allowed channels feed the relay's canonical reactions. Edits
and deletes are stricter: they deliver natively only against one of the
relay's own earlier messages in the destination channel, proven by a
`bound_owned` binding fact that the renderer re-checks itself before the
adapter touches anything — and native edits, deletions, and reaction additions in allowed channels feed the
relay's canonical events. Deletions reach the relay one message at a time: a
moderator's bulk delete never becomes a canonical event. Attachments relay
natively in both directions: the first attachment of a message becomes a
`message.file` event carrying its caption, retained bytes upload beside the
text on delivery as one multipart file named by the descriptor, and content
the runtime attachment policy (`attachments.enabled`) refuses — a disabled
policy, an oversize file, a failed fetch — arrives as a readable
descriptor instead of bytes.

A message relayed from a Matrix room can appear as `[MA] River: See you at six`. Add an
`origin_label` to the source adapter to show a name like `[MA] River/Workshop:`.
On the destination adapter, omit `relay_prefix` for the default, use
`relay_prefix: ""` to turn the prefix off, or provide a custom template. The
renderer refuses a message if the prefix leaves no space for any of its body.

## Development

See [CONTRIBUTING.md](CONTRIBUTING.md) for package tests and release validation.
