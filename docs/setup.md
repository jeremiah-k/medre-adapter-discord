# Set up a Discord route

This guide connects one Discord server text channel to a second MEDRE
conversation, such as a Matrix room, a Telegram group, or a radio channel.
Use a test channel and a bot dedicated to the bridge while you confirm the
routes and permissions. Complete configuration templates for many pairings
are indexed in
[`examples/README.md`](../examples/README.md).

1. Create an app and bot in the [Discord Developer Portal](https://discord.com/developers/applications).
   Enable **Message Content Intent** on the Bot page. Include the bot scope when
   installing it to the server and grant **View Channel**, **Send Messages**,
   **Add Reactions**, and **Read Message History** only in the text channels it
   should bridge. **Add Reactions** is what lets the bot attach an emoji that
   is not already on the message; when the target already carries the same
   emoji, adding it again needs only **Read Message History**. Without Add
   Reactions, attaching a new emoji reports a permanent Discord refusal
   instead.
2. Enable Discord's Developer Mode and copy the channel ID. Use a regular server
   text channel. Each channel belongs in `channel_allowlist` as a quoted ID.
3. Install MEDRE and the Discord adapter. With
   [uv](https://docs.astral.sh/uv/getting-started/installation/), install MEDRE
   as a tool and add the adapter to MEDRE's managed environment:

   ```sh
   uv tool install medre
   medre adapters install discord
   ```

   The Discord adapter supports Python 3.11 through 3.15, and MEDRE requires
   Python 3.11 or later. To manage the Python environment yourself instead,
   install both distributions from PyPI:

   ```sh
   python -m pip install medre medre-adapter-discord
   ```

4. Author a `connections.yaml` in a private working directory. Replace the
   channel ID with the one you copied:

   ```yaml
   adapters:
     discord:
       discord_bridge:
         channel_allowlist:
           - "123456789012345678"

   routes: {}
   ```

   Keep the bot token out of the file. Set
   `MEDRE_ADAPTER__DISCORD_BRIDGE__BOT_TOKEN` in the process environment,
   keyed to the `discord_bridge` instance name, using the token from the
   Bot page in the Developer Portal.

5. Add the second conversation's connection to the same `connections.yaml`,
   following that adapter's setup guide. MEDRE's
   [transport setup guides](https://github.com/jeremiah-k/medre/blob/main/docs/ops/transport-setup/README.md)
   cover the per-transport preparation. Guided commands write a new file and
   never overwrite one. An adapter that declares an offline native form
   collects its connection through prompts and extends the draft into a new
   file:

   ```sh
   medre config native --transport SECOND --adapter-id SECOND_ID \
     --config connections.yaml --output connections-2.yaml
   ```

   A form-less adapter may instead declare a setup journey, which the same
   command renders as information without writing a file; follow that
   journey or the adapter's guide and author the connection by hand.
   Generate the route with guided configuration against the file holding
   both connections; it asks for the source and destination instances and
   writes a new `bridge.yaml`:

   ```sh
   medre config bridge --config connections-2.yaml --output bridge.yaml
   ```

   [Guided bridge configuration](https://github.com/jeremiah-k/medre/blob/main/docs/ops/guided-configuration.md)
   documents the full workflow, including one-way mapping and multiple
   channel pairs.

6. Check and start the route from the working directory.

   ```sh
   medre adapters check --config bridge.yaml
   medre config check --config bridge.yaml
   medre routes plan --config bridge.yaml
   medre run --config bridge.yaml
   ```

Send a text message in each direction using human accounts. Send a message
from a second Discord channel where the bot can read and confirm it stays
there.

Human members' text messages, content edits, and reaction additions in the
allowed channels feed the relay, and so does the deletion of a single message
by a member or a moderator; a moderator's bulk delete never reaches the
route. The bot ignores bot and webhook accounts: their messages, edits,
reactions, and typing never enter the route. Direct messages, threads and
forum posts are outside the route's scope.

Gateway resume can redeliver a message. MEDRE deduplicates it by native
channel and message ID.

A fresh Gateway session can miss messages during an outage. The adapter
bounds the ingress queue and counts messages dropped at ingress.

Discord deduplicates the send nonce for a limited time. If MEDRE reports
unknown send acceptance, check the destination before replaying the message.

Deletes the relay performs are remembered in a bounded cache of the 256
most recent message IDs, so Discord's own echo of those deletes never
enters the route as a foreign deletion. A delete Discord did not apply
— disconnected before submission, a rate-limit refusal, or an outright
refusal — releases the cache entry again; uncertain deletes keep it.
The memory is not persisted: a foreign deletion arriving after eviction
or a restart is admitted normally. A foreign deletion that arrives while
the relay's own delete request is still unanswered is held, not dropped:
a delete Discord performs keeps it suppressed as the relay's echo, while
claims that settle without the delete applying — Discord answering
Unknown Message, for instance — admit the held notice once as the
foreign deletion it reports.

An edit is identified by its edit instant and its exact replacement
body, so redelivered identical edits collapse and distinct bodies
become distinct events. When upgrading a deployment across this change,
run one clean handover: stop the old adapter's intake, drain its
durable work, then start a single fresh Gateway session with a
synchronized clock and no overlapping consumers or raw update replay.
Stored history stays untouched and keeps its stored IDs; a fresh decode
of a pre-upgrade Gateway update can admit one more entry per distinct
new ID, and repeats dedupe. An A→B→A sequence inside one edit instant
is intrinsically ambiguous: the first and the final A share one
identity, so the final A is dropped as a duplicate and B remains the
last admitted replacement even though Discord shows A — Discord
provides no transition identity that could separate the edits.

## Troubleshooting

- The relay sees no message content: enable **Message Content Intent** on
  the Bot page; without it the bot receives empty message bodies.
- The bot ignores a channel: grant **View Channel**, **Send Messages**,
  **Add Reactions**, and **Read Message History** in exactly the channels
  being bridged, and keep each channel ID in `channel_allowlist` as a
  quoted ID.
- Attaching a new emoji reports a permanent Discord refusal: the bot
  lacks **Add Reactions** in the target channel.
- MEDRE reports unknown send acceptance: Discord deduplicates the send
  nonce for a limited time; check the destination channel before
  replaying the message.
- Messages are missing after an outage: a fresh Gateway session can miss
  messages while the adapter is offline, and the adapter bounds its
  ingress queue and counts drops at ingress.
- A relayed message appears twice: Gateway resume can redeliver a
  message, and MEDRE deduplicates it by native channel and message ID.

## Optional: a worked Matrix example

[`examples/matrix-discord.yaml`](../examples/matrix-discord.yaml) pairs a
Discord channel with a Matrix room in both directions. Use it as a reference
or a starting point: install the Matrix adapter as well, copy the example
into the working directory, and replace the Discord channel ID and the Matrix
server, user and room values. Use an unencrypted Matrix room. The Matrix
adapter requires Python 3.12 or later, and its
[setup guide](https://github.com/jeremiah-k/medre-adapter-matrix/blob/main/docs/setup.md)
covers account provisioning. Set the bot token as in step 4, then run the
step 6 checks against the copied file before starting MEDRE.
