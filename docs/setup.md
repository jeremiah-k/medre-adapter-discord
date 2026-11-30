# Set up a Discord route

1. Create an app and bot in the [Discord Developer Portal](https://discord.com/developers/applications).
   Enable **Message Content Intent** on the Bot page. Include the bot scope when
   installing it to the server and grant **View Channel** and **Send Messages**
   only in the text channels it should bridge.
2. Enable Discord's Developer Mode and copy the channel ID. Use a regular server
   text channel. Each channel belongs in `channel_allowlist` as a quoted ID.
3. Install the adapters in the MEDRE environment. Copy
   [the example route](../examples/matrix-discord.yaml) to a private working
   directory. Replace the Discord channel ID in both places, and the Matrix
   server, user and room values. Invite the Matrix account to the test room.

   ```sh
   python -m pip install medre-adapter-discord medre-adapter-matrix
   ```

4. Set `MEDRE_ADAPTER__DISCORD_BRIDGE__BOT_TOKEN` and
   `MEDRE_ADAPTER__MATRIX_BRIDGE__ACCESS_TOKEN` in the process environment.
   Set `MEDRE_ADAPTER__MATRIX_BRIDGE__DEVICE_ID` to the Matrix device ID that
   came from the same login as the access token. The middle part of each
   variable matches the adapter name in the example. Keep credentials in a
   private environment or service credential file.
5. From that directory, check and start the route.

   ```sh
   export MEDRE_HOME="$PWD/medre-state"
   medre adapters check --config matrix-discord.yaml
   medre config check --config matrix-discord.yaml
   medre run --config matrix-discord.yaml
   ```

Send a text message in each direction using human accounts. Send a message
from a second Discord channel where the bot can read and confirm it stays there.
The bot ignores bot and webhook messages. Direct messages, threads and forum
posts are outside the route's scope.

Gateway resume can redeliver a message. MEDRE deduplicates it by native channel
and message ID. A fresh Gateway session can miss messages during an outage.
The adapter bounds the ingress queue and exposes an overflow count. Discord
deduplicates the send nonce for a limited time. If MEDRE reports unknown send
acceptance, check the destination before replaying the message.
