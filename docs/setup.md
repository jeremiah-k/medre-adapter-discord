# Set up a Discord route

This guide connects one Discord conversation to a Matrix room in both
directions. Use a test room and a bot dedicated to the bridge while you
confirm the routes and permissions.

1. Create an app and bot in the [Discord Developer Portal](https://discord.com/developers/applications).
   Enable **Message Content Intent** on the Bot page. Include the bot scope when
   installing it to the server and grant **View Channel** and **Send Messages**
   only in the text channels it should bridge.
2. Enable Discord's Developer Mode and copy the channel ID. Use a regular server
   text channel. Each channel belongs in `channel_allowlist` as a quoted ID.
3. Create a private working directory and a Python 3.12 environment for the
   Matrix example, then install MEDRE and both adapters from PyPI. Copy
   [the example route](../examples/matrix-discord.yaml) to a private working
   directory. Replace the Discord channel ID in the allowlist and route,
   then set the Matrix server, user and room values. Use an unencrypted
   Matrix room for this example.

   ```sh
   python3.12 -m venv .venv
   . .venv/bin/activate
   python -m pip install medre medre-adapter-matrix medre-adapter-discord
   ```

4. Set `MEDRE_ADAPTER__DISCORD_BRIDGE__BOT_TOKEN` to the token from the Bot page
   in the process environment.
   Sign in to a dedicated Matrix account with access to the room. Keep its
   credentials and the bridge state in private directories.

   ```sh
   umask 077
   export MEDRE_HOME="$PWD/medre-state"
   export XDG_CONFIG_HOME="$PWD/medre-config"
   medre adapter matrix auth login
   ```

   Enter the Matrix account and password when prompted. If the homeserver
   needs an explicit HTTPS URL, use `--homeserver URL --user MXID --password-stdin`
   and supply the password from a private file or secret manager. The
   command stores the access token and device ID together in the private
   config directory for the runtime to load.

5. Check and start the route from the working directory.

   ```sh
   medre adapters check --config matrix-discord.yaml
   medre config check --config matrix-discord.yaml
   medre routes plan --config matrix-discord.yaml
   medre run --config matrix-discord.yaml
   ```

Send a text message in each direction using human accounts. Send a message
from a second Discord channel where the bot can read and confirm it stays there.
The bot ignores bot and webhook messages. Direct messages, threads and forum
posts are outside the route's scope.

Gateway resume can redeliver a message. MEDRE deduplicates it by native channel
and message ID. A fresh Gateway session can miss messages during an outage.
The adapter bounds the ingress queue and counts messages dropped at ingress. Discord
deduplicates the send nonce for a limited time. If MEDRE reports unknown send
acceptance, check the destination before replaying the message.
