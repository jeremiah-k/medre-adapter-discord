# medre-adapter-discord

The Discord adapter for MEDRE. This repository is a deliberate seed: it
carries the shared family tooling and no adapter code yet.

## Plan

The adapter is a first-party presentation adapter: one bidirectional
plain-text route first, qualified through released MEDRE.

- Receive through the Gateway for message creation in explicitly allowed
  guild text channels.
- Send one message to an explicit guild text channel, with mentions
  disabled.
- The SDK contract target is Hikari 2.7.0 with the Gateway session,
  reconnect and resume, and REST bucket handling; wheel installation,
  resolved Python support and the required methods qualify before any
  adapter code.
- Operator prerequisites: bot install, channel permissions, and the
  granted Message Content intent.

Direct messages, forum creation, reactions, and user-account clients stay
deferred until the channel path is proven.
[Discord Gateway](https://docs.discord.com/developers/events/gateway),
[Discord message creation](https://docs.discord.com/developers/resources/message#create-message).

## Development

The shared Trunk quality gate is the only tooling active in this seed:

```bash
.trunk/trunk check --fix --all
.trunk/trunk check --all --no-fix --ci
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for the workflow and the phase gate.
