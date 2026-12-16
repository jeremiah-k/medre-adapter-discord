# Development

Install the package with its test extra and run the quality gate.

```sh
python -m pip install '.[test]'
python -m pytest
.trunk/trunk check --all --no-fix --ci
```

The SDK-free suite runs against the wheel with MEDRE installed and Hikari
absent. The SDK suite runs Hikari against a loopback HTTP and Gateway
server with synthetic credentials. Before releasing, install the built wheel
with released MEDRE and exercise a real two-sided route from the
[setup guide](docs/setup.md), pairing Discord with any second adapter; the
Matrix example is an optional pairing. Verify channel isolation, Gateway
resume behavior, token redaction, and a successful send in each direction.
