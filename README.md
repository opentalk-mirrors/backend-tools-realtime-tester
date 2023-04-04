# K3K Stress testing tool

GStreamer powered WebRTC stress/load test client

This tool allows making a custom amount of connections (Websocket + WebRTC) to a configured K3K Controller.

Currently it allows for joining a single room multiple times either via the SIP-Start endpoint or via an
access token which must be set in the configuration file.

See `extras/example.toml` for information about configuration.

The configuration file must be placed in the `pwd` and be named `config.toml`.

## Requirements

Requires a OIDC Client with `Client Credentials` and `Direct Access Grant` enabled. Also the `x_grp` mapper must exist inside the `id_token` and `access_token` so they can be used to login to the controller.

## Building (Docker)

```
docker build -f ci/Dockerfile . --tag <imagetag>
```

## Running (Docker)

```
docker run --rm --network host --mount type=bind,source=$(pwd)/config.toml,target=/stress/config.toml <imagetag>
```

