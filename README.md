# K3K Stress testing tool

GStreamer powered WebRTC stress/load test client

This tool allows making a custom amount of connections (Websocket + WebRTC) to a configured K3K Controller.

Currently it allows for joining a single room multiple times either via the SIP-Start endpoint or via an
access token which must be set in the configuration file.

See `extras/example.toml` for information about configuration.

The configuration file must be placed in the `pwd` and be named `config.toml`.

> Note that currently the amount of users is NOT representable as this client only
> PUBLISHES media but does not subscribe to it leading to a lot less downstream traffic.


## Building (Docker)

```
docker build -f ci/Dockerfile . --tag <imagetag>
```

## Running (Docker)

```
docker run --rm --mount type=bind,source=$(pwd)/config.toml,target=/stress/config.toml <imagetag>
```

