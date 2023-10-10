FROM git.opentalk.dev:5050/opentalk/backend/containers/rust:alpine3.18 AS Builder

RUN apk add --no-cache musl-dev glib-dev openssl-dev gstreamer-dev gst-plugins-base-dev gst-plugins-bad-dev

WORKDIR /stress

COPY ./Cargo.toml ./Cargo.toml
COPY ./Cargo.lock ./Cargo.lock

RUN mkdir src
# We need a proper main.rs to make the first cargo build run
RUN echo 'fn main() {println!("Hello World!");}' > src/main.rs
# As we haven't copied any source files yet, this will only compile the dependencies

# Now copy the real source over
COPY src src

# Cargo detects changes only by mtime
RUN touch src/main.rs
RUN RUSTFLAGS=-Ctarget-feature=-crt-static cargo build --release

FROM alpine:3.18

RUN apk add --no-cache glib libssl1.1 libcrypto1.1 gstreamer gst-plugins-base gst-plugins-good gst-plugins-bad libnice-gstreamer gst-libav

WORKDIR /stress

COPY --from=Builder /stress/target/release/k3k-stress .

ENTRYPOINT [ "./k3k-stress" ]
