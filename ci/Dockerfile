FROM rust:slim-trixie AS builder

RUN apt --update -y full-upgrade && apt install -y --no-install-recommends build-essential && \
    apt install -y pkg-config libglib2.0-dev \
    # This is needed for the livekit crate in the compositor
    libxext-dev libx11-dev libgl-dev libva-dev 
WORKDIR /stress

COPY ./Cargo.toml ./Cargo.toml
COPY ./Cargo.lock ./Cargo.lock
COPY assets assets

RUN mkdir src
# We need a proper main.rs to make the first cargo build run
RUN echo 'fn main() {println!("Hello World!");}' > src/main.rs
# As we haven't copied any source files yet, this will only compile the dependencies

# Now copy the real source over
COPY src src

# Cargo detects changes only by mtime
RUN touch src/main.rs
RUN RUSTFLAGS=-Ctarget-feature=-crt-static cargo build --release

FROM rust:slim-trixie

RUN apt --update -y full-upgrade

WORKDIR /stress

COPY --from=builder /stress/target/release/k3k-stress .

ENTRYPOINT [ "./k3k-stress" ]
