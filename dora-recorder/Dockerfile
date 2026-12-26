FROM rust:1.100-slim-bookworm AS source
WORKDIR /src
RUN rustup component add clippy rustfmt
COPY Cargo.toml Cargo.lock ./
COPY src ./src

FROM source AS lint
RUN cargo fmt --check && cargo clippy --locked --all-targets -- -D warnings

FROM source AS test
RUN cargo test --locked

FROM source AS build
RUN cargo build --release --locked

FROM python:3.12-slim-bookworm
# Provides the `dora` CLI, used to add the recorder to a running dataflow.
RUN pip install --no-cache-dir dora-rs-cli==1.2.0
COPY --from=build /src/target/release/dora-recorder /usr/local/bin/dora-recorder
ENTRYPOINT ["dora-recorder"]
