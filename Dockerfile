# syntax=docker/dockerfile:1

ARG RUST_VERSION=1-bookworm

FROM rust:${RUST_VERSION} AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential \
        cmake \
        pkg-config \
        libprotobuf-dev \
        protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY docs/openapi.json docs/docs.html ./docs/

ARG CARGO_BUILD_FLAGS=""
RUN cargo build --release --locked --bin simpledb --bin simpledb-cli --bin simpledb-mysql-proxy ${CARGO_BUILD_FLAGS} \
    && strip target/release/simpledb target/release/simpledb-cli target/release/simpledb-mysql-proxy

FROM debian:bookworm-slim AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 simpledb \
    && useradd --uid 10001 --gid 10001 --shell /usr/sbin/nologin --create-home simpledb \
    && mkdir -p /var/cache/simpledb/l2 /var/cache/simpledb/spill /var/lib/simpledb /etc/simpledb \
    && chown -R 10001:10001 /var/cache/simpledb /var/lib/simpledb /etc/simpledb

COPY --from=builder /src/target/release/simpledb /usr/local/bin/simpledb
COPY --from=builder /src/target/release/simpledb-cli /usr/local/bin/simpledb-cli
COPY --from=builder /src/target/release/simpledb-mysql-proxy /usr/local/bin/simpledb-mysql-proxy

USER 10001:10001
WORKDIR /var/lib/simpledb

EXPOSE 3306 8000 8080 9306

ENTRYPOINT ["/usr/local/bin/simpledb"]
