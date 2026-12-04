FROM rust:1.89-bookworm AS builder

WORKDIR /code

RUN apt-get update && apt-get install -y --no-install-recommends \
    protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*

COPY . .

RUN cargo build --release \
    -p asap_planner --bin asap-planner \
    -p query_engine_rust --bin query_engine_rust

FROM ubuntu:24.04

RUN apt-get update && apt-get install -y --no-install-recommends \
    bash \
    ca-certificates \
    curl \
    libssl3 \
    zlib1g \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /workspace

COPY --from=builder /code/target/release/asap-planner /usr/local/bin/asap-planner
COPY --from=builder /code/target/release/query_engine_rust /usr/local/bin/query_engine_rust
COPY packaging/bgpronto /opt/bgpronto

RUN chmod +x /opt/bgpronto/run.sh /opt/bgpronto/example/fetch-example-data.sh

EXPOSE 8088

ENTRYPOINT ["/opt/bgpronto/run.sh"]

