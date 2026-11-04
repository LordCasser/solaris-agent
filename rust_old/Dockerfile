FROM rust:1.99-slim-bookworm AS builder

WORKDIR /build
COPY . .
RUN cargo build --locked --release --example http_server

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install --no-install-recommends -y ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --create-home solaris \
    && mkdir -p /data \
    && chown solaris:solaris /data

COPY --from=builder /build/target/release/examples/http_server /usr/local/bin/solaris-server

ENV HOST=0.0.0.0 \
    PORT=3000 \
    SOLARIS_DATA_DIR=/data

USER solaris
VOLUME ["/data"]
EXPOSE 3000
ENTRYPOINT ["/usr/local/bin/solaris-server"]
