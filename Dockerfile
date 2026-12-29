# syntax=docker/dockerfile:1

# ==============================================================================
# Stage 1: Build Unified React + TypeScript Frontend
# ==============================================================================
FROM node:22-bookworm-slim AS web-builder
WORKDIR /src/web
COPY web/package.json web/package-lock.json ./
RUN npm ci
COPY web/ ./
RUN npm run build

# ==============================================================================
# Stage 2: Build Rust Supervisor + 5 Out-of-Process Zenoh Micro-Plugins
# ==============================================================================
FROM rust:bookworm AS rust-builder
RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config libssl-dev libsqlite3-dev build-essential \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates/ ./crates/
RUN cargo build --release --workspace

# ==============================================================================
# Stage 3: Ultra-Slim TrueNAS SCALE Runtime Container
# ==============================================================================
FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates libssl3 libsqlite3-0 curl tini qbittorrent-nox \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd -g 568 apps \
    && useradd -u 568 -g 568 -d /config -s /usr/sbin/nologin apps \
    && mkdir -p /config /data /tmp/zenarr /usr/share/zenarr/web \
    && chown -R 568:568 /config /data /tmp/zenarr

COPY --from=rust-builder /src/target/release/zenarr-core /usr/local/bin/zenarr-core
COPY --from=rust-builder /src/target/release/zenarr-plugin-prowlarr /usr/local/bin/zenarr-plugin-prowlarr
COPY --from=rust-builder /src/target/release/zenarr-plugin-qbittorrent /usr/local/bin/zenarr-plugin-qbittorrent
COPY --from=rust-builder /src/target/release/zenarr-plugin-radarr /usr/local/bin/zenarr-plugin-radarr
COPY --from=rust-builder /src/target/release/zenarr-plugin-sonarr /usr/local/bin/zenarr-plugin-sonarr
COPY --from=rust-builder /src/target/release/zenarr-plugin-seerr /usr/local/bin/zenarr-plugin-seerr
COPY --from=web-builder /src/web/dist /usr/share/zenarr/web

ENV ZENARR_HTTP_BIND="0.0.0.0:8484" \
    ZENARR_UNIX_SOCKET="/tmp/zenarr/zenoh.sock" \
    ZENARR_TCP_LISTEN="tcp/0.0.0.0:7447" \
    ZENARR_CONFIG_DIR="/config" \
    ZENARR_DATA_DIR="/data" \
    ZENARR_PLUGIN_DIR="/usr/local/bin" \
    ZENARR_WEB_DIR="/usr/share/zenarr/web" \
    ZENARR_BT_PORT="6881" \
    ZENARR_BT_DHT="true" \
    RUST_LOG="info,librqbit=warn,zenoh=warn"

EXPOSE 8484/tcp 6881/tcp 6881/udp 7447/tcp

HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=3 \
    CMD curl -fsS http://127.0.0.1:8484/api/v1/system/overview >/dev/null || exit 1

USER 568:568
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/zenarr-core"]
