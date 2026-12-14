FROM docker.io/library/node:24.23.0-trixie-slim@sha256:83079001d4ca6bf276035aa1c7b819b9542fc87a858a4fdc52ccc014bbf92143 AS console

ARG GPROXY_BUILD_HASH=unknown
WORKDIR /source
COPY Cargo.toml ./
WORKDIR /source/console
RUN corepack enable
COPY console/package.json console/pnpm-lock.yaml ./
RUN pnpm install --frozen-lockfile
COPY console/ ./
COPY distribution/mobile/privacy/ /source/distribution/mobile/privacy/
COPY LICENSE /source/LICENSE
COPY crates/gproxy-tokenizer/assets/tokenizers/LICENSE /source/crates/gproxy-tokenizer/assets/tokenizers/LICENSE
COPY crates/gproxy-tokenizer/THIRD_PARTY_NOTICES.md /source/crates/gproxy-tokenizer/THIRD_PARTY_NOTICES.md
RUN GPROXY_BUILD_HASH="$GPROXY_BUILD_HASH" pnpm build

FROM scratch AS console-dist
COPY --from=console /source/console/dist/ /

FROM docker.io/library/rust:1.100.0-trixie@sha256:223cc32ddca8f3ee90c436dbc94b6b5f052ea7f9653c5201e9612f08ad7d21b8 AS builder

ARG CARGO_NET_OFFLINE=false
ARG GPROXY_UPDATE_PUBKEY
ARG GPROXY_BUILD_VERSION
ARG GPROXY_BUILD_CHANNEL=releases
ARG GPROXY_BUILD_HASH
ARG GPROXY_INSTALLATION_KIND=container
WORKDIR /source
RUN apt-get update \
    && apt-get install -y --no-install-recommends clang cmake libclang-dev golang-go \
    && rm -rf /var/lib/apt/lists/*
COPY . .
COPY --from=console /source/console/dist/ crates/gproxy-host-axum/assets/web/
# Container updates are delivered by replacing the image, not the binary updater.
RUN unset GPROXY_UPDATE_PUBKEY \
    && CARGO_NET_OFFLINE="$CARGO_NET_OFFLINE" \
    GPROXY_BUILD_VERSION="$GPROXY_BUILD_VERSION" GPROXY_BUILD_CHANNEL="$GPROXY_BUILD_CHANNEL" \
    GPROXY_BUILD_HASH="$GPROXY_BUILD_HASH" GPROXY_INSTALLATION_KIND="$GPROXY_INSTALLATION_KIND" \
    cargo build --locked --release --package gproxy --bin gproxy

FROM docker.io/library/debian:trixie-20261005-slim@sha256:a29215f6a35e51e22adffa17f89e9d2ef06214e64a2bad10d765c46aea49f11f

ARG GPROXY_VERSION
ARG GPROXY_REVISION
LABEL org.opencontainers.image.version="$GPROXY_VERSION" \
      org.opencontainers.image.revision="$GPROXY_REVISION" \
      org.opencontainers.image.source="https://github.com/LeenHawk/gproxy"

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system gproxy \
    && useradd --system --gid gproxy --home-dir /var/lib/gproxy gproxy \
    && install -d -o gproxy -g gproxy /var/lib/gproxy

COPY --from=builder /source/target/release/gproxy /usr/local/bin/gproxy

# cloudflared: runs auto-created static tunnels per harness (see the
# chatgpt channel's mcp_cf_token/mcp_cf_domain config). Latest release
# binary for the target arch; verified by executing it.
ARG TARGETARCH
RUN curl -fsSL -o /usr/local/bin/cloudflared "https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-linux-${TARGETARCH}" \
    && chmod +x /usr/local/bin/cloudflared \
    && /usr/local/bin/cloudflared --version

USER gproxy
EXPOSE 8787
ENV GPROXY_HOST=0.0.0.0 \
    GPROXY_PORT=8787 \
    GPROXY_DATA_DIR=/var/lib/gproxy \
    GPROXY_PERSISTENCE=sqlite
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/local/bin/gproxy"]
