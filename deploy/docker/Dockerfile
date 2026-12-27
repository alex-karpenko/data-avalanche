# syntax=docker/dockerfile:1.29
# The data-avalanche image (roadmap §4 M11a): the release binary on distroless, as the
# non-root user, the console's app built into it (M15). Built from the repository root:
#   docker build -f deploy/docker/Dockerfile -t data-avalanche .

# The console's app: its files, embedded by the API crate's build.
FROM node:26.15.1-trixie-slim AS ui
WORKDIR /src/ui
COPY ui/package.json ui/package-lock.json ./
RUN --mount=type=cache,target=/root/.npm,sharing=locked npm ci
COPY ui/ ./
RUN npm run build

FROM rust:1.100.1-trixie AS build
# The Kafka sink's librdkafka is built from source by cmake (the image has perl, make and g++
# for its vendored OpenSSL already).
RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
COPY --from=ui /src/ui/dist ui/dist
# The build refuses to go on without the app.
ENV DATA_AVALANCHE_UI=required
# The target directory is a cache across builds. Debug info is stripped, the symbols kept: a
# panic's backtrace still names its functions.
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/src/target,sharing=locked \
    cargo build --release --locked -p data-avalanche --bin data-avalanche \
    && cp target/release/data-avalanche /data-avalanche \
    && strip --strip-debug /data-avalanche

FROM gcr.io/distroless/cc-debian13:nonroot
ARG VERSION=dev
LABEL org.opencontainers.image.title="data-avalanche" \
      org.opencontainers.image.description="Change data capture from PostgreSQL, MySQL, MariaDB and Kafka into Delta Lake, change files or Kafka" \
      org.opencontainers.image.source="https://github.com/alex-karpenko/data-avalanche" \
      org.opencontainers.image.licenses="MIT OR Apache-2.0" \
      org.opencontainers.image.version="${VERSION}"
COPY --from=build /data-avalanche /usr/local/bin/data-avalanche
EXPOSE 8080/tcp 7946/udp
ENTRYPOINT ["/usr/local/bin/data-avalanche"]
CMD ["run", "--config", "/etc/data-avalanche/config.yaml"]
