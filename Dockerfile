FROM rust:1.95-slim-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked --bin sccache-s3-lru

FROM debian:bookworm-slim
RUN useradd --system --uid 10001 --home-dir /nonexistent lru \
    && mkdir /data && chown lru /data
COPY --from=build /src/target/release/sccache-s3-lru /usr/local/bin/sccache-s3-lru
USER lru
VOLUME /data
EXPOSE 8333 9100
ENTRYPOINT ["/usr/local/bin/sccache-s3-lru"]
