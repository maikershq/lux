FROM rust:1.94-alpine AS builder
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --locked --release -p lux-das && cp target/release/lux-das /lux-das

FROM alpine:3.23
RUN apk add --no-cache ca-certificates && adduser -D -H -u 10001 das && mkdir /index && chown das /index
COPY --from=builder /lux-das /usr/local/bin/lux-das
USER das
EXPOSE 8891
HEALTHCHECK --interval=15s --timeout=3s --retries=3 CMD wget -qO- http://127.0.0.1:8891/health || exit 1
ENTRYPOINT ["/usr/local/bin/lux-das"]
CMD ["--bind", "0.0.0.0:8891"]
