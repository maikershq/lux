FROM rust:1.88-alpine AS builder
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN cargo build --release --bin solana-light && strip target/release/solana-light

FROM alpine:3.21
RUN apk add --no-cache ca-certificates && adduser -D -H -u 10001 solana
COPY --from=builder /src/target/release/solana-light /usr/local/bin/solana-light
USER solana
EXPOSE 8890
HEALTHCHECK --interval=10s --timeout=3s --start-period=15s --retries=3 \
  CMD wget -qO- http://127.0.0.1:8890/health || exit 1
ENTRYPOINT ["/usr/local/bin/solana-light"]
CMD ["--cluster", "mainnet", "--p2p-pool", "--quorum", "2", "serve", "--bind", "0.0.0.0:8890"]
