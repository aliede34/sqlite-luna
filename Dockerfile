FROM rust:1.83-slim AS builder

WORKDIR /app
COPY . .
RUN cargo build --release --bin sqlite-luna-server --bin sqlite-luna-client

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
RUN useradd -r -u 10001 -m -d /data -s /usr/sbin/nologin luna && mkdir -p /data && chown -R luna:luna /data

COPY --from=builder /app/target/release/sqlite-luna-server /usr/local/bin/sqlite-luna-server
COPY --from=builder /app/target/release/sqlite-luna-client /usr/local/bin/sqlite-luna-client

USER luna
EXPOSE 7432 7433
VOLUME ["/data"]

ENTRYPOINT ["sqlite-luna-server", "/data/luna.db"]
