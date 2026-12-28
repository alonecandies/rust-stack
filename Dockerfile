FROM rust:bookworm as builder
WORKDIR /usr/src/app
COPY . .
RUN cargo build --release

FROM debian:bookworm-slim
WORKDIR /app
RUN apt-get update && apt-get install -y libssl3 && rm -rf /var/lib/apt/lists/*
COPY --from=builder /usr/src/app/target/release/rust-stack /app/rust-stack
# Docker cannot forward to 127.0.0.1 in here. Who can reach the ports is up to `-p` or docker-compose.yml.
ENV BIND_ADDRESS=0.0.0.0
CMD ["/app/rust-stack"]
