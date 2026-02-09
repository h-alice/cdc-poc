FROM rust:1.84 as builder

WORKDIR /usr/src/app

# Install cmake for rdkafka
RUN apt-get update && apt-get install -y cmake

COPY Cargo.toml .
# Create dummy src/main.rs to cache dependencies
RUN mkdir src && echo "fn main() {}" > src/main.rs
RUN cargo build --release
RUN rm -f target/release/deps/rust_consumer*

COPY src ./src
RUN cargo build --release

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y libssl-dev ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=builder /usr/src/app/target/release/rust-consumer /usr/local/bin/rust-consumer

CMD ["rust-consumer"]
