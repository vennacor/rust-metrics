FROM rust:1-slim-bookworm AS build
ARG WORKER=worker

WORKDIR /src
COPY . .
RUN cargo build --release --locked --manifest-path demo/Cargo.toml --package "$WORKER" \
    && cp "demo/target/release/$WORKER" /usr/local/bin/worker

FROM debian:bookworm-slim
COPY --from=build /usr/local/bin/worker /usr/local/bin/worker
CMD ["worker"]
