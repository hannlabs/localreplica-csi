FROM rust:1.94-trixie AS build
WORKDIR /src
RUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler libprotobuf-dev pkg-config libssl-dev libdbus-1-dev git && rm -rf /var/lib/apt/lists/*
RUN cargo install patch-crate --version 0.1.13 --locked
COPY . .
RUN cargo patch-crate && cargo build --release --locked
FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends e2fsprogs ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/target/release/localreplica-csi /usr/bin/localreplica-csi
ENTRYPOINT ["/usr/bin/localreplica-csi"]
