# syntax=docker/dockerfile:1.7
# BuildKit selects exactly one producer. Release CI supplies the verified
# native executable in an isolated, single-file context.
ARG SERVER_SOURCE=builder
FROM rust:1.98.1-trixie AS builder
WORKDIR /build
COPY Cargo.toml Cargo.lock build.rs ./
COPY crates ./crates
COPY src ./src
COPY proto ./proto
COPY examples ./examples
ENV CC=gcc-14 CXX=g++-14 AR=gcc-ar-14 RANLIB=gcc-ranlib-14
RUN test "$(gcc-14 -dumpfullversion)" = 14.2.0 \
    && test "$(g++-14 -dumpfullversion)" = 14.2.0 \
    && RUSTFLAGS="-C linker=gcc-14 --remap-path-prefix=/build=project --remap-path-prefix=$CARGO_HOME=cargo" \
       cargo build --profile production --locked --jobs 2 --bin cogniviumd

FROM scratch AS packaged
COPY cogniviumd /build/target/production/cogniviumd

FROM ${SERVER_SOURCE} AS server

FROM debian:trixie-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 cognivium \
    && useradd --system --uid 10001 --gid cognivium --home-dir /var/lib/cognivium --shell /usr/sbin/nologin cognivium \
    && install -d -o cognivium -g cognivium -m 0700 /var/lib/cognivium
COPY --from=server /build/target/production/cogniviumd /usr/local/bin/cogniviumd
USER 10001:10001
VOLUME ["/var/lib/cognivium"]
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/cogniviumd"]
CMD ["serve", "--data-dir", "/var/lib/cognivium"]
