# syntax=docker/dockerfile:1.7
FROM rust:1.98.1-bookworm AS builder
WORKDIR /build
# The builder image already pins the compiler. Keeping rust-toolchain.toml out of
# the image prevents rustup from performing an unnecessary network update.
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY src ./src
RUN cargo build --profile production --locked --bin cogniviumd

FROM debian:bookworm-slim
RUN groupadd --system --gid 10001 cognivium \
    && useradd --system --uid 10001 --gid cognivium --home-dir /var/lib/cognivium --shell /usr/sbin/nologin cognivium \
    && install -d -o cognivium -g cognivium -m 0700 /var/lib/cognivium
COPY --from=builder /build/target/production/cogniviumd /usr/local/bin/cogniviumd
USER 10001:10001
VOLUME ["/var/lib/cognivium"]
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/cogniviumd"]
CMD ["serve", "--data-dir", "/var/lib/cognivium", "--listen", "0.0.0.0:8080"]
