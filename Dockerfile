# syntax=docker/dockerfile:1.7
FROM rust:1.88.0-bookworm AS build
WORKDIR /source
COPY . .
RUN cargo build --release --locked -p srotara-server --bin srotara-server

FROM build AS benchmark
RUN cargo test --release --locked -p srotara-benchmarks --test scm_native --no-run
ENTRYPOINT ["cargo"]
CMD ["test", "--release", "-p", "srotara-benchmarks", "--test", "scm_native", "--", "--nocapture"]

FROM debian:bookworm-slim AS runtime
RUN groupadd --system --gid 65532 srotara \
    && useradd --system --uid 65532 --gid 65532 --home-dir /nonexistent --shell /usr/sbin/nologin srotara \
    && install -d -o 65532 -g 65532 -m 0700 /var/lib/srotara
COPY --from=build --chown=65532:65532 /source/target/release/srotara-server /usr/local/bin/srotara-server
USER 65532:65532
VOLUME ["/var/lib/srotara"]
EXPOSE 7777 7778
ENTRYPOINT ["/usr/local/bin/srotara-server"]
