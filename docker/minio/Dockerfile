FROM golang:1.24.2-bookworm AS builder

ENV GOTOOLCHAIN=local GOMAXPROCS=2

# Pin the same source releases as the locally cached development image.
WORKDIR /src/minio
RUN curl -fsSL https://codeload.github.com/minio/minio/tar.gz/refs/tags/RELEASE.2025-04-22T22-12-26Z -o /tmp/minio.tar.gz \
    && echo "1a63209927b9d1fb239b2a776b7b01d1902eff19379a108f4bc7005edcc0968c  /tmp/minio.tar.gz" | sha256sum -c - \
    && tar -xzf /tmp/minio.tar.gz --strip-components=1 -C /src/minio \
    && CGO_ENABLED=0 go build -p 2 -trimpath -o /out/minio .

WORKDIR /src/mc
RUN curl -fsSL https://codeload.github.com/minio/mc/tar.gz/refs/tags/RELEASE.2025-04-16T18-13-26Z -o /tmp/mc.tar.gz \
    && echo "526ec538e7f83e4bfa631788129b08ec85898ca572ce0523ebf9a597946bea27  /tmp/mc.tar.gz" | sha256sum -c - \
    && tar -xzf /tmp/mc.tar.gz --strip-components=1 -C /src/mc \
    && CGO_ENABLED=0 go build -p 2 -trimpath -o /out/mc .

FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /out/minio /usr/local/bin/minio
COPY --from=builder /out/mc /usr/local/bin/mc

EXPOSE 9000 9001
ENTRYPOINT ["/usr/local/bin/minio"]
CMD ["server", "/data", "--console-address", ":9001"]
