FROM debian:bookworm-slim AS build

RUN apt-get update && apt-get install -y --no-install-recommends \
    clang \
    libclang-rt-14-dev \
    llvm \
    make \
    pkg-config \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /cov
COPY savescum/valkey/cov/libsavescum_cov.c savescum/valkey/cov/savescum_cov.h ./
RUN clang -O2 -fPIC -fno-stack-protector -fno-sanitize=all -fno-sanitize-coverage=trace-pc-guard \
        -c libsavescum_cov.c -o libsavescum_cov.o \
    && ar rcs /usr/local/lib/libsavescum_cov.a libsavescum_cov.o

WORKDIR /src
COPY Makefile ./
COPY deps ./deps
COPY src ./src

# Build Valkey from source with Clang + ASan + UBSan + LLVM SanitizerCoverage
# writing directly into /dev/savescum-cov.
# MALLOC=libc + USE_JEMALLOC=no is required by ASan.
RUN make -C src -j"$(nproc)" \
    CC=clang \
    MALLOC=libc \
    USE_JEMALLOC=no \
    OPTIMIZATION=-O1 \
    SERVER_CFLAGS="-fsanitize=address,undefined -fno-sanitize-recover=all -fno-omit-frame-pointer -fsanitize-coverage=trace-pc-guard" \
    SERVER_LDFLAGS="-fsanitize=address,undefined -Wl,--whole-archive /usr/local/lib/libsavescum_cov.a -Wl,--no-whole-archive" \
    valkey-server \
    && install -m 0755 src/valkey-server /usr/local/bin/valkey-server \
    && ln -sf /usr/local/bin/valkey-server /usr/local/bin/valkey-sentinel \
    && ln -sf /usr/local/bin/valkey-server /usr/local/bin/valkey-check-aof \
    && ln -sf /usr/local/bin/valkey-server /usr/local/bin/valkey-check-rdb

FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    llvm \
    netcat-openbsd \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && ln -sf "$(which llvm-symbolizer-14 || which llvm-symbolizer)" /usr/bin/llvm-symbolizer \
    && mkdir -p /data /etc/valkey

COPY --from=build /usr/local/bin/valkey-server /usr/local/bin/valkey-server
COPY savescum/replication/entrypoint-node.sh /usr/local/bin/entrypoint-node.sh
COPY savescum/replication/entrypoint-sentinel.sh /usr/local/bin/entrypoint-sentinel.sh
RUN chmod +x /usr/local/bin/entrypoint-node.sh /usr/local/bin/entrypoint-sentinel.sh \
    && ln -sf /usr/local/bin/valkey-server /usr/local/bin/valkey-sentinel \
    && ln -sf /usr/local/bin/valkey-server /usr/local/bin/valkey-check-aof \
    && ln -sf /usr/local/bin/valkey-server /usr/local/bin/valkey-check-rdb

WORKDIR /data
EXPOSE 6379 26379
ENTRYPOINT ["/usr/local/bin/valkey-server"]
