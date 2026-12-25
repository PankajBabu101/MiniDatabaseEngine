# Stage 1: Build optimized Release binaries
FROM debian:bookworm-slim AS builder

RUN apt-get update && \
    apt-get install -y --no-install-recommends cmake g++ make && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY CMakeLists.txt ./
COPY include ./include
COPY src ./src
COPY tests ./tests

RUN cmake -S . -B build -DCMAKE_BUILD_TYPE=Release && \
    cmake --build build --target kv_node coordinator -j && \
    strip build/kv_node build/coordinator

# Stage 2: Minimal runtime image
FROM debian:bookworm-slim AS runtime

RUN mkdir -p /var/lib/kv/wal && chmod 777 /var/lib/kv/wal

COPY --from=builder /src/build/kv_node /usr/local/bin/kv_node
COPY --from=builder /src/build/coordinator /usr/local/bin/coordinator

EXPOSE 9000 9001 9002 9003 9004

CMD ["kv_node"]
