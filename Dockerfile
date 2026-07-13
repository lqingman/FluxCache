FROM ubuntu:24.04 AS build
RUN apt-get update && apt-get install -y --no-install-recommends cmake g++ libboost-system-dev && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
RUN cmake -S . -B build -DFLUXCACHE_BUILD_TESTS=OFF -DFLUXCACHE_BUILD_BENCHMARKS=OFF -DCMAKE_BUILD_TYPE=Release && cmake --build build -j

FROM ubuntu:24.04
RUN apt-get update && apt-get install -y --no-install-recommends libboost-system1.83.0 && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/build/fluxcached /usr/local/bin/fluxcached
VOLUME ["/data"]
EXPOSE 6380
ENTRYPOINT ["fluxcached", "--address", "0.0.0.0", "--wal", "/data/fluxcache.wal", "--snapshot", "/data/fluxcache.snapshot"]

