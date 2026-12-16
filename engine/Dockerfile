# Stage 1: build with CMake (fetches nlohmann/json at configure time)
FROM gcc:13-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends cmake && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY CMakeLists.txt *.h *.cpp ./
COPY bench ./bench
COPY fuzz ./fuzz
RUN cmake -S . -B /build -DCMAKE_BUILD_TYPE=Release \
      -DCMAKE_EXE_LINKER_FLAGS="-static-libstdc++ -static-libgcc" \
 && cmake --build /build --target engine -j"$(nproc)"

# Stage 2: run
FROM debian:bookworm-slim
WORKDIR /usr/local/bin
COPY --from=build /build/engine .
CMD ["./engine"]
