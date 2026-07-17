# Stage 1: Build
FROM gcc:13-bookworm AS build
WORKDIR /build
COPY *.h *.cpp ./
# Compile the engine with static linking
RUN g++ -std=c++17 -O2 main.cpp -o engine -static-libstdc++ -static-libgcc

# Stage 2: Run
FROM debian:bookworm-slim 
WORKDIR /usr/local/bin
COPY --from=build /build/engine .
CMD ["./engine"]