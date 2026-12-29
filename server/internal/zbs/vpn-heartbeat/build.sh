#!/bin/sh
# Builds a static agent (musl + mbedTLS) into the given directory.
set -eu
src=$(cd "$(dirname "$0")" && pwd)
docker run --rm -v "$src":/src:ro -v "$1":/out alpine:3.20 sh -c '
  apk add -q gcc musl-dev mbedtls-dev mbedtls-static linux-headers &&
  gcc -Os -static -s -Wall -ffunction-sections -fdata-sections -Wl,--gc-sections \
    -o /out/zbs-heartbeat /src/agent.c -lmbedtls -lmbedx509 -lmbedcrypto'
