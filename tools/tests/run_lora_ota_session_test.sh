#!/usr/bin/env bash
# Builds and runs the host test of the shared OTA receiver
# (src/helpers/LoRaOTASession.cpp) with an in-memory backend.
# Needs a host g++: the one on PATH, or failing that the one inside WSL.
set -eu
cd "$(dirname "$0")/../.."

SRCS="tools/tests/lora_ota_session_test.cpp src/helpers/LoRaOTASession.cpp"
FLAGS="-std=c++11 -Wall -Wextra -Werror -O1 -g -fsanitize=address,undefined -fno-sanitize-recover=all -DLORA_OTA_HOST_TEST"

if command -v g++ >/dev/null 2>&1; then
  out="$(mktemp -d)"
  trap 'rm -rf "$out"' EXIT
  g++ $FLAGS $SRCS -o "$out/lora_ota_session_test"
  "$out/lora_ota_session_test"
elif command -v wsl.exe >/dev/null 2>&1; then
  # Relative paths only: the repository is reached through the current directory.
  MSYS_NO_PATHCONV=1 wsl.exe -e sh -c "out=\$(mktemp -d) && g++ $FLAGS $SRCS -o \$out/t && \$out/t; rc=\$?; rm -rf \$out; exit \$rc"
else
  echo "no host g++ found (neither on PATH nor in WSL)" >&2
  exit 2
fi
