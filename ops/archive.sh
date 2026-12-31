#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
umask 077
if [ ! -e .env.archive ]; then
  (set -C; openssl rand -hex 24 >.env.archive)
fi
ARCHIVE_SECRET=$(cat .env.archive)
export ARCHIVE_SECRET
docker compose -f compose.yaml -f archive.yaml up -d storage
docker compose -f compose.yaml -f archive.yaml run --rm --no-deps archive
