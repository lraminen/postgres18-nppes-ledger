#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

uv sync --locked

if [[ ! -e .env && ! -L .env ]]; then
    password=$(uv run --no-sync python -c 'import secrets; print(secrets.token_hex(24))')
    (
        umask 077
        set -o noclobber
        sed "s/replace-with-local-password/$password/" .env.example > .env
    )
fi

docker compose config --quiet
