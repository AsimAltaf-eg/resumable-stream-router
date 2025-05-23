#!/usr/bin/env sh
set -eu

go run ./cmd/routectl -topic alerts -client demo-publisher -publish '{"severity":"high","service":"billing"}'
