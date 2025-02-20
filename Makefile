.PHONY: build run publish subscribe test check clean

build:
	go build -o bin/routerd ./cmd/routerd
	go build -o bin/routectl ./cmd/routectl

run:
	go run ./cmd/routerd

publish:
	./scripts/demo.sh

