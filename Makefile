include .env
export

.PHONY: run test test-race db-create db-reset lint build

run:
	go run ./cmd/server

build:
	go build -o bin/server ./cmd/server

test:
	go test ./...

test-race:
	go test -race -count=1 ./...

lint:
	go vet ./...

db-create:
	createdb tomato 2>/dev/null || true
	createdb tomato_test 2>/dev/null || true

db-reset:
	dropdb --if-exists tomato && createdb tomato
