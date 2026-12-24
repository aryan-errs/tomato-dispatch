include .env
export

.PHONY: run test test-race db-create db-reset lint build sim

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

# The brief's load test against a running server (EVAL_ENABLED=true): 100 riders, 300 orders in 2 minutes.
BASE ?= http://localhost:8080
sim:
	go run ./cmd/sim -base $(BASE) -riders 100 -orders 300 -duration 2m -speed 15
