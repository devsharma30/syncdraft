.PHONY: help proto server client test test-go test-ts e2e smoke clean mongo-up mongo-down

help:
	@echo "make proto       — regenerate protobuf bindings (Go + TS)"
	@echo "make server      — run Go server (file-store by default; SYNCDRAFT_STORE=mongo for mongo)"
	@echo "make client      — run vite dev server"
	@echo "make test        — run all tests"
	@echo "make test-go     — Go unit tests"
	@echo "make test-ts     — TS unit tests"
	@echo "make e2e         — 2-client convergence E2E"
	@echo "make smoke       — boot mongo, run server, run e2e, tear down"
	@echo "make mongo-up    — start mongo container"
	@echo "make mongo-down  — stop mongo container"
	@echo "make clean       — remove generated/build artifacts"

proto:
	docker compose --profile tools run --rm protogen

mongo-up:
	docker compose up -d mongo

mongo-down:
	docker compose down

server:
	cd server && go run ./cmd/syncdraft

client:
	cd client && npm run dev

test-go:
	cd server && go test ./...

test-ts:
	cd client && npm test -- --run

test: test-go test-ts

e2e:
	npm run e2e

smoke:
	@echo "Starting server in background (file-store mode)..."
	@cd server && (go run ./cmd/syncdraft & echo $$! > /tmp/syncdraft.pid)
	@sleep 2
	@npm run e2e; status=$$?; \
		kill `cat /tmp/syncdraft.pid` 2>/dev/null; rm -f /tmp/syncdraft.pid; \
		exit $$status

clean:
	rm -rf client/node_modules client/dist client/.vite
	cd server && go clean ./...
