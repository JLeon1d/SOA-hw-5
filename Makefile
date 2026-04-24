SHELL := /bin/bash
COMPOSE := podman-compose -f deploy/docker-compose.yml
PODMAN_SOCK := $(shell podman machine inspect --format '{{.ConnectionInfo.PodmanSocket.Path}}' 2>/dev/null || echo /run/podman/podman.sock)

export DOCKER_HOST := unix://$(PODMAN_SOCK)
export TESTCONTAINERS_RYUK_DISABLED := true
export TESTCONTAINERS_HOST_OVERRIDE := 127.0.0.1

.PHONY: proto build up down logs ps test test-integration clean

proto:
	protoc --go_out=. --go_opt=paths=source_relative proto/movie_events/v1/event.proto

build:
	go build ./...

up:
	$(COMPOSE) up -d --build

down:
	$(COMPOSE) down -v

logs:
	$(COMPOSE) logs -f --tail=100

ps:
	$(COMPOSE) ps

test:
	go test ./...

test-integration:
	go test -tags=integration -count=1 -timeout=5m ./tests/integration/...

clean: down
	go clean -testcache
