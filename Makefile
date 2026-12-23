.PHONY: up down test test-race chaos build logs psql reset

up:            ## start everything (databases, emulator, migrations, seed, services x2, provider x2)
	docker compose up -d --build
	scripts/wait-ready.sh

down:
	docker compose down

reset:         ## wipe all data volumes
	docker compose down -v

build:
	go build ./...

test:          ## failure-scenario tests (needs Docker for testcontainers)
	go test ./... -count=1

test-race:
	go test ./... -count=1 -race

chaos:         ## 100k chaos run; report in results/chaos.md
	scripts/chaos.sh

logs:
	docker compose logs -f --tail=50

psql:
	docker compose exec app-db psql -U postgres -d emailcamp
