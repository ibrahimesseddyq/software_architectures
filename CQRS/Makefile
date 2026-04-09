.PHONY: help up down restart build logs ps clean test shell-app shell-command-db shell-query-db

# ── Config ────────────────────────────────────────────────────────────────────
APP_NAME   = cqrs-app
COMPOSE    = docker compose

# ── Default target ────────────────────────────────────────────────────────────
help:
	@echo ""
	@echo "  Usage: make <target>"
	@echo ""
	@echo "  Lifecycle"
	@echo "    up              Build images and start all containers"
	@echo "    down            Stop and remove all containers"
	@echo "    restart         down + up"
	@echo "    build           Rebuild the app image (no cache)"
	@echo ""
	@echo "  Observability"
	@echo "    logs            Tail logs from all containers"
	@echo "    logs-app        Tail logs from the Spring Boot app only"
	@echo "    ps              Show running container status"
	@echo ""
	@echo "  Development"
	@echo "    test            Run Maven tests (outside Docker)"
	@echo "    shell-app       Open a shell inside the app container"
	@echo "    shell-command-db  Open psql in the command database"
	@echo "    shell-query-db    Open psql in the query database"
	@echo ""
	@echo "  Cleanup"
	@echo "    clean           Remove containers, images and volumes"
	@echo ""

# ── Lifecycle ─────────────────────────────────────────────────────────────────

up:
	$(COMPOSE) up --build -d
	@echo ""
	@echo "  App is up → http://localhost:8080"
	@echo "  command-db → localhost:5432"
	@echo "  query-db   → localhost:5433"
	@echo ""

down:
	$(COMPOSE) down

restart: down up

build:
	$(COMPOSE) build --no-cache app

# ── Observability ─────────────────────────────────────────────────────────────

logs:
	$(COMPOSE) logs -f

logs-app:
	$(COMPOSE) logs -f app

ps:
	$(COMPOSE) ps

# ── Development ───────────────────────────────────────────────────────────────

test:
	./mvnw test

shell-app:
	docker exec -it $(APP_NAME) sh

shell-command-db:
	docker exec -it cqrs-command-db \
		psql -U command_user -d command_db

shell-query-db:
	docker exec -it cqrs-query-db \
		psql -U query_user -d query_db

# ── Cleanup ───────────────────────────────────────────────────────────────────

clean:
	$(COMPOSE) down --volumes --rmi all --remove-orphans
	@echo "All containers, images and volumes removed."