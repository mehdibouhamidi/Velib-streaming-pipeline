# .env est optionnel ici : `make up` le crée depuis .env.example au besoin
-include .env
export

COMPOSE := docker compose

.PHONY: help env up down clean logs ps topics psql migrate lag test lint

help: ## Affiche cette aide
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-10s %s\n", $$1, $$2}'

env: ## Crée .env à partir de .env.example s'il n'existe pas
	@test -f .env || cp .env.example .env

up: env ## Lance toute la stack en arrière-plan (reconstruit les images si le code a changé)
	$(COMPOSE) up -d --build

down: ## Arrête la stack (les données sont conservées)
	$(COMPOSE) down

clean: ## Arrête la stack ET supprime les volumes (repart de zéro)
	$(COMPOSE) down -v

logs: ## Suit les logs de tous les services
	$(COMPOSE) logs -f --tail=100

ps: ## État des services
	$(COMPOSE) ps

topics: ## Décrit les topics Kafka
	$(COMPOSE) exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe

psql: ## Ouvre un shell psql dans le conteneur PostgreSQL
	$(COMPOSE) exec postgres psql -U $(POSTGRES_USER) -d $(POSTGRES_DB)

migrate: ## Applique les scripts sql/ à une base existante (ils sont idempotents)
	for f in $$(ls sql/*.sql sql/*.sh | sort); do \
		case $$f in \
			*.sql) $(COMPOSE) exec -T postgres psql -q -v ON_ERROR_STOP=1 -U $(POSTGRES_USER) -d $(POSTGRES_DB) -f /docker-entrypoint-initdb.d/$$(basename $$f) || exit 1 ;; \
			*.sh)  $(COMPOSE) exec -T postgres sh /docker-entrypoint-initdb.d/$$(basename $$f) || exit 1 ;; \
		esac; \
	done

lag: ## Affiche le lag des consumer groups
	$(COMPOSE) exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --all-groups

# Tests d'idempotence : PostgreSQL de la stack, dans un schéma temporaire supprimé à la fin
TEST_DATABASE_URL ?= postgresql://$(POSTGRES_USER):$(POSTGRES_PASSWORD)@localhost:$(POSTGRES_PORT)/$(POSTGRES_DB)

test: ## Lance les tests (ceux qui utilisent PostgreSQL sont ignorés si la stack est arrêtée)
	TEST_DATABASE_URL=$(TEST_DATABASE_URL) python -m pytest -v

lint: ## Vérifie le style et le formatage (ruff)
	ruff check .
	ruff format --check .
