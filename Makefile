# .env est optionnel ici : `make up` le crée depuis .env.example au besoin
-include .env
export

COMPOSE := docker compose

.PHONY: help env up down clean logs ps topics psql test

help: ## Affiche cette aide
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-10s %s\n", $$1, $$2}'

env: ## Crée .env à partir de .env.example s'il n'existe pas
	@test -f .env || cp .env.example .env

up: env ## Lance toute la stack en arrière-plan
	$(COMPOSE) up -d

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

test: ## Lance les tests unitaires
	python -m pytest -v
