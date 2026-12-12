.PHONY: up down ci

# Cria o .env a partir do exemplo na primeira execução
.env:
	cp .env.example .env

up: .env
	docker compose up -d --build

down:
	docker compose down -v

ci:
	@echo "Executando testes locais..."
	pip install pytest
	pytest test_dag.py
