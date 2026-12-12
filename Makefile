.PHONY: up down clean ci dashboard

# Cria o .env a partir do exemplo na primeira execução
.env:
	cp .env.example .env

up: .env
	docker compose up -d --build

# Para os containers. Os bancos e o MinIO recomeçam vazios na próxima subida,
# mas os datasets baixados ficam no volume pipeline-data.
down:
	docker compose down

# Remove tudo, inclusive os datasets baixados
clean:
	docker compose down -v

ci:
	@echo "Executando testes locais..."
	pip install pytest
	pytest test_dag.py

# Baixa o último dashboard gerado pela DAG para ./dashboard.html
dashboard:
	docker compose exec -T airflow-scheduler python -c "from airflow.providers.amazon.aws.hooks.s3 import S3Hook; import sys; sys.stdout.write(S3Hook('aws_default').read_key('dashboard/dashboard.html', 'user-analytics'))" > dashboard.html
	@echo "Dashboard salvo em dashboard.html"
