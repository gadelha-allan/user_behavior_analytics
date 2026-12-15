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

# Lint e testes (mesmos passos do .github/workflows/ci.yml). O teste do
# DagBag é pulado se o Airflow não estiver instalado no ambiente.
ci:
	pip install -r requirements-dev.txt duckdb==2.0.1
	ruff check .
	ruff format --check .
	pytest

# Baixa o dashboard da execução mais recente (ou de DS=AAAA-MM-DD) para ./dashboard.html
dashboard:
	docker compose exec -T -e DS="$(DS)" -e AIRFLOW__LOGGING__LOGGING_LEVEL=ERROR airflow-scheduler python -c "$$DOWNLOAD_DASHBOARD" > dashboard.html
	@echo "Dashboard salvo em dashboard.html"

define DOWNLOAD_DASHBOARD
import os, sys
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
hook = S3Hook('aws_default')
keys = hook.list_keys('user-analytics', prefix='dashboard/dt=') or []
wanted = os.environ.get('DS')
key = f'dashboard/dt={wanted}/dashboard.html' if wanted else max(keys)
sys.stdout.write(hook.read_key(key, 'user-analytics'))
endef
export DOWNLOAD_DASHBOARD
