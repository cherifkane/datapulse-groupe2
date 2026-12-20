.PHONY: up down test verify env env-recreate
up:
	docker compose up -d
down:
	docker compose down
test:
	pytest tests/
verify:
	./verify.sh

.PHONY: stats dashboard
stats:
	docker stats --no-stream --format "table {{.Name}}\t{{.MemUsage}}\t{{.MemPerc}}\t{{.CPUPerc}}"
dashboard:
	python3 dashboard/build_dashboard.py

env:
	@./infra/gen-env.sh
env-recreate:
	@./infra/gen-env.sh --force

.PHONY: init-tables
init-tables:
	docker compose exec -T spark-thrift /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000 -n admin -f /sql/10_streaming_tables.sql