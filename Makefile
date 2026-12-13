.PHONY: up down test verify
up:
	docker compose up -d
down:
	docker compose down
test:
	pytest tests/
verify:
	./verify.sh
