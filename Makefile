.PHONY: up down logs test generate
up:
	docker compose up --build -d
down:
	docker compose down
logs:
	docker compose logs -f users deadlines reminders
test:
	go test ./...
generate:
	sh scripts/generate.sh
