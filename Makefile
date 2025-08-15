.PHONY: up down

up: ## Starts the Kafka and Go services in the background, rebuilding images and removing any orphaned containers.
	docker-compose -p test-kafka -f docker-compose.yml up --build -d --remove-orphans

down: ## Stops and removes all containers and associated volumes.
	docker-compose -p test-kafka down -v