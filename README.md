# Go Kafka Comment Events
A simple example of a Kafka-based comment event system using Go, Docker, and [sarama](https://github.com/ibm/sarama). The project consists of a producer (HTTP API) and a consumer, both containerized, communicating via a Kafka broker.

## Components
### Producer
- REST API built with [Fiber](https://github.com/gofiber/fiber).
- Accepts POST requests to `/api/v1/comments` and pushes comment data to the Kafka topic `comments`.

### Consumer
- Listens to the `comments` topic and logs received messages.

### Kafka Broker
- Uses the official Apache Kafka Docker image.

## Prerequisites
- [Docker](https://www.docker.com/)
- [Docker Compose](https://docs.docker.com/compose/)
- (Optional) [Go](https://golang.org/) 1.25+ for local development

## Usage
### Start All Services
```sh
make up
```
This will:
Build and start the Kafka broker, producer, and consumer containers.

### Stop All Services
```sh
make down
```
This will:
Stop and remove all containers and associated volumes.

### Producer API
Endpoint: POST /api/v1/comments
Body: JSON, e.g.

```json
{
  "text": "Hello, Kafka!"
}
```

Port: 3000 (exposed on localhost)

```bash
curl -X POST http://localhost:3000/api/v1/comments \
  -H "Content-Type: application/json" \
  -d '{"text":"Hello, Kafka!"}'
```