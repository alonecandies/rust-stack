# Rust Clean Architecture Backend Template

This is a well-structured Rust backend template following Clean Architecture principles, with:

- MySQL (sqlx)
- Redis (with example)
- Kafka (with example)
- Docker for containerization
- axum for HTTP server (with CRUD example)
- tokio for sockets (with example)
- serde for serialization
- tracing for logging
- config for environment
- JWT authentication

## Getting Started

1. Copy `.env.example` to `.env` and update values as needed.
2. Build and run with Docker Compose:
   ```sh
   docker-compose up --build
   ```
3. Or run locally:
   ```sh
   cargo run
   ```

## Running the App in Docker

To run the backend app inside Docker (standalone):

```sh
docker build -t rust-stack .
docker run --env-file .env -p 3000:3000 -p 4000:4000 rust-stack
```

To run the full stack (app + MySQL + Redis + Kafka) with Docker Compose:

```sh
docker-compose up --build
```

When using Docker Compose, the backend app is available at `localhost:3000` (HTTP) and `localhost:4000` (TCP socket). All services (MySQL, Redis, Kafka, Zookeeper) are started together for a full-stack local environment.

## Project Structure

- `src/domain` - Business entities and logic
- `src/application` - Use cases and DTOs
- `src/infrastructure` - Database, cache, message queue, etc.
- `src/interface` - HTTP handlers, socket handlers, etc.
- `src/config` - Configuration loading

## Features

- MySQL, Redis, Kafka integration
- axum CRUD example
- tokio socket example
- JWT authentication
- Tracing/logging
- Configurable via `.env`

## Database Migrations

The `users` table is created automatically when using Docker Compose, via the migration in `migrations/create_users.sql`. If running locally, execute the SQL in that file on your MySQL instance before starting the app.

---

See code for more details and examples.
