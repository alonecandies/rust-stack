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

1. Copy `.env.example` to `.env` and set `JWT_SECRET` to your own random value of at least 32 bytes, for example the output of `openssl rand -hex 32`. The service refuses to start without it. Update the other values as needed. With Docker Compose the app does not use `DATABASE_URL`, `REDIS_URL` and `KAFKA_BROKERS` from `.env`, but the addresses of the containers in `docker-compose.yml`.
2. Build and run with Docker Compose:
   ```sh
   docker-compose up --build
   ```
3. Or run locally, with MySQL, Redis and Kafka at the addresses in `.env`:
   ```sh
   cargo run
   ```

## Running the App in Docker

To run the backend app inside Docker (standalone):

```sh
docker build -t rust-stack .
docker run --env-file .env -p 127.0.0.1:3000:3000 -p 127.0.0.1:4000:4000 rust-stack
```

The image contains no settings and no secrets: they come from `--env-file`. Inside the container `localhost` is the container itself, so `.env` needs addresses that it can reach, for example `host.docker.internal` for MySQL and Redis on your own machine (Docker Desktop). A Kafka broker must also advertise such an address. The one in `docker-compose.yml` advertises `127.0.0.1`, so with that broker run the app through Docker Compose too.

To run the full stack (app + MySQL + Redis + Kafka) with Docker Compose:

```sh
docker-compose up --build
```

When using Docker Compose, the backend app is available at `localhost:3000` (HTTP) and `localhost:4000` (TCP socket). All services (MySQL, Redis, Kafka, Zookeeper) are started together for a full-stack local environment.

Only your own machine can reach any of this: the passwords of these four services are public or missing, and the examples of the app have no login. To open the app to your network, first add a login. Then set `BIND_ADDRESS=0.0.0.0` for `cargo run`, or take `127.0.0.1:` away from its two ports in `docker-compose.yml` or `docker run`.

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

## Examples

- **Users** (`/users`, `/users/:id`): the database assigns the `id`, so a request body can leave it out. A user that does not exist is a 404, for `PUT` and `DELETE` too.
- **Cache** (`/cache/:key`): connects to Redis again by itself after an outage. While Redis does not answer, a request ends with an error after a few seconds.
- **Kafka** (`/kafka/produce/:topic`, `/kafka/consume/:topic`): consuming returns up to five of the messages that are waiting. `[]` means that the topic has no new messages. The requests are served one after the other, and one that cannot be served within 10 seconds is an error. A message can come a second time, for example after a crash or a stop without Kafka.
- **Socket** (port 4000): sends back everything until the client closes the connection. It disconnects a client after 30 seconds of silence and serves at most 100 clients at a time.

On Ctrl-C or SIGTERM (`docker stop`) the service takes no more requests, gives the open ones a second to finish and then stops.

## Authentication

**This template has no login.** The `users` table holds no passwords, so nothing here can tell who a caller is, and by default nobody can get a token. Add a login of your own that first checks who the caller is and only then signs a token with `encode_jwt`.

What is there is the check of a token (`Authorization: Bearer <JWT>`, HS256, signed with `JWT_SECRET`): take `AuthUser` as an argument in every handler that needs a signed-in user. Only `GET /auth/protected` does so. The user, cache and Kafka examples are open to everybody who can reach the port.

To try it during development, set `DEV_TOKEN_ENDPOINT=true`. This adds `POST /auth/token`, which signs any claims for anybody, so never set it in production:

```sh
TOKEN=$(curl -s localhost:3000/auth/token -H 'Content-Type: application/json' -d '{"sub":"dev","exp":4102444800}' | tr -d '"')
curl localhost:3000/auth/protected -H "Authorization: Bearer $TOKEN"
```

## Database Migrations

The `users` table is created automatically when using Docker Compose, via the migration in `migrations/create_users.sql`. If running locally, execute the SQL in that file on your MySQL instance before starting the app.

With `SQLX_OFFLINE=true`, as in `.env.example`, the build checks the SQL queries against the results saved in `.sqlx` and needs no database. After changing a query, run `cargo sqlx prepare` (from `sqlx-cli`) with your database running, and commit `.sqlx`.

## Tests

```sh
cargo test
```

This needs no services. The test of the MySQL queries only runs on request, against a database of your choice:

```sh
TEST_DATABASE_URL=mysql://user:password@localhost:3306/rust_stack cargo test -- --ignored
```

---

See code for more details and examples.
