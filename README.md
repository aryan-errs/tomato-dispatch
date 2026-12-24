# Tomato dispatch

Backend for food-order dispatch: orders, payments, rider locations, race-safe rider assignment and live tracking.
The design, the answers to the walkthrough questions and the build order are in [PLAN.md](PLAN.md).

## Run locally
Needs Go 1.27, Postgres and Redis.

```sh
cp .env.example .env        # then set JWT_SECRET (openssl rand -hex 32)
make db-create              # creates the tomato and tomato_test databases
make run                    # applies migrations, starts the API and workers on :8080
```

- Health: `GET /healthz`
- API docs: `/docs`

## Status
Setup done (milestone 0). Features are added milestone by milestone; see PLAN.md.
