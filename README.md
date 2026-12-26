# Tomato Live

FastAPI, a durable dispatch queue and server-sent events. Python 3.13. Local development defaults to SQLite WAL and R*Tree. The public evaluation instance uses Vercel and Neon PostgreSQL.

## Live deployment

- [API documentation](https://tomato-live-six-virid.vercel.app/docs)
- [Health check](https://tomato-live-six-virid.vercel.app/health)
- [OpenAPI schema](https://tomato-live-six-virid.vercel.app/openapi.json)

Set DATABASE_URL to a PostgreSQL connection string and configure JWT_SECRET, WEBHOOK_SECRET, ENABLE_EVAL and CRON_SECRET in Vercel. Deploy with `vercel deploy --prod`. The database initializes on startup. PostgreSQL uses a GiST index on rider coordinates and a transaction-scoped advisory lock for dispatch and state transitions across instances. Location writes lock only the affected rider row. Payments lock the order row. Order creation locks the customer and idempotency key pair.

On Vercel, READY schedules a background task after the HTTP response. The worker drains the durable queue for up to 45 seconds. The daily recovery cron handles stranded jobs. A cold start or interrupted invocation can delay retries. Reconnect SSE streams using Last-Event-ID when the 60-second function limit closes a connection. Rate limits are local to each instance.

## Start an evaluation instance

```sh
pip install -r requirements.txt pytest
export ENABLE_EVAL=1
export WEBHOOK_SECRET=$(python -c 'import secrets; print(secrets.token_hex(32))')
export JWT_SECRET=$(python -c 'import secrets; print(secrets.token_hex(32))')
uvicorn app:app
```

PowerShell uses `$env:ENABLE_EVAL="1"` and `$env:WEBHOOK_SECRET = python -c "import secrets; print(secrets.token_hex(32))"`. The JWT key defaults to a random per-process key. Set a stable key to preserve tokens across restarts. Open [Swagger](http://127.0.0.1:8000/docs) or fetch `/openapi.json`. Health check is `/health`.

Copy `.env.example` to `.env` for local configuration and supply your own keys. Run `uvicorn app:app --env-file .env` to load it. Export the same webhook key in the simulator shell. For the hosted evaluation, use the signing key supplied in the brief. Keep keys outside Git.

## Test logins

There are no shared passwords. Use the actor endpoint below to mint a fresh customer, restaurant and rider login. In Swagger, select Authorize and paste the corresponding token without the Bearer prefix. Switch tokens for each role. The admin role requires a trusted operator to issue a token using the configured server key.

## Feature status

| Feature | Status |
| --- | --- |
| Roles, validation, order transitions and idempotency | Implemented |
| Signed payment verification and replay rejection | Implemented |
| Nearest-rider dispatch, capacity checks and 30-second expiry | Implemented |
| SSE tracking, ETA, grounded support and delay labels | Implemented |
| Rate limiting | Per instance |
| Route batching and surge assignment | Not implemented |

The live 300-order simulation completed in 65.11 seconds with 100 riders, zero duplicate assignments and peak load one. The local 200-order run reached capacity two. See [architecture and trade-offs](ARCHITECTURE.md).

## AI usage log

The project brief and deployment choices came from the user. OpenAI Codex generated the backend, tests, simulator and documentation, helped debug the load tests, and configured and verified the Vercel and Neon deployment. Runtime support uses a local intent classifier and authorized data lookups.

## API walkthrough

All routes below use the `/api` prefix. Send JSON and `Authorization: Bearer <token>` except for actor creation and payment. Errors use `{"error":{"code":409,"message":"Invalid transition"}}`.

1. POST `/eval/actors` with `{"riders":2,"restaurants":1,"customers":1,"near":{"lat":28.61,"lng":77.21},"rider_capacity":2}`. Each group contains IDs and 24-hour JWTs. Riders start online at the supplied coordinates. Admin tokens are issued by trusted operators via `app.token("admin","ops")` with the server key.
2. Customer POST `/orders` with header `Idempotency-Key: lunch-1` and body `{"restaurant_id":"<id>","pickup":{"lat":28.61,"lng":77.21},"dropoff":{"lat":28.62,"lng":77.22},"total":500}`. Total is in integer minor units. Reusing the same key and payload returns the current order. A conflicting payload returns 409.
3. POST `/payments/webhook` with `{"id":"evt-1","type":"payment.succeeded","data":{"order_id":"<id>","amount":500}}`. Sign the exact bytes with HMAC-SHA256 over the Unix timestamp, a dot and the body. Header `X-Signature: t=<seconds>,v1=<hex>`. See `simulate.payment` for a signer. The server checks a five-minute window, the amount, the order state and uniqueness of both payment and event. Replays return 409.
4. Restaurant POST `/orders/{id}/status` with `{"status":"ACCEPTED"}` after payment, then `{"status":"READY"}`.
5. Rider POST `/riders/{id}/location` with `{"lat":28.61,"lng":77.21}` every five seconds. GET `/riders/{id}/offers` returns `{"offers":[{"offer_id":"...","order_id":"..."}]}`. POST `/riders/{id}/offers/{offerId}/accept` with an empty body. The assigned rider then posts PICKED_UP and DELIVERED to the status endpoint.
6. Customer GET `/orders/{id}` for a snapshot. Use `curl -N -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8000/api/orders/$ID/track` for SSE. The stream replays status events with sequence IDs and sends tracking snapshots on changes. Reconnect with `Last-Event-ID`. Snapshots sample the latest location every 500 ms. The stream closes on delivery or cancellation.
7. POST `/support/ask` with `{"order_id":"<id>","question":"why is it late?"}` or ask where the order is. A local Naive Bayes intent classifier selects the order lookup and delay explanation tools. Answers use the authorized order snapshot. The ops label describes the current waiting stage or offline rider. There is no promised delivery time, so the service cannot establish a missed deadline.

Customers may cancel PLACED orders. Restaurants may also cancel ACCEPTED orders. Admins may cancel through READY and perform legal transitions. Cancellation removes pending work and releases any assigned slot. Delivery releases a slot. Refunds are outside the mock provider.

## Dispatch and tracking

READY and its queue entry commit together. The worker polls due jobs independently of HTTP. SQLite BEGIN IMMEDIATE serializes competing writers. A partial unique index permits one pending offer per order. Each rider can have one pending offer and up to their capacity in assigned orders. Acceptance checks ownership, expiry, freshness, remaining capacity and unassigned READY state inside the same transaction. It increments load, records the rider, consumes the offer and deletes the job atomically.

At 30 seconds, acceptance returns 409 even if the worker has yet to run. The worker expires the offer and excludes that rider for another minute while trying the next candidate. Empty searches retry after one second. A restart resumes from persisted deadlines.

A ping replaces one latest position and one spatial index entry. An indexed bounding box narrows candidates before exact great-circle distance ranking within 5 km. Riders silent for 60 seconds are excluded. At 100 riders the expected write rate is 20 pings per second. SQLite has one writer and SSE reads scale with subscriber count. The simulator measures a burst, not sustained daily throughput.

ETA assumes 20 km/h straight-line travel, with 90 seconds for pickup and a detour via the restaurant before pickup. Offline riders have no ETA. Delivered orders show zero.

## Tests and deployment

```sh
python -m pytest -qs
python simulate.py
python simulate.py --orders 300
```

Tests start isolated HTTP servers with temporary databases. Use a fresh evaluation instance for each standalone simulation. The default run fills 200 slots. The 300-order run completes deliveries to recycle capacity. Both check unique assignments and peak load. GitHub Actions runs the suite on pushes and pull requests.

The Dockerfile listens on PORT (default 8000). Mount persistent writable storage at /data for durable hosting. The included Render blueprint is for a free evaluation service with ephemeral storage. Import this repo as a Blueprint in Render and verify /health and /docs after deployment. Free service restarts can erase state. The evaluation flag and public test secret are for isolated testing only. For other environments disable ENABLE_EVAL and supply private secrets.

Rate limiting uses per-actor fixed minute windows in memory, with separate IP buckets for the eval and webhook endpoints. Set REQUESTS_PER_MINUTE to override the default 6000. Capacity supports two simultaneous orders but route optimization and surge pricing are outside this implementation.
