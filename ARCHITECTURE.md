# Tomato Live architecture

```mermaid
flowchart LR
    C[Customer] --> API[FastAPI on Vercel]
    R[Restaurant] --> API
    D[Rider] --> API
    P[Mock payment provider] --> API
    API --> DB[(Neon PostgreSQL)]
    API -->|After READY response| W[Dispatch worker]
    Cron[Recovery cron] --> W
    W -->|Read due jobs and create offers| DB
    DB -->|Events and latest position| SSE[Tracking stream]
    SSE --> C
    API -->|Authorized lookup| S[Support tools]
    S --> DB
```

## Data model

| Table | Purpose and constraints |
| --- | --- |
| orders | Customer, restaurant, pickup, destination, total, payment flag, status and one nullable rider. Unique customer and idempotency key. |
| riders | Latest coordinates, last ping, capacity and active load. A database check enforces zero through capacity. |
| payments | One successful event per order. Event ID and order ID are independently unique. |
| jobs | One due timestamp per queued order. Indexed by due time. |
| offers | Rider, order, state and expiry. A partial unique index limits each order to one pending offer. |
| events | Ordered status history keyed by sequence number for SSE replay. |

## Transaction boundaries

Order creation locks the customer and idempotency key pair in PostgreSQL. Repeating the same payload returns the existing order. A different payload conflicts. Payment verification checks the timestamp and signature over the raw request before locking the order row. Only a matching amount on a PLACED order can set the paid flag.

The restaurant moves a paid order through ACCEPTED to READY. The READY transaction writes the queue entry and status together. Dispatch runs after the response on Vercel. Locally a worker thread polls the queue. Both use the same dispatch logic.

Dispatch and status changes share a transaction-scoped PostgreSQL advisory lock. SQLite uses BEGIN IMMEDIATE. The worker selects the next due job and finds nearby riders with a spatial bounding box, followed by exact great-circle ranking within 5 km. It excludes riders with stale pings, full capacity, pending offers or recent attempts for this order.

An acceptance checks the rider, pending state and expiry after acquiring the lock. It increments load only below capacity, assigns only an unassigned READY order, marks the offer accepted and removes the job in one transaction. A late claim returns 409 even before the worker expires the offer. Delivery or an authorized cancellation releases capacity.

## Trade-offs

- The shared lock simplifies assignment safety but serializes dispatch and transitions. Location writes update individual rider rows and their GiST index entries. SQLite uses an R*Tree.
- Only the latest ping is stored. A rider becomes offline after 60 seconds. SSE polls snapshots every 500 ms and can skip intermediate pings. Status events replay using Last-Event-ID.
- ETA assumes 20 km/h and adds a 90-second pickup allowance before collection. Traffic and route geometry are outside the model.
- Vercel workers drain for up to 45 seconds. A daily recovery cron handles stranded jobs. A dedicated continuously running queue consumer would reduce recovery latency.
- Rate limits are per instance. The support classifier selects tools locally and uses authorized order data for the answer. A waiting stage alone cannot establish a missed delivery deadline.
