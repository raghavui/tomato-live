"""Run against a fresh evaluation instance."""

import argparse
import hashlib
import hmac
import json
import os
import secrets
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import httpx

NEAR = {"lat": 28.61, "lng": 77.21}
SECRET = os.getenv("WEBHOOK_SECRET") or secrets.token_hex(32)


def headers(actor):
    return {"Authorization": "Bearer " + actor["token"]}


def payment(key, amount=500, stamp=None):
    raw = json.dumps(
        {
            "id": "pay-" + key,
            "type": "payment.succeeded",
            "data": {"order_id": key, "amount": amount},
        }
    ).encode()
    stamp = str(stamp or int(time.time()))
    digest = hmac.new(
        SECRET.encode(), stamp.encode() + b"." + raw, hashlib.sha256
    ).hexdigest()
    return dict(content=raw, headers={"X-Signature": f"t={stamp},v1={digest}"})


def seed(client, count):
    return (
        client.post(
            "/api/eval/actors",
            json=dict(
                riders=count, restaurants=1, customers=1, near=NEAR, rider_capacity=2
            ),
        )
        .raise_for_status()
        .json()
    )


def create(client, actors, key):
    return client.post(
        "/api/orders",
        headers={**headers(actors["customers"][0]), "Idempotency-Key": key},
        json=dict(
            restaurant_id=actors["restaurants"][0]["id"],
            pickup=NEAR,
            dropoff={"lat": NEAR["lat"] + 0.01, "lng": NEAR["lng"] + 0.01},
            total=500,
        ),
    )


def change(client, actor, key, state):
    return client.post(
        f"/api/orders/{key}/status", headers=headers(actor), json={"status": state}
    )


def ready(client, actors, key):
    order = create(client, actors, key).raise_for_status().json()["id"]
    client.post("/api/payments/webhook", **payment(order)).raise_for_status()
    for state in ("ACCEPTED", "READY"):
        change(client, actors["restaurants"][0], order, state).raise_for_status()
    return order


def inbox(client, rider):
    return (
        client.get(f"/api/riders/{rider['id']}/offers", headers=headers(rider))
        .raise_for_status()
        .json()["offers"]
    )


def claim(client, rider, offer):
    return client.post(
        f"/api/riders/{rider['id']}/offers/{offer}/accept", headers=headers(rider)
    )


def move(client, rider, lat):
    return client.post(
        f"/api/riders/{rider['id']}/location",
        headers=headers(rider),
        json=dict(lat=lat, lng=NEAR["lng"]),
    )


def simulate(client, count):
    start = time.monotonic()
    actors = seed(client, 100)
    riders = actors["riders"]
    assigned = set()
    active = Counter()
    peak = 0
    tick = 0
    with ThreadPoolExecutor(24) as orders, ThreadPoolExecutor(32) as pool:
        jobs = [orders.submit(ready, client, actors, str(i)) for i in range(count)]

        def poll(rider):
            for offer in inbox(client, rider):
                response = claim(client, rider, offer["offer_id"])
                if response.status_code == 409:
                    continue
                result = response.raise_for_status().json()
                return rider, result["id"]

        def complete(rider, key):
            for state in ("PICKED_UP", "DELIVERED"):
                change(client, rider, key, state).raise_for_status()

        while len(assigned) < count:
            elapsed = time.monotonic() - start
            assert elapsed < 120, f"Timeout after assigning {len(assigned)}"
            if elapsed >= tick:
                list(
                    pool.map(
                        lambda r: move(
                            client, r, NEAR["lat"] + tick / 10000
                        ).raise_for_status(),
                        riders,
                    )
                )
                tick += 5
            deliveries = []
            for result in pool.map(poll, riders):
                if result:
                    rider, key = result
                    assert key not in assigned
                    assigned.add(key)
                    active[rider["id"]] += 1
                    peak = max(peak, active[rider["id"]])
                    assert peak <= 2
                    if count > 200:
                        deliveries.append((rider, pool.submit(complete, rider, key)))
            for rider, task in deliveries:
                task.result()
                active[rider["id"]] -= 1
        assert assigned == {job.result() for job in jobs}
    print(
        f"{count} unique assignments, 100 riders, peak load {peak}, {time.monotonic() - start:.2f}s"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://127.0.0.1:8000")
    parser.add_argument("--orders", type=int, default=200)
    args = parser.parse_args()
    with httpx.Client(base_url=args.url, timeout=20, trust_env=False) as client:
        simulate(client, args.orders)
