import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest
import uvicorn

from simulate import (
    SECRET,
    change,
    claim,
    create,
    headers,
    inbox,
    move,
    payment,
    ready,
    seed,
    simulate,
)


@pytest.fixture
def api(tmp_path, monkeypatch):
    import store

    if store.POSTGRES:
        from uuid import uuid4

        schema = "test_" + uuid4().hex
        with store.db(True) as conn:
            conn.execute(f"CREATE SCHEMA {schema}")
        store.pool().close()
        monkeypatch.setattr(
            store, "POSTGRES", store.POSTGRES + f"?options=-csearch_path%3D{schema}"
        )
        store.pool.cache_clear()
    monkeypatch.setenv("DATABASE", str(tmp_path / "test.sqlite"))
    import app

    monkeypatch.setattr(app, "WEBHOOK", SECRET)
    monkeypatch.setattr(app, "EVAL", True)
    monkeypatch.setattr(app, "windows", {})
    server = uvicorn.Server(
        uvicorn.Config(app.app, host="127.0.0.1", port=0, log_level="warning")
    )
    thread = threading.Thread(target=server.run)
    thread.start()
    try:
        for _ in range(200):
            if server.started:
                break
            time.sleep(0.02)
        port = server.servers[0].sockets[0].getsockname()[1]
        with httpx.Client(
            base_url=f"http://127.0.0.1:{port}", trust_env=False, timeout=20
        ) as client:
            yield client
    finally:
        server.should_exit = True
        thread.join()
        if store.POSTGRES:
            with store.db(True) as conn:
                conn.execute(f"DROP SCHEMA {schema} CASCADE")
            store.pool().close()
            store.pool.cache_clear()


def wait_offer(api, rider):
    for _ in range(80):
        items = inbox(api, rider)
        if items:
            return items[0]["offer_id"]
        time.sleep(0.05)
    pytest.fail("No offer")


def test_contract(api):
    import app

    assert api.get("/docs").is_success
    assert api.get("/openapi.json").is_success
    actors = seed(api, 1)
    customer = actors["customers"][0]
    restaurant = actors["restaurants"][0]
    rider = actors["riders"][0]
    with ThreadPoolExecutor(12) as pool:
        keys = {
            res.raise_for_status().json()["id"]
            for res in pool.map(lambda _: create(api, actors, "same"), range(20))
        }
    (key,) = keys
    path = "/api/orders/" + key
    assert api.get(path).status_code == 401
    assert api.get(path, headers=headers(rider)).status_code == 403
    assert move(api, rider, 91).status_code == 422
    assert change(api, restaurant, key, "ACCEPTED").status_code == 409
    assert change(api, restaurant, key, "READY").status_code == 409
    assert change(api, customer, key, "ACCEPTED").status_code == 403
    assert (
        api.post(
            "/api/payments/webhook", **payment(key, stamp=int(time.time()) - 400)
        ).status_code
        == 401
    )
    forged = payment(key)
    forged["content"] += b" "
    assert api.post("/api/payments/webhook", **forged).status_code == 401
    assert api.post("/api/payments/webhook", **payment(key, 100)).status_code == 409
    assert api.post("/api/payments/webhook", **payment(key)).is_success
    assert api.post("/api/payments/webhook", **payment(key)).status_code == 409
    assert change(api, restaurant, key, "ACCEPTED").is_success
    assert change(api, customer, key, "CANCELLED").status_code == 409
    assert change(api, restaurant, key, "READY").is_success
    offer = wait_offer(api, rider)
    with ThreadPoolExecutor(12) as pool:
        results = list(
            pool.map(lambda _: claim(api, rider, offer).status_code, range(24))
        )
    assert results.count(200) == 1 and results.count(409) == 23
    assert change(api, rider, key, "DELIVERED").status_code == 409
    assert change(api, rider, key, "PICKED_UP").is_success
    for question, tool in [
        ("where is my order?", "get_order"),
        ("why is it late?", "explain_delay"),
    ]:
        result = (
            api.post(
                "/api/support/ask",
                headers=headers(customer),
                json=dict(question=question, order_id=key),
            )
            .raise_for_status()
            .json()
        )
        assert tool in result["tools"] and "PICKED_UP" in result["answer"]
        assert result["delay_reason"] == "in_transit"
    with api.stream("GET", path + "/track", headers=headers(customer)) as stream:
        lines = stream.iter_lines()

        def tracking():
            for line in lines:
                if line == "event: tracking":
                    return json.loads(next(lines)[6:])

        before = tracking()
        move(api, rider, 28.619).raise_for_status()
        after = tracking()
        assert after["location"]["lat"] == 28.619
        assert after["eta_seconds"] < before["eta_seconds"]
        assert change(api, rider, key, "DELIVERED").is_success
        assert tracking()["eta_seconds"] == 0
    assert change(api, rider, key, "DELIVERED").status_code == 409
    admin = dict(token=app.token("admin", "ops"))
    assert api.get(path, headers=headers(admin)).is_success
    assert api.get(path, headers=headers(dict(token="bad"))).status_code == 401


def test_timeout(api, monkeypatch):
    import dispatch
    from store import db

    assert dispatch.TTL == 30
    actors = seed(api, 3)
    near, far, offline = actors["riders"]
    move(api, far, 28.62).raise_for_status()
    with db(True) as conn:
        conn.execute("UPDATE riders SET seen=0 WHERE id=?", (offline["id"],))
    key = ready(api, actors, "timeout")
    first = wait_offer(api, near)
    with db() as conn:
        expires = conn.execute(
            "SELECT expires FROM offers WHERE id=?", (first,)
        ).fetchone()["expires"]
    assert 28 < expires - time.time() <= 30
    time.sleep(30)
    second = wait_offer(api, far)
    assert claim(api, near, first).status_code == 409
    assert not inbox(api, offline)
    assert claim(api, far, second).is_success
    assert change(api, actors["restaurants"][0], key, "CANCELLED").status_code == 409


def test_capacity_and_cancel(api):
    import app

    actors = seed(api, 1)
    rider = actors["riders"][0]
    for i in range(2):
        key = ready(api, actors, str(i))
        claim(api, rider, wait_offer(api, rider)).raise_for_status()
    third = ready(api, actors, "third")
    time.sleep(0.4)
    assert not inbox(api, rider)
    change(
        api, dict(token=app.token("admin", "ops")), key, "CANCELLED"
    ).raise_for_status()
    assert claim(api, rider, wait_offer(api, rider)).json()["id"] == third


@pytest.mark.parametrize("count", [200, 300])
def test_load(api, count):
    simulate(api, count)


def test_rate_limit(api, monkeypatch):
    import app

    monkeypatch.setattr(app, "LIMIT", 2)
    actors = seed(api, 1)
    rider = actors["riders"][0]
    for _ in range(2):
        move(api, rider, 28.61).raise_for_status()
    assert move(api, rider, 28.61).status_code == 429
    assert create(api, actors, "independent").is_success


def test_parallel_workers(api):
    import dispatch
    from store import db

    actors = seed(api, 8)
    key = ready(api, actors, "race")
    with ThreadPoolExecutor(8) as pool:
        list(pool.map(lambda _: dispatch.dispatch_one(), range(24)))
    with db() as conn:
        rows = conn.execute("SELECT * FROM offers WHERE order_id=?", (key,)).fetchall()
        assert len(rows) == 1
    rider = next(r for r in actors["riders"] if r["id"] == rows[0]["rider"])
    claim(api, rider, rows[0]["id"]).raise_for_status()
    with db() as conn:
        assert (
            conn.execute("SELECT sum(load) AS total FROM riders").fetchone()["total"]
            == 1
        )
        assert not conn.execute("SELECT * FROM jobs").fetchone()
