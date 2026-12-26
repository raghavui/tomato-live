import logging
import math
import threading
import time
from uuid import uuid4

from store import POSTGRES, db, distance, record

RADIUS = 5
TTL = 30
running = threading.Lock()


def nearest(conn, order, now):
    lat, lng = order["lat"], order["lng"]
    delta = RADIUS / 110
    width = min(180, delta / max(0.00001, math.cos(math.radians(abs(lat) + delta))))
    if abs(lng) + width >= 180:
        width = 360
    region = (
        "riders r WHERE point(r.lng,r.lat) <@ box(point(?,?),point(?,?))"
        if POSTGRES
        else "geo g CROSS JOIN riders r ON r.rowid=g.rid "
        "WHERE g.north>=? AND g.south<=? AND g.east>=? AND g.west<=?"
    )
    bounds = (
        (lng - width, lat - delta, lng + width, lat + delta)
        if POSTGRES
        else (lat - delta, lat + delta, lng - width, lng + width)
    )
    candidates = conn.execute(
        f"""
        SELECT r.id,r.lat,r.lng FROM {region}
          AND r.seen>? AND r.load<r.capacity
          AND NOT EXISTS (SELECT 1 FROM offers f WHERE f.rider=r.id
              AND f.state='pending' AND f.expires>?)
          AND NOT EXISTS (SELECT 1 FROM offers f WHERE f.order_id=? AND f.rider=r.id
              AND f.expires>?)
    """,
        (
            *bounds,
            now - 60,
            now,
            order["id"],
            now - 60,
        ),
    )
    choices = [(distance(lat, lng, r["lat"], r["lng"]), r["id"]) for r in candidates]
    km, rider = min(choices, default=(math.inf, None))
    return rider if km <= RADIUS else None


def dispatch_one():
    with db() as conn:
        if not conn.execute(
            "SELECT 1 FROM jobs WHERE due<=? LIMIT 1", (time.time(),)
        ).fetchone():
            return False
    with db(True) as conn:
        now = time.time()
        order = conn.execute(
            """SELECT o.* FROM jobs j JOIN orders o ON o.id=j.order_id
            WHERE j.due<=? ORDER BY j.due LIMIT 1""",
            (now,),
        ).fetchone()
        if not order:
            return False
        key = order["id"]
        conn.execute(
            "UPDATE offers SET state='expired' WHERE order_id=? AND state='pending'",
            (key,),
        )
        rider = nearest(conn, order, now)
        due = now + (TTL if rider else 1)
        if rider:
            conn.execute(
                "INSERT INTO offers VALUES(?,?,?,?,'pending')",
                (str(uuid4()), key, rider, due),
            )
        conn.execute("UPDATE jobs SET due=? WHERE order_id=?", (due, key))
        return True


def run_until_idle():
    if not running.acquire(blocking=False):
        return
    try:
        drain()
    finally:
        running.release()


def drain():
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        if dispatch_one():
            continue
        with db() as conn:
            if not conn.execute("SELECT 1 FROM jobs LIMIT 1").fetchone():
                return
        time.sleep(0.5)


def worker(stop):
    while not stop.is_set():
        try:
            if not dispatch_one():
                stop.wait(0.1)
        except Exception:
            logging.exception("Dispatch failed")
            stop.wait(1)


def accept(conn, rider, offer):
    now = time.time()
    row = conn.execute(
        """SELECT order_id FROM offers WHERE id=? AND rider=?
        AND state='pending' AND expires>?""",
        (offer, rider, now),
    ).fetchone()
    if not row:
        return None
    order = row["order_id"]
    if not conn.execute(
        """UPDATE riders SET load=load+1 WHERE id=? AND load<capacity
        AND seen>?""",
        (rider, now - 60),
    ).rowcount:
        return None
    if not conn.execute(
        """UPDATE orders SET rider=?,changed=? WHERE id=? AND rider IS NULL
        AND status='READY'""",
        (rider, now, order),
    ).rowcount:
        raise RuntimeError("Inconsistent dispatch queue")
    conn.execute("UPDATE offers SET state='accepted' WHERE id=?", (offer,))
    conn.execute("DELETE FROM jobs WHERE order_id=?", (order,))
    record(conn, order, "READY", now)
    return order
