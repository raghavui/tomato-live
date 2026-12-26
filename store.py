import math
import os
import sqlite3
import time
from contextlib import contextmanager
from functools import lru_cache

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

POSTGRES = os.getenv("DATABASE_URL")

SCHEMA = """
CREATE TABLE IF NOT EXISTS riders(
 id TEXT PRIMARY KEY, capacity INTEGER, seen REAL DEFAULT 0,
 lat REAL, lng REAL, load INTEGER DEFAULT 0 CHECK(load BETWEEN 0 AND capacity)
);
CREATE VIRTUAL TABLE IF NOT EXISTS geo USING rtree(rid, south, north, west, east);
CREATE TABLE IF NOT EXISTS orders(
 id TEXT PRIMARY KEY, customer TEXT, restaurant TEXT, idem TEXT, payload TEXT,
 total INTEGER, lat REAL, lng REAL, dest_lat REAL, dest_lng REAL,
 status TEXT DEFAULT 'PLACED', paid INTEGER DEFAULT 0, rider TEXT REFERENCES riders(id),
 created REAL, changed REAL, UNIQUE(customer, idem)
);
CREATE TABLE IF NOT EXISTS payments(id TEXT PRIMARY KEY, order_id TEXT UNIQUE);
CREATE TABLE IF NOT EXISTS jobs(order_id TEXT PRIMARY KEY, due REAL);
CREATE INDEX IF NOT EXISTS schedule ON jobs(due);
CREATE TABLE IF NOT EXISTS offers(
 id TEXT PRIMARY KEY, order_id TEXT, rider TEXT, expires REAL, state TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS one_pending ON offers(order_id) WHERE state='pending';
CREATE INDEX IF NOT EXISTS inbox ON offers(rider,state,expires);
CREATE INDEX IF NOT EXISTS attempts ON offers(order_id,rider,expires);
CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY, order_id TEXT, status TEXT, at REAL);
CREATE INDEX IF NOT EXISTS history ON events(order_id,seq);
"""


@lru_cache
def pool():
    return ConnectionPool(
        POSTGRES,
        min_size=0,
        max_size=8,
        open=True,
        kwargs={"row_factory": dict_row, "prepare_threshold": None},
    )


class Postgres:
    def __init__(self, conn):
        self.conn = conn

    def execute(self, query, args=()):
        return self.conn.execute(query.replace("?", "%s"), args)


@contextmanager
def db(write=False):
    if POSTGRES:
        with pool().connection() as conn:
            if write:
                conn.execute("SELECT pg_advisory_xact_lock(423106)")
            yield Postgres(conn)
        return
    conn = sqlite3.connect(os.getenv("DATABASE", "tomato.sqlite"), timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        if write:
            conn.execute("BEGIN IMMEDIATE")
        yield conn
        conn.commit()
    finally:
        conn.close()


def initialize():
    if POSTGRES:
        schema = SCHEMA.replace("REAL", "DOUBLE PRECISION").replace(
            "total INTEGER", "total BIGINT"
        )
        schema = schema.replace("seq INTEGER PRIMARY KEY", "seq BIGSERIAL PRIMARY KEY")
        schema = schema.replace(
            "CREATE VIRTUAL TABLE IF NOT EXISTS geo USING rtree(rid, south, north, west, east);",
            "CREATE INDEX IF NOT EXISTS geo ON riders USING gist (point(lng,lat));",
        )
        with db(True) as conn:
            conn.execute(schema)
        return
    with db() as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript(SCHEMA)


def distance(lat, lng, other_lat, other_lng):
    a, b = map(math.radians, (lat, other_lat))
    h = (
        math.sin((a - b) / 2) ** 2
        + math.cos(a) * math.cos(b) * math.sin(math.radians(lng - other_lng) / 2) ** 2
    )
    return 12742 * math.asin(min(1, math.sqrt(h)))


def ping(conn, rider, lat, lng):
    if POSTGRES:
        return bool(
            conn.execute(
                "UPDATE riders SET lat=?,lng=?,seen=? WHERE id=?",
                (lat, lng, time.time(), rider),
            ).rowcount
        )
    row = conn.execute(
        "UPDATE riders SET lat=?,lng=?,seen=? WHERE id=? RETURNING rowid",
        (lat, lng, time.time(), rider),
    ).fetchone()
    if row:
        conn.execute(
            "INSERT OR REPLACE INTO geo VALUES(?,?,?,?,?)", (row[0], lat, lat, lng, lng)
        )
    return bool(row)


def record(conn, order, status, now):
    conn.execute(
        "INSERT INTO events(order_id,status,at) VALUES(?,?,?)", (order, status, now)
    )


def snapshot(conn, order):
    row = conn.execute(
        """SELECT o.id,o.customer,o.restaurant,o.status,o.total,o.paid,
        o.rider AS rider_id,o.created,o.changed,o.lat,o.lng,o.dest_lat,o.dest_lng,
        r.lat AS rider_lat,r.lng AS rider_lng,r.seen
        FROM orders o LEFT JOIN riders r ON o.rider=r.id WHERE o.id=?""",
        (order,),
    ).fetchone()
    if not row:
        return None
    data = dict(row)
    data["paid"] = bool(data["paid"])
    data["eta_seconds"] = None
    data["location"] = None
    if data["status"] == "DELIVERED":
        data["eta_seconds"] = 0
    elif data["rider_id"]:
        data["online"] = data["seen"] > time.time() - 60
        data["location"] = dict(
            lat=data["rider_lat"], lng=data["rider_lng"], at=data["seen"]
        )
        if data["online"] and data["status"] != "CANCELLED":
            start = data["rider_lat"], data["rider_lng"]
            dest = data["dest_lat"], data["dest_lng"]
            extra = 0
            if data["status"] == "READY":
                pickup = data["lat"], data["lng"]
                extra = distance(*start, *pickup) * 180 + 90
                start = pickup
            data["eta_seconds"] = round(extra + distance(*start, *dest) * 180)
    return data
