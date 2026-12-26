import asyncio
import hashlib
import hmac
import json
import os
import secrets
import sqlite3
import threading
import time
from contextlib import asynccontextmanager
from typing import Annotated, Literal
from uuid import uuid4

import jwt
import psycopg
from fastapi import BackgroundTasks, Depends, FastAPI, Header, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, ConfigDict, Field
from starlette.exceptions import HTTPException

import dispatch
from store import POSTGRES, db, initialize, ping, record, snapshot

SERVERLESS = bool(os.getenv("VERCEL"))
if SERVERLESS and not (
    POSTGRES and os.getenv("JWT_SECRET") and os.getenv("WEBHOOK_SECRET")
):
    raise RuntimeError("Vercel requires DATABASE_URL, JWT_SECRET and WEBHOOK_SECRET")

SECRET = os.getenv("JWT_SECRET") or secrets.token_hex(32)
WEBHOOK = os.getenv("WEBHOOK_SECRET") or secrets.token_hex(32)
EVAL = os.getenv("ENABLE_EVAL") == "1"
LIMIT = int(os.getenv("REQUESTS_PER_MINUTE", "6000"))
windows = {}
lock = threading.Lock()


def throttle(subject):
    minute = int(time.monotonic() // 60)
    with lock:
        if windows.get("minute") != minute:
            windows.clear()
            windows["minute"] = minute
        count = windows.get(subject, 0)
        if count >= LIMIT:
            fail(429, "Rate limit exceeded")
        windows[subject] = count + 1


@asynccontextmanager
async def lifespan(app):
    initialize()
    if SERVERLESS:
        yield
        return
    stop = threading.Event()
    worker = threading.Thread(target=dispatch.worker, args=(stop,), daemon=True)
    worker.start()
    yield
    stop.set()
    worker.join()


app = FastAPI(title="Tomato Live", lifespan=lifespan)


@app.get("/internal/dispatch", include_in_schema=False)
def recover(request: Request, background: BackgroundTasks):
    secret = os.getenv("CRON_SECRET")
    if not secret or not hmac.compare_digest(
        request.headers.get("authorization", ""), "Bearer " + secret
    ):
        fail(401, "Invalid worker credentials")
    background.add_task(dispatch.run_until_idle)
    return {"ok": True}


def fail(code, message):
    raise HTTPException(code, message)


@app.exception_handler(HTTPException)
async def errors(request, exc):
    return JSONResponse(
        {"error": {"code": exc.status_code, "message": exc.detail}}, exc.status_code
    )


@app.exception_handler(RequestValidationError)
async def validation(request, exc):
    first = exc.errors()[0]
    return JSONResponse(
        {"error": {"code": 422, "message": f"{first['loc']}: {first['msg']}"}}, 422
    )


@app.exception_handler(sqlite3.Error)
@app.exception_handler(psycopg.Error)
async def unavailable(request, exc):
    return JSONResponse(
        {"error": {"code": 503, "message": "Database unavailable"}}, 503
    )


def token(role, key):
    return jwt.encode(
        dict(sub=key, role=role, exp=int(time.time()) + 86400),
        SECRET,
        algorithm="HS256",
    )


def actor(
    auth: HTTPAuthorizationCredentials | None = Depends(HTTPBearer(auto_error=False)),
):
    if auth:
        try:
            claims = jwt.decode(
                auth.credentials,
                SECRET,
                algorithms=["HS256"],
                options={"require": ["sub", "role", "exp"]},
            )
            if claims["role"] in ("customer", "restaurant", "rider", "admin"):
                throttle((claims["role"], claims["sub"]))
                return claims["role"], claims["sub"]
        except jwt.InvalidTokenError:
            pass
    fail(401, "Invalid bearer token")


User = Annotated[tuple, Depends(actor)]


class Input(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False)


class Point(Input):
    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)


class Actors(Input):
    riders: int = Field(ge=0, le=1000)
    customers: int = Field(ge=0, le=1000)
    restaurants: int = Field(ge=0, le=1000)
    near: Point
    rider_capacity: int = Field(default=2, ge=1, le=100)


@app.get("/health")
def health():
    with db() as conn:
        conn.execute("SELECT 1 FROM jobs LIMIT 1")
    return {"ok": True}


@app.post("/api/eval/actors")
def actors(body: Actors, request: Request):
    if not EVAL:
        fail(404, "Disabled")
    throttle(("eval", request.client.host))
    result = {}
    with db(True) as conn:
        for role in ("rider", "restaurant", "customer"):
            group = role + "s"
            result[group] = []
            for _ in range(getattr(body, group)):
                key = str(uuid4())
                entry = dict(id=key, token=token(role, key))
                if role == "rider":
                    entry["capacity"] = body.rider_capacity
                    conn.execute(
                        "INSERT INTO riders(id,capacity) VALUES(?,?)",
                        (key, body.rider_capacity),
                    )
                    ping(conn, key, body.near.lat, body.near.lng)
                result[group].append(entry)
    return result


Text = Annotated[str, Field(min_length=1, max_length=128)]
Amount = Annotated[int, Field(gt=0, le=10**12)]


class Order(Input):
    restaurant_id: Text
    pickup: Point
    dropoff: Point
    total: Amount


def authorized(conn, key, user):
    data = snapshot(conn, key)
    if not data:
        fail(404, "Order not found")
    role, subject = user
    if role != "admin" and data.get("rider_id" if role == "rider" else role) != subject:
        fail(403, "Access denied")
    return data


@app.post("/api/orders")
def create(
    body: Order, user: User, idem: Annotated[Text, Header(alias="Idempotency-Key")]
):
    role, customer = user
    if role != "customer":
        fail(403, "Customer required")
    payload = body.model_dump_json()
    with db(not POSTGRES) as conn:
        if POSTGRES:
            conn.execute(
                "SELECT pg_advisory_xact_lock(hashtext(?),hashtext(?))",
                (customer, idem),
            )
        row = conn.execute(
            "SELECT id,payload FROM orders WHERE customer=? AND idem=?",
            (customer, idem),
        ).fetchone()
        if row:
            if row["payload"] != payload:
                fail(409, "Idempotency key already used")
            return snapshot(conn, row["id"])
        key, now = str(uuid4()), time.time()
        conn.execute(
            """INSERT INTO orders(id,customer,restaurant,idem,payload,total,lat,lng,
            dest_lat,dest_lng,created,changed) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                key,
                customer,
                body.restaurant_id,
                idem,
                payload,
                body.total,
                body.pickup.lat,
                body.pickup.lng,
                body.dropoff.lat,
                body.dropoff.lng,
                now,
                now,
            ),
        )
        record(conn, key, "PLACED", now)
        return snapshot(conn, key)


class Status(Input):
    status: Literal["ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"]


TRANSITIONS = {
    "ACCEPTED": ("PLACED", "restaurant"),
    "READY": ("ACCEPTED", "restaurant"),
    "PICKED_UP": ("READY", "rider"),
    "DELIVERED": ("PICKED_UP", "rider"),
}


@app.post("/api/orders/{id}/status")
def status(id: str, body: Status, user: User, background: BackgroundTasks):
    role = user[0]
    with db(True) as conn:
        if POSTGRES:
            conn.execute("SELECT id FROM orders WHERE id=? FOR UPDATE", (id,))
        data = authorized(conn, id, user)
        old, new = data["status"], body.status
        if new == "CANCELLED":
            allowed = {
                "customer": ["PLACED"],
                "restaurant": ["PLACED", "ACCEPTED"],
                "admin": ["PLACED", "ACCEPTED", "READY"],
            }
            if old not in allowed.get(role, []):
                fail(409, "Cancellation denied")
            conn.execute("DELETE FROM jobs WHERE order_id=?", (id,))
            conn.execute(
                "UPDATE offers SET state='cancelled' WHERE order_id=? AND state='pending'",
                (id,),
            )
        else:
            required, owner = TRANSITIONS[new]
            if role not in (owner, "admin"):
                fail(403, "Role denied")
            if (
                old != required
                or not data["paid"]
                or (owner == "rider" and not data["rider_id"])
            ):
                fail(409, "Invalid transition")
        now = time.time()
        conn.execute("UPDATE orders SET status=?,changed=? WHERE id=?", (new, now, id))
        record(conn, id, new, now)
        if new == "READY":
            conn.execute("INSERT INTO jobs VALUES(?,?)", (id, now))
            if SERVERLESS:
                background.add_task(dispatch.run_until_idle)
        if new in ("DELIVERED", "CANCELLED") and data["rider_id"]:
            conn.execute(
                "UPDATE riders SET load=load-1 WHERE id=?", (data["rider_id"],)
            )
        return snapshot(conn, id)


def check_rider(user, key):
    if user != ("rider", key) and user[0] != "admin":
        fail(403, "Access denied")


@app.post("/api/riders/{id}/location")
def location(id: str, body: Point, user: User):
    check_rider(user, id)
    with db(not POSTGRES) as conn:
        if not ping(conn, id, body.lat, body.lng):
            fail(404, "Rider not found")
    return {"ok": True}


@app.get("/api/riders/{id}/offers")
def offers(id: str, user: User):
    check_rider(user, id)
    with db() as conn:
        rows = conn.execute(
            """SELECT id AS offer_id,order_id FROM offers
            WHERE rider=? AND state='pending' AND expires>?""",
            (id, time.time()),
        )
        return {"offers": [dict(row) for row in rows]}


@app.post("/api/riders/{id}/offers/{offerId}/accept")
def accept(id: str, offerId: str, user: User):
    check_rider(user, id)
    with db(True) as conn:
        key = dispatch.accept(conn, id, offerId)
        if not key:
            fail(409, "Offer unavailable")
        return snapshot(conn, key)


@app.get("/api/orders/{id}")
def get_order(id: str, user: User):
    with db() as conn:
        return authorized(conn, id, user)


class PaymentData(Input):
    order_id: Text
    amount: Amount


class Payment(Input):
    id: Text
    type: Literal["payment.succeeded"]
    data: PaymentData


@app.post(
    "/api/payments/webhook",
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {"application/json": {"schema": Payment.model_json_schema()}},
        }
    },
)
async def webhook(
    request: Request, signature: Annotated[str, Header(alias="X-Signature")]
):
    throttle(("webhook", request.client.host))
    raw = await request.body()
    try:
        timestamp, digest = signature.split(",")
        if not timestamp.startswith("t=") or not digest.startswith("v1="):
            raise ValueError
        stamp = timestamp[2:]
        if (
            not stamp.isascii()
            or not stamp.isdecimal()
            or abs(time.time() - int(stamp)) > 300
        ):
            raise ValueError
        expected = hmac.new(
            WEBHOOK.encode(), stamp.encode() + b"." + raw, hashlib.sha256
        ).hexdigest()
        if not hmac.compare_digest(expected, digest[3:]):
            raise ValueError
    except ValueError:
        fail(401, "Invalid signature")
    try:
        body = Payment.model_validate_json(raw)
    except ValueError:
        fail(422, "Invalid payment")
    return await asyncio.to_thread(pay, body)


def pay(body):
    key = body.data.order_id
    with db(not POSTGRES) as conn:
        row = conn.execute(
            "SELECT total,paid,status FROM orders WHERE id=?"
            + (" FOR UPDATE" if POSTGRES else ""),
            (key,),
        ).fetchone()
        if not row:
            fail(404, "Order not found")
        if row["paid"] or row["status"] != "PLACED" or row["total"] != body.data.amount:
            fail(409, "Payment rejected")
        if not conn.execute(
            "INSERT INTO payments VALUES(?,?) ON CONFLICT DO NOTHING", (body.id, key)
        ).rowcount:
            fail(409, "Duplicate event")
        conn.execute("UPDATE orders SET paid=1 WHERE id=?", (key,))
        return {"ok": True}


def changes(key, cursor):
    with db() as conn:
        conn.execute(
            "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ" if POSTGRES else "BEGIN"
        )
        data = snapshot(conn, key)
        events = conn.execute(
            "SELECT seq,status,at FROM events WHERE order_id=? AND seq>? ORDER BY seq",
            (key, cursor),
        ).fetchall()
        return data, events


@app.get(
    "/api/orders/{id}/track", responses={200: {"content": {"text/event-stream": {}}}}
)
def track(id: str, user: User, last_event_id: Annotated[int, Header(ge=0)] = 0):
    get_order(id, user)

    async def stream():
        cursor = last_event_id
        previous = None
        while True:
            data, events = await asyncio.to_thread(changes, id, cursor)
            for event in events:
                cursor = event["seq"]
                yield f"id: {cursor}\nevent: status\ndata: {json.dumps(dict(event))}\n\n"
            if previous != data:
                yield f"event: tracking\ndata: {json.dumps(data)}\n\n"
                previous = data
            if data["status"] in ("CANCELLED", "DELIVERED"):
                break
            await asyncio.sleep(0.5)

    return StreamingResponse(
        stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


class Question(Input):
    order_id: Text
    question: str = Field(min_length=1, max_length=500)


def classify(data):
    state = data["status"]
    if state == "PLACED":
        return "awaiting_restaurant" if data["paid"] else "awaiting_payment"
    if state == "ACCEPTED":
        return "preparing"
    if state == "READY" and not data["rider_id"]:
        return "awaiting_dispatch"
    if state in ("READY", "PICKED_UP"):
        if not data["online"]:
            return "rider_offline"
        return "awaiting_pickup" if state == "READY" else "in_transit"
    return None


@app.post("/api/support/ask")
def support(body: Question, user: User):
    from support import select_tools

    tools = select_tools(body.question)
    data = get_order(body.order_id, user)
    reason = classify(data)
    answer = f"Order status is {data['status']}."
    if data["eta_seconds"] is not None:
        answer += f" Estimated time to delivery is {data['eta_seconds']} seconds."
    if data.get("online"):
        answer += f" Last rider position was {data['rider_lat']}, {data['rider_lng']}."
    if "explain_delay" in tools:
        answer += (
            f" Current stage is {reason.replace('_', ' ')}."
            if reason
            else " This order is closed."
        )
        if reason:
            elapsed = round(time.time() - data["changed"])
            answer += f" Time since the last order change is {elapsed} seconds."
            answer += " The records do not establish a cause for lateness."
    return dict(answer=answer, delay_reason=reason, tools=tools, order=data)
