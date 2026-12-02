"""A realistic API request for the benchmark: an order-pricing endpoint over HTTP/1.1.

One request: read an HTTP POST with a JSON order of 12 items, look the products up in SQLite, price the lines
(tax, discount, shipping, a small risk score), wait for a simulated upstream service, and reply with JSON and an ETag.
That mixes pure-Python CPU work, a C extension (sqlite3, json, hashlib) and waiting on I/O, as typical API servers do.

`handle` is the asyncio handler; `handle_threaded` runs the CPU part in the default executor (for the threads model).
"""

import asyncio
import hashlib
import json
import os
import random
import sqlite3
import tempfile
import threading
from pathlib import Path

DB_PATH = Path(os.environ.get('SPA_MC_API_DB', Path(tempfile.gettempdir()) / 'spa-mc-bench-api.db'))
PRODUCTS = 20_000
ITEMS_PER_ORDER = 12
UPSTREAM_WAIT = 0.005
CATEGORIES = ('books', 'food', 'tools', 'toys', 'garden', 'audio', 'office', 'sport')
TAX = {'books': 0.05, 'food': 0.09, 'tools': 0.21, 'toys': 0.21, 'garden': 0.21, 'audio': 0.21, 'office': 0.21}
COUPONS = {'SPRING10': 0.10, 'VIP15': 0.15}


def ensure_database() -> None:
    """Create the product table once (the harness calls this before starting any server)."""
    if DB_PATH.exists():
        return
    rng = random.Random(42)
    tmp = DB_PATH.with_suffix('.tmp')
    tmp.unlink(missing_ok=True)
    db = sqlite3.connect(tmp)
    db.execute('create table products (sku integer primary key, name text, price real, weight real, category text)')
    db.executemany(
        'insert into products values (?, ?, ?, ?, ?)',
        (
            (
                sku,
                f'product-{sku:05d}',
                round(rng.uniform(1, 400), 2),
                round(rng.uniform(0.05, 12), 3),
                rng.choice(CATEGORIES),
            )
            for sku in range(PRODUCTS)
        ),
    )
    db.commit()
    db.close()
    tmp.replace(DB_PATH)


def request_body(seed: int) -> bytes:
    rng = random.Random(seed)
    order = {
        'customer': rng.randrange(1_000_000),
        'currency': 'EUR',
        'coupon': rng.choice(['SPRING10', 'VIP15', None, None]),
        'items': [{'sku': rng.randrange(PRODUCTS), 'qty': rng.randint(1, 5)} for _ in range(ITEMS_PER_ORDER)],
        'address': {'country': 'RO', 'city': 'Cluj-Napoca', 'zip': '400000'},
    }
    return json.dumps(order).encode()


def http_request(seed: int) -> bytes:
    body = request_body(seed)
    head = f'POST /price HTTP/1.1\r\nHost: bench\r\nContent-Type: application/json\r\nContent-Length: {len(body)}\r\n'
    return (head + 'Connection: close\r\n\r\n').encode() + body


_local = threading.local()


def _db() -> sqlite3.Connection:
    # One read-only connection per thread: per worker in spa-mc and pre-fork, per pool thread with threads.
    db = getattr(_local, 'db', None)
    if db is None:
        db = _local.db = sqlite3.connect(f'file:{DB_PATH}?mode=ro', uri=True, check_same_thread=False)
    return db


def price(body: bytes) -> bytes:
    """The CPU part of a request: parse, query, compute, serialise."""
    order = json.loads(body)
    items = order['items']
    skus = [item['sku'] for item in items]
    rows = (
        _db()
        .execute(
            f'select sku, name, price, weight, category from products where sku in ({",".join("?" * len(skus))})', skus
        )
        .fetchall()
    )
    products = {row[0]: row for row in rows}
    discount = COUPONS.get(order.get('coupon') or '', 0.0)
    lines, subtotal, tax_total, weight = [], 0.0, 0.0, 0.0
    for item in items:
        sku, name, unit, unit_weight, category = products[item['sku']]
        qty = item['qty']
        net = round(unit * qty * (1 - discount), 2)
        tax = round(net * TAX.get(category, 0.0), 2)
        subtotal += net
        tax_total += tax
        weight += unit_weight * qty
        lines.append({'sku': sku, 'name': name, 'qty': qty, 'unit': unit, 'net': net, 'tax': tax, 'category': category})
    shipping = 0.0 if subtotal > 150 else round(4.99 + 0.8 * weight, 2)
    # A small fraud/risk model: pure-Python arithmetic over the order, as business rules tend to be.
    risk = 0.0
    for round_ in range(60):
        for line in lines:
            risk = (risk * 31 + line['sku'] * (round_ + 1) + int(line['net'] * 100)) % 1_000_003
    response = {
        'customer': order['customer'],
        'currency': order['currency'],
        'lines': lines,
        'subtotal': round(subtotal, 2),
        'tax': round(tax_total, 2),
        'shipping': shipping,
        'total': round(subtotal + tax_total + shipping, 2),
        'risk': risk / 1_000_003,
    }
    return json.dumps(response).encode()


async def _read_request(reader: asyncio.StreamReader) -> bytes:
    head = await reader.readuntil(b'\r\n\r\n')
    length = 0
    for line in head.split(b'\r\n')[1:]:
        name, _, value = line.partition(b':')
        if name.strip().lower() == b'content-length':
            length = int(value)
    return await reader.readexactly(length)


def _http_response(body: bytes) -> bytes:
    etag = hashlib.sha256(body).hexdigest()[:16]
    head = (
        f'HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {len(body)}\r\n'
        f'ETag: "{etag}"\r\nConnection: close\r\n\r\n'
    )
    return head.encode() + body


async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    body = await _read_request(reader)
    await asyncio.sleep(UPSTREAM_WAIT)  # e.g. a payment or inventory service
    writer.write(_http_response(price(body)))
    await writer.drain()
    writer.close()


async def handle_threaded(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    body = await _read_request(reader)
    await asyncio.sleep(UPSTREAM_WAIT)
    writer.write(_http_response(await asyncio.to_thread(price, body)))
    await writer.drain()
    writer.close()
