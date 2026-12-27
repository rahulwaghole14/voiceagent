import json
from datetime import datetime, timezone
from pathlib import Path

import aiosqlite

DB = Path(__file__).with_name("calls.db")


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


async def setup():
    async with aiosqlite.connect(DB) as db:
        await db.execute("""CREATE TABLE IF NOT EXISTS calls (
            id INTEGER PRIMARY KEY, started_at TEXT NOT NULL, ended_at TEXT,
            transcript_json TEXT NOT NULL DEFAULT '[]', avg_latency_ms REAL,
            notes TEXT NOT NULL DEFAULT '')""")
        await db.execute("UPDATE calls SET ended_at=? WHERE ended_at IS NULL", (now(),))
        await db.commit()


async def begin():
    async with aiosqlite.connect(DB) as db:
        cur = await db.execute("INSERT INTO calls(started_at) VALUES (?)", (now(),))
        await db.commit()
        return cur.lastrowid


async def save(call_id, events, ended=False):
    times = [e["ms"] for e in events if e["type"] == "metric"]
    avg = round(sum(times) / len(times), 1) if times else None
    async with aiosqlite.connect(DB) as db:
        await db.execute("""UPDATE calls SET transcript_json=?, avg_latency_ms=?,
                         ended_at=? WHERE id=?""",
                         (json.dumps(events), avg, now() if ended else None, call_id))
        await db.commit()


async def notes(call_id, value):
    async with aiosqlite.connect(DB) as db:
        cur = await db.execute("UPDATE calls SET notes=? WHERE id=?", (value, call_id))
        await db.commit()
        return bool(cur.rowcount)


async def history(before, call_id=None):
    async with aiosqlite.connect(DB) as db:
        db.row_factory = aiosqlite.Row
        if call_id is None:
            cur = await db.execute("""SELECT id, started_at, ended_at, avg_latency_ms, notes
                FROM calls WHERE id < ? ORDER BY id DESC LIMIT 25""", (before,))
        else:
            cur = await db.execute("SELECT * FROM calls WHERE id=?", (call_id,))
        return [dict(row) for row in await cur.fetchall()]
