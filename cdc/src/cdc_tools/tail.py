"""Print change events as they happen, one line each, showing only what changed."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from cdc_tools.events import ChangeEvent

OP_LABEL = {"c": "INSERT", "u": "UPDATE", "d": "DELETE", "r": "SNAPSHOT", "tombstone": "TOMBSTONE"}
SKIP_IN_DIFF = {"updated_at"}


def _short(v: Any) -> str:
    s = str(v)
    return s if len(s) <= 32 else s[:29] + "..."


def describe(e: ChangeEvent) -> str:
    key = ",".join(f"{k}={v}" for k, v in (e.key or {}).items())
    head = f"{e.table:<18} {OP_LABEL[e.op]:<9} {key:<22} p{e.partition}@{e.offset:<6}"
    if e.value is None:
        return f"{head} (value=null: lets a compacted topic forget this key)"
    v = e.value
    before, after = v.get("before"), v.get("after")
    lsn = v["source"].get("lsn")
    lag_ms = v["ts_ms"] - v["source"]["ts_ms"]
    tail = f"  [lsn={lsn} tx={v['source'].get('txId')} capture_lag={lag_ms}ms]"
    if e.op == "u" and before and after:
        changes = [
            f"{k}: {_short(before.get(k))} -> {_short(after[k])}"
            for k in after
            if k not in SKIP_IN_DIFF and before.get(k) != after[k]
        ]
        body = "; ".join(changes) or "(no visible change)"
    elif e.op == "d" and before:
        body = "was " + ", ".join(f"{k}={_short(x)}" for k, x in list(before.items())[:4]) + ", ..."
    else:
        row = after or {}
        body = ", ".join(f"{k}={_short(x)}" for k, x in list(row.items())[1:5]) + ", ..."
    return f"{head} {body}{tail}"


def run_tail(
    reader: Any,
    topics_regex: str,
    from_beginning: bool,
    limit: int | None,
    out: Callable[[str], None] = print,
) -> int:
    c = reader.consumer(from_beginning=from_beginning)
    c.subscribe([topics_regex])
    seen = 0
    try:
        while limit is None or seen < limit:
            msg = c.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                out(f"error: {msg.error()}")
                continue
            e = reader.decode(msg)
            stamp = datetime.now(UTC).strftime("%H:%M:%S")
            out(f"{stamp} {describe(e)}")
            seen += 1
    except KeyboardInterrupt:
        pass
    finally:
        c.close()
    return seen
