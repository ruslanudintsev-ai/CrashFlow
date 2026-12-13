"""A simulated external service with its own durable storage.

The simulator exists to make two things observable that a real third-party API
would hide:

1. **Whether an effect was applied twice.** Every applied effect is a row in
   ``effects`` and the ledger balance is derived from it, so a double charge
   shows up as a non-zero ledger drift in :meth:`ExternalService.audit`.
2. **What happens when the crash lands between "effect applied" and "worker
   stored the result".** Fault rules can make the service kill the *calling*
   process after committing, which is the exact window that breaks naive
   at-least-once implementations.

What the simulator guarantees (and what a real receiver must also guarantee for
CrashFlow's guarantees to hold)
------------------------------------------------------------------------------
* The effect and its idempotency key are committed in **one** transaction.
* A repeated call with a known key returns the **stored** result and does not
  re-apply the effect.
* A call carrying a fencing token lower than the highest already seen for that
  key is rejected with :class:`StaleFencingToken`.

``effects`` is deliberately an append-only log with **no** uniqueness constraint
on the key: idempotency is enforced by the ``operations`` primary key, so a
double application must remain *possible to observe* rather than structurally
impossible. That is what makes ``audit()['duplicate_effects']`` a real check
instead of a tautology.

CrashFlow does not and cannot claim exactly-once against an arbitrary service.
See ``docs/LIMITATIONS.md``.
"""

from __future__ import annotations

import json
import os
import random
import sqlite3
import time
from collections.abc import Iterable
from typing import Any, Protocol

from crashflow.db import Database
from crashflow.errors import ExternalUnavailable, StaleFencingToken

FAULT_MODES = frozenset(
    {
        "unavailable_before_apply",  # refuse before touching state
        "crash_before_apply",  # kill the caller before touching state
        "error_after_apply",  # commit, then lose the response
        "crash_after_apply",  # commit, then kill the caller
    }
)

_SCHEMA = (
    """
    CREATE TABLE IF NOT EXISTS operations (
        idempotency_key TEXT PRIMARY KEY,
        operation       TEXT NOT NULL,
        params          TEXT NOT NULL,
        result          TEXT NOT NULL,
        fencing_token   INTEGER NOT NULL,
        applied_at      INTEGER NOT NULL,
        duplicates      INTEGER NOT NULL DEFAULT 0
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS effects (
        id              INTEGER PRIMARY KEY AUTOINCREMENT,
        idempotency_key TEXT NOT NULL,
        operation       TEXT NOT NULL,
        account         TEXT,
        amount          INTEGER NOT NULL,
        applied_at      INTEGER NOT NULL
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_effects_key ON effects(idempotency_key)",
    """
    CREATE TABLE IF NOT EXISTS ledgers (
        account TEXT PRIMARY KEY,
        balance INTEGER NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS calls (
        seq             INTEGER PRIMARY KEY AUTOINCREMENT,
        ts              INTEGER NOT NULL,
        idempotency_key TEXT NOT NULL,
        operation       TEXT NOT NULL,
        fencing_token   INTEGER NOT NULL,
        outcome         TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fault_rules (
        operation   TEXT NOT NULL,
        mode        TEXT NOT NULL,
        remaining   INTEGER,
        probability REAL NOT NULL DEFAULT 1.0,
        PRIMARY KEY (operation, mode)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_calls_outcome ON calls(outcome)",
)


def _now_ms() -> int:
    return int(time.time() * 1000)


class ExternalClient(Protocol):
    """What a handler talks to; implemented in-process and over HTTP."""

    def call(
        self,
        *,
        idempotency_key: str,
        fencing_token: int,
        operation: str,
        params: dict | None = None,
    ) -> dict: ...


class ExternalService:
    """Durable, idempotent, fencing-aware stand-in for a payment/credit API."""

    def __init__(
        self,
        path: str | os.PathLike[str],
        *,
        durability: str = "full",
        busy_timeout_ms: int = 30_000,
        rng: random.Random | None = None,
    ) -> None:
        self.path = str(path)
        self.db = Database(self.path, durability=durability, busy_timeout_ms=busy_timeout_ms)
        self._rng = rng or random.Random()
        self._initialize()

    def _initialize(self) -> None:
        parent = os.path.dirname(self.path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        self.db.set_journal_mode("WAL")
        self.db.write(lambda conn: [conn.execute(stmt) for stmt in _SCHEMA])

    # ------------------------------------------------------------------ faults

    def set_fault(
        self,
        operation: str,
        mode: str,
        *,
        remaining: int | None = None,
        probability: float = 1.0,
    ) -> None:
        """Arm a fault for ``operation``.

        Rules are keyed by ``(operation, mode)``, so several different failure
        modes can be armed for the same operation at once; each is rolled
        independently and the first one that fires wins.
        """
        if mode not in FAULT_MODES:
            raise ValueError(f"unknown fault mode {mode!r}; expected one of {sorted(FAULT_MODES)}")
        if not 0.0 < probability <= 1.0:
            raise ValueError("probability must be within (0, 1]")
        self.db.execute(
            "INSERT INTO fault_rules(operation, mode, remaining, probability)"
            " VALUES (?, ?, ?, ?)"
            " ON CONFLICT(operation, mode) DO UPDATE SET remaining = excluded.remaining,"
            " probability = excluded.probability",
            (operation, mode, remaining, probability),
        )

    def clear_faults(self) -> None:
        self.db.execute("DELETE FROM fault_rules")

    def _consume_fault(self, operation: str) -> str | None:
        def body(conn: sqlite3.Connection) -> str | None:
            rows = conn.execute(
                "SELECT mode, remaining, probability FROM fault_rules"
                " WHERE operation = ? ORDER BY mode",
                (operation,),
            ).fetchall()
            for row in rows:
                if self._rng.random() > row["probability"]:
                    continue
                remaining = row["remaining"]
                if remaining is not None and remaining <= 0:
                    conn.execute(
                        "DELETE FROM fault_rules WHERE operation = ? AND mode = ?",
                        (operation, row["mode"]),
                    )
                    continue
                if remaining is None:
                    return row["mode"]
                if remaining == 1:
                    conn.execute(
                        "DELETE FROM fault_rules WHERE operation = ? AND mode = ?",
                        (operation, row["mode"]),
                    )
                else:
                    conn.execute(
                        "UPDATE fault_rules SET remaining = remaining - 1"
                        " WHERE operation = ? AND mode = ?",
                        (operation, row["mode"]),
                    )
                return row["mode"]
            return None

        return self.db.write(body)

    # ------------------------------------------------------------------- apply

    def apply(
        self,
        *,
        idempotency_key: str,
        fencing_token: int,
        operation: str,
        params: dict | None = None,
    ) -> dict:
        """Apply an operation exactly once per idempotency key.

        Raises
        ------
        ExternalUnavailable
            The service refused the call; no effect was applied.
        StaleFencingToken
            A newer lease already spoke for this key.
        """
        params = dict(params or {})
        fault = self._consume_fault(operation)

        if fault == "crash_before_apply":
            self._record_call(idempotency_key, operation, fencing_token, "crashed_before_apply")
            os._exit(137)
        if fault == "unavailable_before_apply":
            self._record_call(idempotency_key, operation, fencing_token, "unavailable")
            raise ExternalUnavailable(f"external service unavailable for {operation!r}")

        def body(conn: sqlite3.Connection) -> tuple[str, int, Any]:
            row = conn.execute(
                "SELECT result, fencing_token FROM operations WHERE idempotency_key = ?",
                (idempotency_key,),
            ).fetchone()
            if row is not None:
                if fencing_token < row["fencing_token"]:
                    self._call(conn, idempotency_key, operation, fencing_token, "stale")
                    return "stale", int(row["fencing_token"]), None
                conn.execute(
                    "UPDATE operations SET fencing_token = ?, duplicates = duplicates + 1"
                    " WHERE idempotency_key = ?",
                    (fencing_token, idempotency_key),
                )
                self._call(conn, idempotency_key, operation, fencing_token, "duplicate")
                return "duplicate", int(row["fencing_token"]), json.loads(row["result"])

            result, account, amount = self._apply_effect(conn, operation, params)
            now = _now_ms()
            conn.execute(
                "INSERT INTO effects(idempotency_key, operation, account, amount, applied_at)"
                " VALUES (?, ?, ?, ?, ?)",
                (idempotency_key, operation, account, amount, now),
            )
            conn.execute(
                "INSERT INTO operations(idempotency_key, operation, params, result,"
                " fencing_token, applied_at, duplicates) VALUES (?, ?, ?, ?, ?, ?, 0)",
                (
                    idempotency_key,
                    operation,
                    json.dumps(params, sort_keys=True, separators=(",", ":")),
                    json.dumps(result, sort_keys=True, separators=(",", ":")),
                    fencing_token,
                    now,
                ),
            )
            self._call(conn, idempotency_key, operation, fencing_token, "applied")
            return "applied", fencing_token, result

        outcome, seen_token, stored = self.db.write(body)

        if outcome == "stale":
            raise StaleFencingToken(idempotency_key, fencing_token, seen_token)

        response = dict(stored)
        response["duplicate"] = outcome == "duplicate"

        if fault == "error_after_apply":
            self._record_call(idempotency_key, operation, fencing_token, "response_lost")
            raise ExternalUnavailable(f"response lost after applying {operation!r}")
        if fault == "crash_after_apply":
            self._record_call(idempotency_key, operation, fencing_token, "crashed_after_apply")
            os._exit(137)
        return response

    def _apply_effect(
        self, conn: sqlite3.Connection, operation: str, params: dict
    ) -> tuple[dict, str | None, int]:
        if operation == "credit":
            account = str(params.get("account", "default"))
            amount = int(params.get("amount", 0))
            conn.execute(
                "INSERT INTO ledgers(account, balance) VALUES (?, 0)"
                " ON CONFLICT(account) DO NOTHING",
                (account,),
            )
            conn.execute(
                "UPDATE ledgers SET balance = balance + ? WHERE account = ?", (amount, account)
            )
            balance = conn.execute(
                "SELECT balance FROM ledgers WHERE account = ?", (account,)
            ).fetchone()[0]
            return (
                {"applied": True, "account": account, "amount": amount, "balance": balance},
                account,
                amount,
            )
        if operation == "echo":
            return {"echo": params.get("value")}, None, 0
        if operation == "noop":
            return {"ok": True}, None, 0
        raise ValueError(f"unsupported external operation {operation!r}")

    def _call(
        self,
        conn: sqlite3.Connection,
        key: str,
        operation: str,
        token: int,
        outcome: str,
    ) -> None:
        conn.execute(
            "INSERT INTO calls(ts, idempotency_key, operation, fencing_token, outcome)"
            " VALUES (?, ?, ?, ?, ?)",
            (_now_ms(), key, operation, token, outcome),
        )

    def _record_call(self, key: str, operation: str, token: int, outcome: str) -> None:
        self.db.write(lambda conn: self._call(conn, key, operation, token, outcome))

    # ------------------------------------------------------------------- audit

    def audit(self) -> dict:
        """Everything a test needs to assert about side effects."""
        ops = self.db.query_one("SELECT COUNT(*) AS n FROM operations")["n"]
        effects = self.db.query_one("SELECT COUNT(*) AS n FROM effects")["n"]
        duplicate_effects = self.db.query_one(
            "SELECT COUNT(*) AS n FROM (SELECT idempotency_key FROM effects"
            " GROUP BY idempotency_key HAVING COUNT(*) > 1)"
        )["n"]
        missing_effects = self.db.query_one(
            "SELECT COUNT(*) AS n FROM operations o"
            " LEFT JOIN effects e ON e.idempotency_key = o.idempotency_key"
            " WHERE e.id IS NULL"
        )["n"]
        orphan_effects = self.db.query_one(
            "SELECT COUNT(*) AS n FROM effects e"
            " LEFT JOIN operations o ON o.idempotency_key = e.idempotency_key"
            " WHERE o.idempotency_key IS NULL"
        )["n"]
        ledger = {
            r["account"]: r["balance"]
            for r in self.db.query("SELECT account, balance FROM ledgers ORDER BY account")
        }
        expected = {
            r["account"]: r["total"]
            for r in self.db.query(
                "SELECT account, SUM(amount) AS total FROM effects"
                " WHERE account IS NOT NULL GROUP BY account ORDER BY account"
            )
        }
        drift = {
            acct: ledger.get(acct, 0) - expected.get(acct, 0)
            for acct in sorted(set(ledger) | set(expected))
            if ledger.get(acct, 0) != expected.get(acct, 0)
        }
        calls = {
            r["outcome"]: r["n"]
            for r in self.db.query("SELECT outcome, COUNT(*) AS n FROM calls GROUP BY outcome")
        }
        duplicate_calls = self.db.query_one(
            "SELECT COALESCE(SUM(duplicates), 0) AS n FROM operations"
        )["n"]
        return {
            "operations": ops,
            "effects": effects,
            "duplicate_effects": duplicate_effects,
            "missing_effects": missing_effects,
            "orphan_effects": orphan_effects,
            "ledger": ledger,
            "expected_ledger": expected,
            "ledger_drift": drift,
            "calls": calls,
            "duplicate_calls": duplicate_calls,
        }

    def effect_count(self, idempotency_key: str) -> int:
        return self.db.query_one(
            "SELECT COUNT(*) AS n FROM effects WHERE idempotency_key = ?", (idempotency_key,)
        )["n"]

    def keys(self) -> Iterable[str]:
        return [r["idempotency_key"] for r in self.db.query(
            "SELECT idempotency_key FROM operations ORDER BY idempotency_key"
        )]

    def close(self) -> None:
        self.db.close()


class DirectExternalClient:
    """In-process client; the simulator still has its own database file."""

    def __init__(self, service: ExternalService) -> None:
        self.service = service

    def call(
        self,
        *,
        idempotency_key: str,
        fencing_token: int,
        operation: str,
        params: dict | None = None,
    ) -> dict:
        return self.service.apply(
            idempotency_key=idempotency_key,
            fencing_token=fencing_token,
            operation=operation,
            params=params,
        )


def open_client(target: str, *, durability: str = "full") -> ExternalClient:
    """Open a client for ``target``: an ``http(s)://`` URL or a database path."""
    if target.startswith(("http://", "https://")):
        from crashflow.extserver import HttpExternalClient

        return HttpExternalClient(target)
    return DirectExternalClient(ExternalService(target, durability=durability))
