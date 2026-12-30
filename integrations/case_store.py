"""Private, scope-isolated SQLite case store for validated autocreate batches.

Only the Python standard library is used.  The store persists case additions,
source associations, verified todo associations, judgments, relations and
events.  It never merges cases by title and never exposes raw source/todo
identifiers through search results.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import stat
import time
from pathlib import Path

MAX_QUERY = 100
MAX_RESULTS = 20
MAX_LIMIT = 50
MAX_TIMELINE = 5
MAX_ACTION = 300
MAX_TEXT = 600
MAX_QUOTE = 300
MAX_SUGGESTIONS = 500
MAX_RELATIONS = 500
MAX_ID = 200

RELATION_OPS = frozenset({"link", "update", "progress", "close"})
SUGGESTION_OPS = frozenset({"add", "update", "close", "ignore", "question", "link"})

_SCHEMA = (
    """
    CREATE TABLE IF NOT EXISTS batches (
        scope_hash TEXT NOT NULL,
        batch_hash TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        summary TEXT NOT NULL,
        PRIMARY KEY (scope_hash, batch_hash)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS cases (
        scope_hash TEXT NOT NULL,
        case_id TEXT NOT NULL,
        origin_key TEXT NOT NULL,
        action TEXT NOT NULL,
        done_when TEXT,
        due TEXT,
        status TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        PRIMARY KEY (scope_hash, case_id),
        UNIQUE (scope_hash, origin_key)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS judgments (
        scope_hash TEXT NOT NULL,
        judgment_key TEXT NOT NULL,
        batch_hash TEXT NOT NULL,
        suggestion_index INTEGER NOT NULL,
        op TEXT NOT NULL,
        action TEXT,
        why TEXT NOT NULL,
        outcome_status TEXT,
        created_at INTEGER NOT NULL,
        PRIMARY KEY (scope_hash, judgment_key)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS judgment_sources (
        scope_hash TEXT NOT NULL,
        judgment_key TEXT NOT NULL,
        source_ref TEXT NOT NULL,
        quote TEXT NOT NULL,
        PRIMARY KEY (scope_hash, judgment_key, source_ref, quote)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS case_sources (
        scope_hash TEXT NOT NULL,
        case_id TEXT NOT NULL,
        source_ref TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        PRIMARY KEY (scope_hash, case_id, source_ref)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS case_todos (
        scope_hash TEXT NOT NULL,
        case_id TEXT NOT NULL,
        todo_ref TEXT NOT NULL,
        status TEXT NOT NULL,
        linked_at INTEGER NOT NULL,
        PRIMARY KEY (scope_hash, case_id, todo_ref)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS relations (
        scope_hash TEXT NOT NULL,
        relation_key TEXT NOT NULL,
        batch_hash TEXT NOT NULL,
        suggestion_index INTEGER NOT NULL,
        case_id TEXT NOT NULL,
        op TEXT NOT NULL,
        source_ref TEXT,
        created_at INTEGER NOT NULL,
        PRIMARY KEY (scope_hash, relation_key)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        scope_hash TEXT NOT NULL,
        event_key TEXT NOT NULL,
        case_id TEXT,
        occurred_at INTEGER NOT NULL,
        event_type TEXT NOT NULL,
        summary TEXT NOT NULL,
        UNIQUE (scope_hash, event_key)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_cases_scope_updated ON cases (scope_hash, updated_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_events_scope_case ON events (scope_hash, case_id, occurred_at DESC, id DESC)",
)

_URL_RE = re.compile(r"(?i)[a-z][a-z0-9+.-]*:(?://)?[^\s<>，。；！？、）】》]+|www\.[^\s<>，。；！？、）】》]+")
_PRIVATE_KEY_RE = re.compile(
    r"-----BEGIN [^-\r\n]*PRIVATE KEY-----[\s\S]*?(?:-----END [^-\r\n]*PRIVATE KEY-----|\Z)")
_EMAIL_RE = re.compile(r"(?i)[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}")
_PHONE_RE = re.compile(r"(?<!\d)(?:\+?86[ -]?)?1[3-9]\d{9}(?!\d)")
_NUMERIC_ID_RE = re.compile(r"(?<!\d)\d{9,}(?!\d)")
_JWT_RE = re.compile(r"(?<![\w-])eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+")
_SECRET_RE = re.compile(
    r'(?i)(?:bearer\s+\S+|(?:access[_-]?token|refresh[_-]?token|api[_-]?key|app[_-]?secret|'
    r'password|passwd|token|secret|密码|口令|密钥|令牌|访问令牌|凭证)\s*[:：=为是]\s*["\']?'
    r'[^\s,，;；"\']+)')
_OPAQUE_ID_RE = re.compile(
    r"(?<![A-Za-z0-9+/=_-])(?:cid|msg)[A-Za-z0-9+/=_-]{6,}(?![A-Za-z0-9+/=_-])")
_RAW_ID_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9_-])(?:src|source|case|judgment|task|todo)[_-][A-Za-z0-9+/=_-]{4,}")
_LONG_TOKEN_RE = re.compile(r"(?<![A-Za-z0-9])[A-Za-z0-9+/=_-]{32,}(?![A-Za-z0-9])")
_CONTROL_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")


def _sha(*parts: str) -> str:
    digest = hashlib.sha256()
    for part in parts:
        digest.update(str(part).encode("utf-8"))
        digest.update(b"\x00")
    return digest.hexdigest()


def _canonical(value) -> str:
    try:
        return json.dumps(value, ensure_ascii=False, sort_keys=True,
                          separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError, RecursionError) as exc:
        raise ValueError("invalid batch data") from exc


def _redact(value: str, maximum: int) -> str:
    if not isinstance(value, str):
        raise ValueError("invalid text")
    text = value.replace("@示例用户", "@本人").replace("示例用户", "本人")
    text = _PRIVATE_KEY_RE.sub("[凭据]", text)
    text = _URL_RE.sub("[链接]", text)
    text = _EMAIL_RE.sub("[邮箱]", text)
    text = _PHONE_RE.sub("[电话]", text)
    text = _NUMERIC_ID_RE.sub("[标识]", text)
    text = _JWT_RE.sub("[凭据]", text)
    text = _SECRET_RE.sub("[凭据]", text)
    text = _OPAQUE_ID_RE.sub("[标识]", text)
    text = _RAW_ID_RE.sub("[标识]", text)
    text = _LONG_TOKEN_RE.sub("[标识]", text)
    text = _CONTROL_RE.sub(" ", text)
    text = text.strip()
    if len(text) > maximum:
        text = text[:max(maximum - 8, 1)].rstrip() + "…[截断]"
    return text


def _require_text(value, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("invalid " + name)
    return value


def _optional_text(value, name: str):
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise ValueError("invalid " + name)
    return value


class CaseStore:
    """Private per-directory SQLite case store partitioned by ``scope_hash``."""

    def __init__(self, directory, scope_hash: str):
        os.umask(0o077)
        if (not isinstance(scope_hash, str) or not scope_hash.strip()
                or len(scope_hash) > MAX_ID or _CONTROL_RE.search(scope_hash)):
            raise ValueError("invalid scope hash")
        directory = Path(directory)
        if directory.is_symlink():
            raise ValueError("store directory must be private")
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        if directory.is_symlink() or not directory.is_dir():
            raise ValueError("store directory must be private")
        if stat.S_IMODE(directory.stat().st_mode) & 0o077:
            raise ValueError("store directory must be private")
        self.directory = directory
        self.scope_hash = scope_hash
        self.db_path = directory / "cases.sqlite"
        if self.db_path.is_symlink():
            raise ValueError("store database must be private")
        if self.db_path.exists():
            if not self.db_path.is_file():
                raise ValueError("store database must be a file")
            if stat.S_IMODE(self.db_path.stat().st_mode) & 0o077:
                raise ValueError("store database must be private")
        else:
            fd = os.open(self.db_path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
            os.close(fd)
        os.chmod(self.db_path, 0o600)
        self._initialize()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=5.0, isolation_level=None)
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA busy_timeout = 5000")
        return conn

    def _initialize(self) -> None:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            for statement in _SCHEMA:
                conn.execute(statement)
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()
        if stat.S_IMODE(self.db_path.stat().st_mode) & 0o077:
            raise ValueError("store database must be private")

    def _prepare_batch(self, batch):
        if not isinstance(batch, dict):
            raise ValueError("invalid batch")
        for key in ("start", "end"):
            if key in batch and (type(batch[key]) is not int or batch[key] < 0):
                raise ValueError("invalid batch window")
        suggestions = batch.get("suggestions")
        if not isinstance(suggestions, list) or len(suggestions) > MAX_SUGGESTIONS:
            raise ValueError("invalid suggestions")
        source_ids = batch.get("source_ids", {})
        if not isinstance(source_ids, dict):
            raise ValueError("invalid source ids")
        for alias, source_ref in source_ids.items():
            if (not isinstance(alias, str) or not alias.strip()
                    or not isinstance(source_ref, str) or not source_ref.strip()
                    or len(alias) > MAX_ID or len(source_ref) > MAX_ID):
                raise ValueError("invalid source ids")
        snapshot = batch.get("snapshot")
        snapshot_sources = {}
        if snapshot is not None:
            if not isinstance(snapshot, dict):
                raise ValueError("invalid snapshot")
            raw_sources = snapshot.get("sources", {})
            if not isinstance(raw_sources, dict):
                raise ValueError("invalid snapshot")
            for alias, text in raw_sources.items():
                if (not isinstance(alias, str) or not alias.strip()
                        or not isinstance(text, str)):
                    raise ValueError("invalid snapshot")
                snapshot_sources[alias] = text
        item_ids = batch.get("item_ids", {})
        if item_ids is not None and not isinstance(item_ids, dict):
            raise ValueError("invalid item ids")
        autocreate = batch.get("autocreate", [])
        if not isinstance(autocreate, list):
            raise ValueError("invalid autocreate outcomes")
        for outcome in autocreate:
            if not isinstance(outcome, dict):
                raise ValueError("invalid autocreate outcome")

        def resolve_source(alias: str) -> str:
            if alias in source_ids:
                return source_ids[alias]
            if alias in snapshot_sources:
                return "src-" + _sha("source-alias", alias)
            raise ValueError("unknown source alias")

        prepared_suggestions = []
        for index, raw in enumerate(suggestions):
            if not isinstance(raw, dict):
                raise ValueError("invalid suggestion")
            raw_op = raw.get("op")
            if not isinstance(raw_op, str) or raw_op not in SUGGESTION_OPS:
                raise ValueError("invalid suggestion operation")
            legacy_link = raw_op == "link"
            op = "question" if legacy_link else raw_op
            why_raw = _require_text(raw.get("why"), "why")
            item = raw.get("item")
            item_action = None
            done_when = None
            due = None
            if item is not None:
                if not isinstance(item, dict):
                    raise ValueError("invalid item")
                item_action = _require_text(item.get("action"), "item action")
                done_when = _optional_text(item.get("done_when"), "done_when")
                due = _optional_text(item.get("due"), "due")
            if op in ("ignore", "question") and item is not None:
                raise ValueError("invalid non-writing item")
            action = item_action
            if action is None and "action" in raw:
                action = _require_text(raw["action"], "action")
            if "done_when" in raw and item is None:
                done_when = _optional_text(raw["done_when"], "done_when")
            if "due" in raw and item is None:
                due = _optional_text(raw["due"], "due")
            if op == "add" and not action:
                raise ValueError("missing addition action")
            if legacy_link:
                if not action:
                    raise ValueError("missing link action")
                why_raw = "请人工确认关联目标及后续处理：" + action + "；" + why_raw
            elif op == "question" and "action" in raw and action and action not in why_raw:
                why_raw = action + "；" + why_raw
            evidence_raw = raw.get("evidence")
            if not isinstance(evidence_raw, list) or not evidence_raw:
                raise ValueError("invalid evidence")
            evidence = []
            seen_evidence = set()
            for pair in evidence_raw:
                if not isinstance(pair, (list, tuple)) or len(pair) != 2:
                    raise ValueError("invalid evidence")
                alias, quote = pair
                if (not isinstance(alias, str) or not alias.strip()
                        or not isinstance(quote, str) or not quote.strip()
                        or len(alias) > MAX_ID or len(quote) > 20000):
                    raise ValueError("invalid evidence")
                source_ref = resolve_source(alias)
                safe_quote = _redact(quote, MAX_QUOTE)
                marker = (source_ref, safe_quote)
                if marker not in seen_evidence:
                    seen_evidence.add(marker)
                    evidence.append(marker)
            prepared_suggestions.append({
                "index": index,
                "op": op,
                "raw_op": raw_op,
                "action": _redact(action, MAX_ACTION) if action else None,
                "why": _redact(why_raw, MAX_TEXT),
                "done_when": _redact(done_when, MAX_TEXT) if done_when else None,
                "due": _redact(due, MAX_TEXT) if due else None,
                "item_present": item is not None,
                "evidence": evidence,
            })

        relations_raw = batch.get("relations", [])
        if not isinstance(relations_raw, list) or len(relations_raw) > MAX_RELATIONS:
            raise ValueError("invalid relations")
        prepared_relations = []
        for relation in relations_raw:
            if not isinstance(relation, dict) or set(relation) != {"index", "op", "case_id"}:
                raise ValueError("invalid relation")
            index = relation["index"]
            if type(index) is not int or not 0 <= index < len(prepared_suggestions):
                raise ValueError("invalid relation index")
            op = relation["op"]
            if not isinstance(op, str) or op not in RELATION_OPS:
                raise ValueError("invalid relation operation")
            case_id = relation["case_id"]
            if (not isinstance(case_id, str) or not case_id.strip()
                    or len(case_id) > MAX_ID or _CONTROL_RE.search(case_id)):
                raise ValueError("invalid relation case")
            prepared_relations.append({"index": index, "op": op, "case_id": case_id})
        prepared_relations.sort(key=lambda item: (item["index"], item["op"], item["case_id"]))

        anchor_core = {key: batch[key] for key in
                       ("start", "end", "snapshot", "item_ids", "source_ids",
                        "suggestions", "autocreate") if key in batch}
        anchor_hash = _sha("anchor", self.scope_hash, _canonical(anchor_core))
        batch_core = {
            "anchor": _canonical(anchor_core),
            "relations": [{"index": r["index"], "op": r["op"], "case_id": r["case_id"]}
                          for r in prepared_relations],
        }
        batch_hash = _sha("batch", self.scope_hash, _canonical(batch_core))
        occurred_at = batch.get("end", batch.get("start"))
        if occurred_at is None:
            occurred_at = int(time.time() * 1000)
        if occurred_at < 0:
            raise ValueError("invalid batch time")

        for suggestion in prepared_suggestions:
            suggestion["suggestion_key"] = _sha(
                "suggestion", self.scope_hash, anchor_hash, str(suggestion["index"]),
                _canonical(suggestions[suggestion["index"]]))
            suggestion["occurred_at"] = occurred_at
            suggestion["todo_ref"] = None
            if suggestion["op"] == "add" and suggestion["index"] < len(autocreate):
                outcome = autocreate[suggestion["index"]]
                task_id = outcome.get("task_id")
                status = outcome.get("status")
                if (status == "verified" and isinstance(task_id, str) and task_id.strip()):
                    suggestion["todo_ref"] = "todo-" + _sha(
                        "todo", self.scope_hash, task_id.strip())[:24]
            if suggestion["op"] != "add" and suggestion["index"] < len(autocreate):
                suggestion["outcome_status"] = autocreate[suggestion["index"]].get("status")
            else:
                suggestion["outcome_status"] = (
                    autocreate[suggestion["index"]].get("status")
                    if suggestion["index"] < len(autocreate) else None)
        return {
            "batch_hash": batch_hash,
            "anchor_hash": anchor_hash,
            "occurred_at": occurred_at,
            "suggestions": prepared_suggestions,
            "relations": prepared_relations,
        }

    def record(self, batch):
        """Persist one autocreate batch element atomically and idempotently."""
        prepared = self._prepare_batch(batch)
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            existing = conn.execute(
                "SELECT summary FROM batches WHERE scope_hash = ? AND batch_hash = ?",
                (self.scope_hash, prepared["batch_hash"]),
            ).fetchone()
            if existing is not None:
                conn.execute("ROLLBACK")
                try:
                    summary = json.loads(existing[0])
                except (TypeError, ValueError):
                    summary = {}
                summary = dict(summary)
                summary.update({"ok": True, "replayed": True, "cases_created": 0,
                                "cases_existing": 0, "judgments": 0, "sources_linked": 0,
                                "todo_verified": 0, "relations": 0, "events": 0})
                return summary

            for relation in prepared["relations"]:
                row = conn.execute(
                    "SELECT 1 FROM cases WHERE scope_hash = ? AND case_id = ?",
                    (self.scope_hash, relation["case_id"]),
                ).fetchone()
                if row is None:
                    raise ValueError("unknown case")

            summary = {
                "ok": True, "replayed": False, "cases_created": 0, "cases_existing": 0,
                "judgments": 0, "sources_linked": 0, "todo_verified": 0,
                "relations": 0, "events": 0, "case_ids": [],
            }
            occurred_at = prepared["occurred_at"]
            scope = self.scope_hash

            def insert_event(event_key: str, case_id, event_type: str, summary_text: str) -> bool:
                cursor = conn.execute(
                    "INSERT OR IGNORE INTO events "
                    "(scope_hash, event_key, case_id, occurred_at, event_type, summary) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    (scope, event_key, case_id, occurred_at, event_type, summary_text),
                )
                if cursor.rowcount:
                    summary["events"] += 1
                    return True
                return False

            def link_source(case_id: str, source_ref: str) -> bool:
                cursor = conn.execute(
                    "INSERT OR IGNORE INTO case_sources "
                    "(scope_hash, case_id, source_ref, created_at) VALUES (?, ?, ?, ?)",
                    (scope, case_id, source_ref, occurred_at),
                )
                if cursor.rowcount:
                    summary["sources_linked"] += 1
                    return True
                return False

            def touch_case(case_id: str) -> None:
                conn.execute(
                    "UPDATE cases SET updated_at = CASE WHEN updated_at < ? THEN ? ELSE updated_at END "
                    "WHERE scope_hash = ? AND case_id = ?",
                    (occurred_at, occurred_at, scope, case_id),
                )

            for suggestion in prepared["suggestions"]:
                index = suggestion["index"]
                suggestion_key = suggestion["suggestion_key"]
                judgment_key = _sha("judgment", scope, suggestion_key)
                cursor = conn.execute(
                    "INSERT OR IGNORE INTO judgments "
                    "(scope_hash, judgment_key, batch_hash, suggestion_index, op, action, why, "
                    "outcome_status, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (scope, judgment_key, prepared["batch_hash"], index, suggestion["op"],
                     suggestion["action"], suggestion["why"],
                     suggestion.get("outcome_status") if isinstance(
                         suggestion.get("outcome_status"), str) else None,
                     occurred_at),
                )
                if cursor.rowcount:
                    summary["judgments"] += 1
                for source_ref, quote in suggestion["evidence"]:
                    conn.execute(
                        "INSERT OR IGNORE INTO judgment_sources "
                        "(scope_hash, judgment_key, source_ref, quote) VALUES (?, ?, ?, ?)",
                        (scope, judgment_key, source_ref, quote),
                    )
                if suggestion["op"] == "add":
                    case_id = "case-" + _sha("case", scope, suggestion_key)[:20]
                    row = conn.execute(
                        "SELECT case_id FROM cases WHERE scope_hash = ? AND origin_key = ?",
                        (scope, suggestion_key),
                    ).fetchone()
                    if row is None:
                        conn.execute(
                            "INSERT INTO cases "
                            "(scope_hash, case_id, origin_key, action, done_when, due, status, "
                            "created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                            (scope, case_id, suggestion_key, suggestion["action"],
                             suggestion["done_when"], suggestion["due"], "open",
                             occurred_at, occurred_at),
                        )
                        summary["cases_created"] += 1
                        summary["case_ids"].append(case_id)
                        insert_event(_sha("event", scope, "add", suggestion_key),
                                     case_id, "add", suggestion["action"])
                    else:
                        case_id = row[0]
                        summary["cases_existing"] += 1
                    for source_ref, _quote in suggestion["evidence"]:
                        link_source(case_id, source_ref)
                    todo_ref = suggestion["todo_ref"]
                    if todo_ref:
                        cursor = conn.execute(
                            "INSERT OR IGNORE INTO case_todos "
                            "(scope_hash, case_id, todo_ref, status, linked_at) "
                            "VALUES (?, ?, ?, ?, ?)",
                            (scope, case_id, todo_ref, "verified", occurred_at),
                        )
                        if cursor.rowcount:
                            summary["todo_verified"] += 1
                            insert_event(
                                _sha("event", scope, "todo", case_id, todo_ref),
                                case_id, "todo_verified", "已关联并核对本人待办",
                            )
                    touch_case(case_id)
                else:
                    summary_text = (
                        suggestion["why"]
                        if suggestion["op"] in ("ignore", "question")
                        else (suggestion["action"] or suggestion["why"])
                    )
                    insert_event(
                        _sha("event", scope, "judgment", suggestion_key),
                        None, suggestion["op"], summary_text,
                    )

            for relation in prepared["relations"]:
                suggestion = prepared["suggestions"][relation["index"]]
                op = relation["op"]
                case_id = relation["case_id"]
                relation_key = _sha(
                    "relation", scope, prepared["anchor_hash"], str(relation["index"]),
                    op, case_id,
                )
                first_source = suggestion["evidence"][0][0] if suggestion["evidence"] else None
                cursor = conn.execute(
                    "INSERT OR IGNORE INTO relations "
                    "(scope_hash, relation_key, batch_hash, suggestion_index, case_id, op, "
                    "source_ref, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (scope, relation_key, prepared["batch_hash"], relation["index"],
                     case_id, op, first_source, occurred_at),
                )
                for source_ref, _quote in suggestion["evidence"]:
                    link_source(case_id, source_ref)
                if cursor.rowcount:
                    summary["relations"] += 1
                    summary_text = suggestion["why"]
                    if suggestion["action"] and suggestion["action"] not in summary_text:
                        summary_text = suggestion["action"] + "；" + summary_text
                    summary_text = _redact(summary_text, MAX_TEXT)
                    row = conn.execute(
                        "SELECT status FROM cases WHERE scope_hash = ? AND case_id = ?",
                        (scope, case_id),
                    ).fetchone()
                    current_status = row[0] if row else "open"
                    if op == "update":
                        if suggestion["action"]:
                            conn.execute(
                                "UPDATE cases SET action = ?, "
                                "done_when = COALESCE(?, done_when), due = COALESCE(?, due) "
                                "WHERE scope_hash = ? AND case_id = ?",
                                (suggestion["action"], suggestion["done_when"],
                                 suggestion["due"], scope, case_id),
                            )
                        event_type = "update"
                    elif op == "progress":
                        if current_status != "closed":
                            conn.execute(
                                "UPDATE cases SET status = ? WHERE scope_hash = ? AND case_id = ?",
                                ("in_progress", scope, case_id),
                            )
                        event_type = "progress"
                    elif op == "close":
                        event_type = "close_suggested"
                    else:
                        event_type = "link"
                    insert_event(
                        _sha("event", scope, "relation", relation_key),
                        case_id, event_type, summary_text,
                    )
                    touch_case(case_id)

            conn.execute(
                "INSERT INTO batches (scope_hash, batch_hash, created_at, summary) "
                "VALUES (?, ?, ?, ?)",
                (scope, prepared["batch_hash"], occurred_at, _canonical(summary)),
            )
            conn.execute("COMMIT")
            return summary
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def search(self, query, limit: int = MAX_RESULTS):
        """Search cases in this scope and return bounded, redacted dictionaries."""
        if not isinstance(query, str):
            raise ValueError("invalid query")
        stripped = query.strip()
        if (not stripped or len(stripped) > MAX_QUERY
                or any(ord(char) < 32 or ord(char) == 127 for char in stripped)):
            raise ValueError("invalid query")
        if type(limit) is not int:
            raise ValueError("invalid limit")
        limit = min(max(limit, 1), MAX_LIMIT)
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT case_id, action, done_when, due, status, created_at, updated_at "
                "FROM cases c WHERE scope_hash = ? AND ("
                "instr(lower(c.action), lower(?)) > 0 "
                "OR instr(lower(c.status), lower(?)) > 0 "
                "OR EXISTS (SELECT 1 FROM events e WHERE e.scope_hash = c.scope_hash "
                "AND e.case_id = c.case_id AND instr(lower(e.summary), lower(?)) > 0)"
                ") ORDER BY updated_at DESC, case_id ASC LIMIT ?",
                (self.scope_hash, stripped, stripped, stripped, limit),
            ).fetchall()
            results = []
            for row in rows:
                case_id, action, done_when, due, status, created_at, updated_at = row
                event_rows = conn.execute(
                    "SELECT occurred_at, event_type, summary FROM events "
                    "WHERE scope_hash = ? AND case_id = ? "
                    "ORDER BY occurred_at DESC, id DESC LIMIT ?",
                    (self.scope_hash, case_id, MAX_TIMELINE),
                ).fetchall()
                timeline = [
                    {"time": int(event[0]), "type": event[1], "summary": event[2]}
                    for event in reversed(event_rows)
                ]
                source_count = conn.execute(
                    "SELECT COUNT(DISTINCT source_ref) FROM case_sources "
                    "WHERE scope_hash = ? AND case_id = ?",
                    (self.scope_hash, case_id),
                ).fetchone()[0]
                todo_verified = conn.execute(
                    "SELECT 1 FROM case_todos WHERE scope_hash = ? AND case_id = ? "
                    "AND status = 'verified' LIMIT 1",
                    (self.scope_hash, case_id),
                ).fetchone() is not None
                results.append({
                    "case_id": case_id,
                    "action": action,
                    "status": status,
                    "timeline": timeline,
                    "created_at": int(created_at),
                    "updated_at": int(updated_at),
                    "source_count": int(source_count),
                    "todo_verified": bool(todo_verified),
                    "done_when": done_when,
                    "due": due,
                })
            return results
        finally:
            conn.close()
