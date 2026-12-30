"""Recurring auto-create orchestration for the isolated example-work candidate.

Only explicit, code-classified eligible additions may be created, and only
after a complete verification chain: local durable intent -> safe DWS schema
gate -> complete search/dedupe -> one create call -> strict readback.
"""
from __future__ import annotations

import fcntl
import hashlib
import importlib
import json
import os
import re
import sys
import tempfile
import time
import unicodedata
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from integrations import direct_readonly, direct_work
from integrations.autocreate_dws import (
    AutocreateDws,
    CreateMalformed,
    CreateUncertain,
    DedupeUnverified,
    GateBlocked,
    TodoReadError,
    precise_due,
)
from integrations.autocreate_sources import source_key
from integrations.worklist import _valid_snapshot

REJUDGE_TARGET = {
    "group": "cidPlaceholderGroup01",
    "message_id": "msgPlaceholderMsg01",
    "timestamp_ms": 1767225600000,
    "marker": "示例专项检查",
    "manual_task_id": "90000000001",
}
MANUAL_TASK_ID = "90000000001"
PROTECTED_SOURCE_KEY = source_key(REJUDGE_TARGET["group"], REJUDGE_TARGET["message_id"])
EXACT_WINDOW_MS = 120000


def digest(value):
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def strict_json(text):
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate JSON key")
            result[key] = value
        return result

    def invalid(_value):
        raise ValueError("invalid JSON number")

    return json.loads(text, object_pairs_hook=unique, parse_constant=invalid)


def atomic_save(path, payload):
    path = Path(path)
    fd, name = tempfile.mkstemp(dir=path.parent, prefix=".state-")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(payload, stream, ensure_ascii=False, separators=(",", ":"))
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, path)
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def _prepare_private_directory(directory):
    os.umask(0o077)
    directory = Path(directory)
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    if directory.is_symlink() or directory.stat().st_mode & 0o077:
        raise ValueError("state directory must be private")
    return directory


def _valid_state(state, expected_scope):
    return (
        isinstance(state, dict)
        and set(state) == {"version", "scope", "cursor", "seen", "batches"}
        and state["version"] == 1
        and state["scope"] == expected_scope
        and type(state["cursor"]) is int
        and state["cursor"] >= 0
        and isinstance(state["seen"], dict)
        and isinstance(state["batches"], list)
    )


def normalize_title(value):
    if not isinstance(value, str) or not value.strip():
        raise ValueError("invalid title")
    normalized = unicodedata.normalize("NFKC", value).casefold()
    normalized = re.sub(r"[\s\W_]+", "", normalized, flags=re.UNICODE)
    if not normalized:
        raise ValueError("invalid title")
    return normalized


def titles_match(left, right):
    try:
        a = normalize_title(left)
        b = normalize_title(right)
    except ValueError:
        return False
    return a == b or a in b or b in a


_SELF_REF = r"(?:@本人|本人|示例用户)"
_LEADER_REF = r"(?:@工班长|工班长|班长|示例工班)"
_ACTION = (
    r"(?<![已未])(?:安排|组织|落实|负责|牵头|完成(?!情况|进度|结果)|开展|做好|处理|"
    r"核实|核查|检查|排查|整改|上报|报送|提交|汇总|统计|填报|清理|维护|更新|"
    r"确认|办理|执行|跟踪|督促|推进|盯办|督办|配合|参加|前往|学习|传达|部署|"
    r"研究|审核|审批|自查|领取|发放|登记|记录|联系)"
)
_DIRECTIVE = r"(?:请|需|需要|要|应|应当|务必|由|要求|安排|部署)"


def _has_assignment(text, ref):
    patterns = (
        rf"{_DIRECTIVE}\s*{ref}[^。；;!\n]{{0,30}}?{_ACTION}",
        rf"{ref}\s*(?:{_DIRECTIVE}|{_ACTION})",
        rf"(?:安排|组织|落实|要求|责成)\s*{ref}",
    )
    return any(re.search(pattern, text) for pattern in patterns)


def _has_org_leader_obligation(text):
    return bool(re.search(r"(?:各总库|各班组)", text)
                and re.search(r"@工班长", text)
                and re.search(_ACTION, text))


def _is_question(text):
    stripped = text.strip()
    if re.search(r"[?？]", text):
        return True
    if re.search(r"(?:吗|呢)[。！!]?\s*$", stripped):
        return True
    if re.match(r"^(?:是否|能否|可否|要不要|有没有)", stripped):
        return True
    return False


def _is_passive_info(text):
    return bool(re.search(r"(?:已完成|已经完成|已落实|已整改|已上报|已处理|已办结|已结束|"
                          r"仅供(?:参考|知悉)?|供参考|请知悉|知悉即可)", text))


def evaluate_eligibility(suggestion, snapshot, metadata):
    """Deterministic code-only eligibility; model flags/booleans are ignored."""
    base = {"eligible": False, "reason": "not_add", "source_keys": [], "source_ids": []}
    if not isinstance(suggestion, dict) or suggestion.get("op") != "add":
        return base
    item = suggestion.get("item")
    if not isinstance(item, dict) or not isinstance(item.get("action"), str) or not item["action"].strip():
        return {**base, "reason": "invalid_item"}
    evidence = suggestion.get("evidence")
    if not isinstance(evidence, list) or not evidence:
        return {**base, "reason": "evidence_invalid"}
    sources = snapshot.get("sources") if isinstance(snapshot, dict) else None
    if not isinstance(sources, dict) or not isinstance(metadata, dict):
        return {**base, "reason": "metadata_unverified"}
    source_keys = []
    source_ids = []
    for pair in evidence:
        if (not isinstance(pair, list) or len(pair) != 2
                or not isinstance(pair[0], str) or not pair[0]):
            return {**base, "reason": "evidence_invalid"}
        source_id = pair[0]
        if source_id not in sources or source_id not in metadata:
            return {**base, "reason": "metadata_unverified"}
        meta = metadata[source_id]
        if (not isinstance(meta, dict)
                or not isinstance(meta.get("source_key"), str) or not meta["source_key"].strip()
                or not isinstance(meta.get("group"), str) or not meta["group"]
                or not isinstance(meta.get("message_id"), str) or not meta["message_id"]
                or type(meta.get("time")) is not int or meta["time"] < 0
                or type(meta.get("sender_is_self")) is not bool):
            return {**base, "reason": "metadata_unverified"}
        if source_id not in source_ids:
            source_ids.append(source_id)
            source_keys.append(meta["source_key"])
    result_base = {
        "eligible": False,
        "reason": "",
        "source_keys": sorted(set(source_keys)),
        "source_ids": source_ids,
    }
    if any(metadata[source_id]["sender_is_self"] is True for source_id in source_ids):
        return {**result_base, "reason": "self_sent"}
    bodies = []
    for source_id in source_ids:
        text = sources[source_id]
        if not isinstance(text, str):
            return {**result_base, "reason": "metadata_unverified"}
        body = text.split("\n", 1)[1] if text.startswith("消息时间") and "\n" in text else text
        bodies.append(body)
    combined = "\n".join(bodies)
    if _is_question(combined):
        return {**result_base, "reason": "question"}
    if _is_passive_info(combined):
        return {**result_base, "reason": "passive_or_info"}
    self_assignment = _has_assignment(combined, _SELF_REF)
    leader_obligation = _has_assignment(combined, _LEADER_REF) or _has_org_leader_obligation(combined)
    if self_assignment:
        return {**result_base, "eligible": True, "reason": "self_assignment"}
    if leader_obligation:
        return {**result_base, "eligible": True, "reason": "leader_obligation"}
    return {**result_base, "reason": "no_explicit_assignment"}


def _validate_bundle(bundle):
    if not isinstance(bundle, dict) or "snapshot" not in bundle or "metadata" not in bundle:
        raise ValueError("invalid source bundle")
    snapshot = bundle["snapshot"]
    metadata = bundle["metadata"]
    if not _valid_snapshot(snapshot) or snapshot.get("me") != "本人":
        raise ValueError("invalid safe snapshot")
    if not isinstance(metadata, dict) or set(metadata) != set(snapshot["sources"]):
        raise ValueError("source metadata mismatch")
    for alias, meta in metadata.items():
        if (not isinstance(meta, dict)
                or not isinstance(meta.get("source_key"), str) or not meta["source_key"].strip()
                or not isinstance(meta.get("group"), str) or not meta["group"]
                or not isinstance(meta.get("message_id"), str) or not meta["message_id"]
                or type(meta.get("time")) is not int or meta["time"] < 0
                or type(meta.get("sender_is_self")) is not bool):
            raise ValueError("invalid source metadata")
    if "self_user_id" in bundle:
        value = bundle["self_user_id"]
        if not isinstance(value, str) or not value.strip():
            raise ValueError("invalid self user id")
    return snapshot, metadata


def _valid_intent(intent):
    if not isinstance(intent, dict):
        return False
    required = {"source_keys", "title", "normalized_title", "status"}
    if not required <= set(intent) <= required | {"task_id", "reason"}:
        return False
    keys = intent["source_keys"]
    if (not isinstance(keys, list) or not keys or len(set(keys)) != len(keys)
            or any(not isinstance(key, str) or not key.strip() for key in keys)):
        return False
    if (not isinstance(intent["title"], str) or not intent["title"].strip()
            or not isinstance(intent["normalized_title"], str) or not intent["normalized_title"].strip()
            or not isinstance(intent["status"], str) or not intent["status"].strip()):
        return False
    if "task_id" in intent:
        value = intent["task_id"]
        if value is not None and (not isinstance(value, str) or not value.strip()):
            return False
    if "reason" in intent:
        value = intent["reason"]
        if value is not None and (not isinstance(value, str) or not value.strip()):
            return False
    return True


def _read_intents(path, scope_hash=None):
    path = Path(path)
    if not path.exists():
        if scope_hash is None:
            return None
        return {"version": 1, "scope": scope_hash, "intents": []}
    raw = path.read_text(encoding="utf-8")
    data = strict_json(raw)
    if (not isinstance(data, dict) or set(data) != {"version", "scope", "intents"}
            or data["version"] != 1 or not isinstance(data["scope"], str) or not data["scope"]
            or not isinstance(data["intents"], list)):
        raise ValueError("invalid intents state")
    if scope_hash is not None and data["scope"] != scope_hash:
        raise ValueError("intents scope changed")
    if not all(_valid_intent(intent) for intent in data["intents"]):
        raise ValueError("invalid intent record")
    return data


def _save_intents(directory, intents_data):
    atomic_save(Path(directory) / "intents.json", intents_data)


def _intent_duplicate(intents_data, source_keys, norm_title):
    for intent in intents_data["intents"]:
        if set(source_keys) & set(intent["source_keys"]):
            return intent, "source_overlap"
    for intent in intents_data["intents"]:
        if titles_match(norm_title, intent["normalized_title"]):
            return intent, "normalized_title"
    return None, None


def _ensure_gate(dws, cache):
    if not cache.get("checked"):
        cache["checked"] = True
        try:
            dws.verify_create_gate()
            cache["blocked"] = None
        except GateBlocked as exc:
            reason = exc.reason if exc.reason in (
                "user_confirmation_required", "confirmation_gate_unverified") else "confirmation_gate_unverified"
            cache["blocked"] = reason
        except Exception:
            cache["blocked"] = "confirmation_gate_unverified"
    return cache.get("blocked")


def _search_duplicate(dws, title):
    try:
        rows = dws.search_todos(title)
    except DedupeUnverified:
        return "unverified", None
    except Exception:
        return "unverified", None
    if not isinstance(rows, list):
        return "unverified", None
    for row in rows:
        if (not isinstance(row, dict)
                or not isinstance(row.get("title"), str) or not row["title"].strip()
                or not isinstance(row.get("task_id"), str) or not row["task_id"].strip()
                or type(row.get("done")) is not bool):
            return "unverified", None
        if titles_match(title, row["title"]):
            return "duplicate", row["task_id"]
    return "unique", None


def _resolve_self_user_id(source, bundle):
    if isinstance(bundle, dict):
        value = bundle.get("self_user_id")
        if isinstance(value, str) and value.strip():
            return value.strip()
    for name in ("self_user_id", "self_id", "executor_id", "user_id"):
        if hasattr(source, name):
            value = getattr(source, name)
            if callable(value):
                value = value()
            if isinstance(value, str) and value.strip():
                return value.strip()
    raise ValueError("self identity unavailable")


def _outcome_base(suggestion, eligibility):
    return {
        "op": suggestion.get("op") if isinstance(suggestion, dict) else None,
        "eligible": eligibility["eligible"],
        "eligibility_reason": eligibility["reason"],
        "source_keys": eligibility.get("source_keys", []),
        "status": "suggestion",
        "dedupe": False,
        "duplicate_reason": None,
        "manual_task_id": None,
        "reason": None,
        "create_attempted": False,
        "task_id": None,
        "due_passed": False,
    }


def _process_autocreate(suggestions, snapshot, metadata, intents_data, directory,
                        scope_hash, dws, self_id_provider, *, apply):
    cache = {"checked": False, "blocked": None}
    outcomes = []
    for suggestion in suggestions:
        eligibility = evaluate_eligibility(suggestion, snapshot, metadata)
        outcome = _outcome_base(suggestion, eligibility)
        if not eligibility["eligible"] or suggestion.get("op") != "add":
            outcomes.append(outcome)
            continue
        item = suggestion["item"]
        title = item["action"]
        try:
            due = precise_due(item.get("due"))
        except ValueError:
            outcome.update(status="blocked", reason="invalid_due")
            outcomes.append(outcome)
            continue
        try:
            norm_title = normalize_title(title)
        except ValueError:
            outcome.update(status="blocked", reason="invalid_title")
            outcomes.append(outcome)
            continue
        if (title.strip().startswith("-")
                or any(ord(ch) < 32 or 127 <= ord(ch) <= 159 for ch in title)):
            outcome.update(status="blocked", reason="invalid_title")
            outcomes.append(outcome)
            continue
        protected = PROTECTED_SOURCE_KEY in eligibility["source_keys"] or any(
            isinstance(metadata.get(source_id), dict)
            and metadata[source_id].get("group") == REJUDGE_TARGET["group"]
            and metadata[source_id].get("message_id") == REJUDGE_TARGET["message_id"]
            for source_id in eligibility.get("source_ids", []))
        if protected:
            outcome.update(
                status="duplicate",
                dedupe=True,
                duplicate_reason="protected_manual_task",
                manual_task_id=MANUAL_TASK_ID,
            )
            outcomes.append(outcome)
            continue
        local_intent, local_reason = _intent_duplicate(
            intents_data, eligibility["source_keys"], norm_title)
        if local_intent is not None:
            outcome.update(
                status="duplicate",
                dedupe=True,
                duplicate_reason="local_intent",
                reason="local_intent_" + str(local_reason),
            )
            outcomes.append(outcome)
            continue
        blocked = _ensure_gate(dws, cache)
        if blocked:
            outcome.update(status="blocked", reason=blocked)
            outcomes.append(outcome)
            continue
        search_status, duplicate_task = _search_duplicate(dws, title)
        if search_status == "unverified":
            outcome.update(status="blocked", reason="dedupe_unverified")
            outcomes.append(outcome)
            continue
        if search_status == "duplicate":
            outcome.update(
                status="duplicate",
                dedupe=True,
                duplicate_reason="dws_title_duplicate",
                task_id=duplicate_task,
            )
            outcomes.append(outcome)
            continue
        try:
            executor_id = self_id_provider()
        except Exception:
            outcome.update(status="blocked", reason="identity_unavailable")
            outcomes.append(outcome)
            continue
        if not apply:
            outcome.update(status="preview_eligible")
            outcomes.append(outcome)
            continue
        if directory is None:
            outcome.update(status="blocked", reason="state_dir_unavailable")
            outcomes.append(outcome)
            continue
        directory = Path(directory)
        if not directory.exists() or directory.is_symlink() or directory.stat().st_mode & 0o077:
            outcome.update(status="blocked", reason="state_dir_unavailable")
            outcomes.append(outcome)
            continue
        intent = {
            "source_keys": sorted(set(eligibility["source_keys"])),
            "title": title,
            "normalized_title": norm_title,
            "status": "pending_create",
            "task_id": None,
            "reason": None,
        }
        intents_data["intents"].append(intent)
        _save_intents(directory, intents_data)
        outcome["create_attempted"] = True
        outcome["due_passed"] = due is not None
        try:
            created = dws.create_todo(
                title, executor_id, due=due, self_executor_id=executor_id)
            if (not isinstance(created, dict)
                    or not isinstance(created.get("task_id"), str)
                    or not created["task_id"].strip()):
                raise CreateMalformed("create_response_malformed")
            task_id = created["task_id"].strip()
        except GateBlocked as exc:
            intent["status"] = "gate_blocked"
            intent["reason"] = exc.reason
            _save_intents(directory, intents_data)
            outcome.update(status="blocked", reason=exc.reason)
            outcomes.append(outcome)
            continue
        except CreateUncertain as exc:
            intent["status"] = "create_uncertain"
            intent["reason"] = exc.reason if exc.reason in ("timeout", "transport", "command_failed", "non_json", "non_object") else "transport"
            _save_intents(directory, intents_data)
            outcome.update(status="blocked", reason="create_uncertain")
            outcomes.append(outcome)
            continue
        except CreateMalformed:
            intent["status"] = "malformed_response"
            intent["reason"] = "malformed_response"
            _save_intents(directory, intents_data)
            outcome.update(status="blocked", reason="malformed_response")
            outcomes.append(outcome)
            continue
        except Exception:
            intent["status"] = "create_uncertain"
            intent["reason"] = "create_exception"
            _save_intents(directory, intents_data)
            outcome.update(status="blocked", reason="create_uncertain")
            outcomes.append(outcome)
            continue
        intent["status"] = "created_unverified"
        intent["task_id"] = task_id
        _save_intents(directory, intents_data)
        outcome["task_id"] = task_id
        try:
            readback = dws.get_todo(task_id, expected_executor_id=executor_id)
        except Exception as exc:
            reason = ("readback_executor_mismatch" if isinstance(exc, TodoReadError)
                      and str(exc) == "todo_get_executor_mismatch" else "readback_failed")
            intent["status"] = "unverified"
            intent["reason"] = reason
            _save_intents(directory, intents_data)
            outcome.update(status="unverified", reason=reason)
            outcomes.append(outcome)
            continue
        task_match = isinstance(readback, dict) and isinstance(readback.get("task_id"), str) \
            and readback["task_id"] == task_id
        try:
            title_match = (isinstance(readback, dict)
                           and isinstance(readback.get("title"), str)
                           and normalize_title(readback["title"]) == norm_title)
        except ValueError:
            title_match = False
        done_ok = isinstance(readback, dict) and readback.get("done") is False
        executors = readback.get("executor_ids") if isinstance(readback, dict) else None
        self_only = isinstance(executors, list) and executors == [executor_id]
        if task_match and title_match and done_ok and self_only:
            intent["status"] = "verified"
            intent["reason"] = None
            _save_intents(directory, intents_data)
            outcome.update(status="verified", reason=None)
        else:
            if not task_match:
                reason = "readback_task_mismatch"
            elif not title_match:
                reason = "readback_title_mismatch"
            elif not done_ok:
                reason = "readback_done_mismatch"
            else:
                reason = "readback_executor_mismatch"
            intent["status"] = "unverified"
            intent["reason"] = reason
            _save_intents(directory, intents_data)
            outcome.update(status="unverified", reason=reason)
        outcomes.append(outcome)
    return outcomes


def run(directory, source=None, ask=None, dws=None, now=None):
    directory = _prepare_private_directory(directory)
    with (directory / "lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        source = source if source is not None else importlib.import_module("integrations.autocreate_sources")
        use_integrations = ask is None
        dws = dws if dws is not None else AutocreateDws()
        scope_value = source.scope()
        if not isinstance(scope_value, str) or not scope_value.strip():
            raise ValueError("invalid scope")
        scope_hash = digest(scope_value)
        end = int(time.time() * 1000) if now is None else now
        if type(end) is not int or end < 0:
            raise ValueError("invalid clock")
        state_path = directory / "state.json"
        intents_path = directory / "intents.json"
        if not state_path.exists():
            if intents_path.exists():
                raise ValueError("intents without state")
            atomic_save(state_path, {
                "version": 1,
                "scope": scope_hash,
                "cursor": end,
                "seen": {},
                "batches": [],
            })
            return "initialized"
        state = strict_json(state_path.read_text(encoding="utf-8"))
        if not _valid_state(state, scope_hash):
            raise ValueError("invalid state or changed scope")
        intents_data = _read_intents(intents_path, scope_hash)
        store = None
        if use_integrations:
            from integrations.case_store import CaseStore
            store = CaseStore(directory, scope_hash)
            for batch in state['batches']:
                store.record(batch)
        start = state["cursor"]
        if end < start:
            raise ValueError("clock moved backwards")
        if end == start:
            return "empty window"
        bundle = source.collect(start, end)
        snapshot, metadata = _validate_bundle(bundle)
        unseen = {}
        seen = dict(state["seen"])
        for alias, text in snapshot["sources"].items():
            key_hash, text_hash = digest(alias), digest(text)
            if key_hash in seen:
                if seen[key_hash] != text_hash:
                    raise ValueError("source ID reused with different text")
            else:
                unseen[alias] = text
                seen[key_hash] = text_hash
        if unseen:
            safe = {"me": "本人", "items": {}, "sources": dict(unseen)}
            if not _valid_snapshot(safe):
                raise ValueError("invalid snapshot")
            unseen_metadata = {alias: metadata[alias] for alias in unseen}
            if use_integrations:
                from integrations.lookup_provider import make_lookup
                lookup = make_lookup(unseen_metadata, source, dws, store)
                response = direct_readonly.ask_candidate(safe, lookup=lookup)
            else:
                response = ask(safe)
            if not isinstance(response, dict) or set(response) not in ({"suggestions"}, {"suggestions", "relations"}):
                raise ValueError("invalid model response")
            relations = response.get('relations', [])
            if not use_integrations and relations:
                raise ValueError('unverified relations')
            checked = direct_work.preview({"snapshot": safe, "suggestions": response["suggestions"]})
            if checked["unreferenced_source_ids"]:
                raise ValueError("unreferenced sources")
            source_map = {alias: unseen_metadata[alias]["source_key"] for alias in unseen}

            def self_id_provider():
                return _resolve_self_user_id(source, bundle)

            outcomes = _process_autocreate(
                checked["suggestions"], safe, unseen_metadata, intents_data,
                directory, scope_hash, dws, self_id_provider, apply=True,
            )
            state["batches"].append({
                "start": start,
                "end": end,
                "snapshot": safe,
                "item_ids": {},
                "source_ids": source_map,
                "suggestions": checked["suggestions"],
                "autocreate": outcomes,
                "relations": relations,
            })
        if source.scope() != scope_value:
            raise ValueError("scope changed during collection")
        state["seen"] = seen
        state["cursor"] = end
        atomic_save(state_path, state)
        if store is not None and unseen:
            store.record(state['batches'][-1])
        return "processed"


def _state_snapshot(directory):
    if directory is None:
        return None, None
    path = Path(directory) / "state.json"
    if not path.exists():
        return None, None
    try:
        raw = path.read_bytes()
        state = strict_json(raw.decode("utf-8"))
        cursor = state.get("cursor") if isinstance(state, dict) and type(state.get("cursor")) is int else None
        return cursor, hashlib.sha256(raw).hexdigest()
    except Exception:
        return None, "unreadable-state"


def _intents_snapshot(directory):
    if directory is None:
        return None
    path = Path(directory) / "intents.json"
    if not path.exists():
        return None
    try:
        return hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError:
        return "unreadable-intents"


def _public_outcome(outcome):
    keys = ("op", "eligible", "eligibility_reason", "source_keys", "status",
            "dedupe", "duplicate_reason", "manual_task_id", "reason", "create_attempted", "due_passed")
    return {key: outcome.get(key) for key in keys}


def rejudge(directory=None, *, apply=False, source=None, ask=None, dws=None):
    """Preview/apply the fixed ONE historical protected message; never touches cursor/seen/batches."""
    directory = Path(directory) if directory is not None else None
    source = source if source is not None else importlib.import_module("integrations.autocreate_sources")
    ask = ask if ask is not None else direct_readonly.ask_candidate
    dws = dws if dws is not None else AutocreateDws()
    before_cursor, before_state = _state_snapshot(directory)
    before_intents = _intents_snapshot(directory)
    summary = {
        "ok": False,
        "mode": "apply" if apply else "preview",
        "error": None,
        "executed": False,
        "created": 0,
        "cursor_unchanged": False,
        "state_touched": False,
        "state_untouched": False,
        "manual_task_id": MANUAL_TASK_ID,
        "target": {
            "source_key": PROTECTED_SOURCE_KEY,
            "marker": REJUDGE_TARGET["marker"],
        },
        "suggestions": [],
        "eligibility": {"total": 0, "eligible": 0, "results": []},
        "dedupe": {
            "duplicate": False,
            "reason": None,
            "manual_task_id": MANUAL_TASK_ID,
        },
        "duplicate": False,
        "reason": None,
    }
    try:
        exact_target = {key: REJUDGE_TARGET[key]
                        for key in ("group", "message_id", "timestamp_ms", "marker")}
        bundle = source.collect_exact(exact_target)
        snapshot, metadata = _validate_bundle(bundle)
        if len(snapshot["sources"]) != 1 or len(metadata) != 1:
            raise ValueError("target bundle not unique")
        alias = next(iter(snapshot["sources"]))
        meta = metadata[alias]
        if (meta["source_key"] != PROTECTED_SOURCE_KEY
                or meta["group"] != REJUDGE_TARGET["group"]
                or meta["message_id"] != REJUDGE_TARGET["message_id"]
                or abs(meta["time"] - REJUDGE_TARGET["timestamp_ms"]) > EXACT_WINDOW_MS):
            raise ValueError("target mismatch")
        if REJUDGE_TARGET["marker"] not in snapshot["sources"][alias]:
            raise ValueError("target marker missing")
        response = ask(snapshot)
        if not isinstance(response, dict) or set(response) != {"suggestions"}:
            raise ValueError("invalid model response")
        checked = direct_work.preview({"snapshot": snapshot, "suggestions": response["suggestions"]})
        if checked["unreferenced_source_ids"]:
            raise ValueError("unreferenced sources")
        if directory is not None:
            intents_data = _read_intents(directory / "intents.json", scope_hash=None)
            if intents_data is None:
                intents_data = {"version": 1, "scope": "rejudge-preview", "intents": []}
        else:
            intents_data = {"version": 1, "scope": "rejudge-preview", "intents": []}
        scope_hash = intents_data.get("scope", "rejudge-preview")

        def self_id_provider():
            return _resolve_self_user_id(source, bundle)

        outcomes = _process_autocreate(
            checked["suggestions"], snapshot, metadata, intents_data,
            directory, scope_hash, dws, self_id_provider, apply=apply,
        )
        summary["ok"] = True
        summary["suggestions"] = [_public_outcome(outcome) for outcome in outcomes]
        summary["eligibility"] = {
            "total": len(outcomes),
            "eligible": sum(1 for outcome in outcomes if outcome.get("eligible")),
            "results": [
                {"index": index, "eligible": outcome.get("eligible"),
                 "reason": outcome.get("eligibility_reason")}
                for index, outcome in enumerate(outcomes)
            ],
        }
        # The rejudge target is permanently bound to the protected manual task.
        summary["dedupe"] = {
            "duplicate": True,
            "reason": "protected_manual_task",
            "manual_task_id": MANUAL_TASK_ID,
        }
        summary["duplicate"] = True
        summary["reason"] = "protected_manual_task"
        summary["executed"] = any(outcome.get("create_attempted") for outcome in outcomes)
        summary["created"] = sum(1 for outcome in outcomes if outcome.get("status") == "verified")
        after_cursor, after_state = _state_snapshot(directory)
        after_intents = _intents_snapshot(directory)
        summary["cursor_unchanged"] = (before_cursor == after_cursor and before_state == after_state)
        state_untouched = (before_state == after_state and before_intents == after_intents)
        summary["state_untouched"] = state_untouched
        summary["state_touched"] = not state_untouched
    except Exception as exc:
        summary["ok"] = False
        summary["error"] = "rejudge_failed"
        after_cursor, after_state = _state_snapshot(directory)
        after_intents = _intents_snapshot(directory)
        summary["cursor_unchanged"] = (before_cursor == after_cursor and before_state == after_state)
        state_untouched = (before_state == after_state and before_intents == after_intents)
        summary["state_untouched"] = state_untouched
        summary["state_touched"] = not state_untouched
    return summary


def _run_from_environment():
    directory = os.environ.get("STATE_DIRECTORY")
    if not directory or ":" in directory:
        raise ValueError("private STATE_DIRECTORY required")
    return run(directory)


def _safe_diagnostic(exc):
    exception_type = type(exc)
    name = exception_type.__name__ if exception_type.__module__ == "builtins" else "Exception"
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", name):
        name = "Exception"
    allowed = {}
    for filename in ("autocreate.py", "autocreate_sources.py", "autocreate_dws.py",
                     "direct_readonly.py", "direct_work.py", "worklist.py", "direct_sources.py"):
        allowed[str(ROOT / "integrations" / filename)] = filename
    location = None
    tb = exc.__traceback__
    while tb is not None:
        filename = allowed.get(tb.tb_frame.f_code.co_filename)
        if filename:
            location = filename + ":" + str(tb.tb_lineno)
        tb = tb.tb_next
    detail = direct_readonly.protocol_diagnostic(exc)
    return ("autocreate failed: " + name + (" " + location if location else "")
            + (" [" + detail + "]" if detail else ""))


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    if not argv or argv == ["run"]:
        try:
            print(_run_from_environment())
            return 0
        except Exception as exc:
            print(_safe_diagnostic(exc), file=sys.stderr)
            return 1
    if argv[0] == "rejudge":
        rest = argv[1:]
        if rest not in ([], ["--apply"]):
            print(json.dumps({"ok": False, "error": "invalid_arguments",
                              "executed": False, "cursor_unchanged": True},
                             ensure_ascii=False, separators=(",", ":")))
            return 2
        apply = rest == ["--apply"]
        directory = os.environ.get("STATE_DIRECTORY")
        if directory is not None and (not directory or ":" in directory):
            print(json.dumps({"ok": False, "error": "invalid_state_directory",
                              "executed": False, "cursor_unchanged": True},
                             ensure_ascii=False, separators=(",", ":")))
            return 2
        try:
            summary = rejudge(directory if directory else None, apply=apply)
            print(json.dumps(summary, ensure_ascii=False, separators=(",", ":")))
            return 0 if summary.get("ok") else 1
        except Exception:
            print(json.dumps({"ok": False, "error": "rejudge_failed",
                              "executed": False, "cursor_unchanged": True},
                             ensure_ascii=False, separators=(",", ":")))
            return 1
    print(json.dumps({"ok": False, "error": "invalid_arguments",
                      "executed": False, "cursor_unchanged": True},
                     ensure_ascii=False, separators=(",", ":")))
    return 2


if __name__ == "__main__":
    sys.exit(main())
