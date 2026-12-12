"""Historical helpers retained outside the production scan entry."""
from __future__ import annotations

from jev_v2 import JevV2Resolver
from llm_adapter import (  # noqa: E402
    CommandLlmResolver,
    DateRoleFallbackResolver,
    DeepSeekLlmResolver,
    HermesCodexLlmResolver,
    JevResolver,
    LlmError,
    SemanticFallbackResolver,
    TitleFieldResolver,
    _message_mention_names,
    _redact_jev_text,
    build_semantic_fallback_resolver,
    build_semantic_fallback_context,
    build_title_field_context,
    validate_semantic_fallback_result,
    validate_title_field_result,
    validate_date_role_fallback_result,
)
from event_scan_runtime import DwsClient, WorkQueryAdapter, plan_batch, read_all
from rule_first import classify_rule_first
from historical_todo_patterns import historical_evidence
from event_source_evidence import _source_file_titles
from event_source_evidence import _is_attachment_only_source
from event_source_evidence import _resource_refs_contain_file
from event_source_evidence import _source_reference_ids
from event_source_evidence import _file_title_matches_notice
from event_inspection_rules import _INSPECTION_CONTEXT_RE
from event_inspection_rules import _RETRIEVAL_INSTRUCTION_RE
from event_inspection_rules import _clean_inspection_item
from event_inspection_rules import _retrieval_instruction
from event_inspection_rules import _terminal_update_applies_to_managed_item
from event_inspection_rules import _unfinished_inspection_status
from event_scan_runtime import (
    ACTION_TERMS,
    Any,
    CHINA_TZ,
    Sequence,
    WORKGROUP_COVERAGE_TERMS,
    _SAFE_JEV_TRANSPORT_CATEGORIES,
    _SAFE_RESOLVER_CODES,
    _as_text,
    _at_names,
    _local_datetime,
    _self_assignment,
    datetime,
    extract_due_candidates,
    hashlib,
    json,
    math,
    re,
)


def _safe_resolver_failure(exc: BaseException) -> dict[str, str]:
    """Reduce resolver failures to a stable code and coarse failure stage."""
    try:
        raw = str(exc)
    except Exception:
        raw = ""
    code_prefix = raw.split(":", 1)[0]
    if code_prefix.lower() not in _SAFE_RESOLVER_CODES:
        code = "resolver_error"
    else:
        code = code_prefix.lower()

    if any(marker in code for marker in (
        "transport", "runtime_failed", "runtime_initialization_failed", "command_failed",
        "api_key_unavailable", "runtime_unavailable",
    )) or isinstance(exc, (TimeoutError, OSError)):
        stage = "transport"
    elif any(marker in code for marker in (
        "schema", "non_json", "invalid_response", "answer_schema", "missing_response",
        "runtime_incomplete",
    )) or isinstance(exc, (json.JSONDecodeError,)):
        stage = "schema"
    elif code == "resolver_error" and isinstance(exc, RuntimeError):
        stage = "transport"
    else:
        stage = "validation"
    failure = {"code": code, "stage": stage}
    if code == "jev_transport_failed":
        category = raw.partition(":")[2]
        if category in _SAFE_JEV_TRANSPORT_CATEGORIES:
            failure["transport_category"] = category
    return failure

def _has_substantive_jev_text(value: Any) -> bool:
    text = _as_text(value)
    text = re.sub(r"\[文件\][^\n]*|\[图片消息\][^\n]*|\[附件\][^\n]*", "", text, flags=re.I)
    text = re.sub(r"\b(?:fileId|mediaId)\s*[:=]\s*\S+", "", text, flags=re.I)
    text = re.sub(r"https?://\S+|<[^>]*>|\[[^\]]*\]\([^)]*\)", "", text)
    return bool(re.sub(r"[\s\W_]+", "", text, flags=re.UNICODE))

ARRIVED_CONTEXT_LIMIT = 128

ARRIVED_NOTICE_MAX_CONVERSATION_GAP = 12

ARRIVED_NOTICE_MAX_AGE_SECONDS = 30 * 60

CAUSAL_NOTICE_MAX_AGE_SECONDS = 120

CONTEXT_FOLLOWUP_MAX_AGE_SECONDS = 7 * 24 * 60 * 60

def _verified_message_sender(event: dict[str, Any], self_user: dict[str, Any]) -> bool:
    """Trust only the independently supplied message-sender namespace identity."""
    expected = _as_text(self_user.get("message_sender_id"))
    actual = _as_text(event.get("sender_id"))
    return bool(expected and actual and expected == actual)

def _explicit_managed_workgroup_scope(text: str) -> bool:
    """Use only current-workgroup terms already recognized by the local router."""
    return any(term in text for term in WORKGROUP_COVERAGE_TERMS)

def _has_explicit_other_assignment(event: dict[str, Any], self_user: dict[str, Any]) -> bool:
    """Detect a directly named other-person assignment that fallback cannot reauthorize."""
    names = _at_names(event)
    self_name = _as_text(self_user.get("name") or self_user.get("display_name"))
    text = str(event.get("text") or event.get("content") or "")
    cues = ("负责", "完成", "落实", "开展", "核查", "检查", "整改", "反馈", "报送", "确认", "处理")
    for name in names:
        if not name or name == self_name:
            continue
        target = re.escape(name)
        direct = re.search(
            rf"@\s*{target}(?:\s*\([^)]*\))?[^。！？；;\n]{{0,32}}", text
        )
        reverse = re.search(
            rf"(?:请|由|交由|安排给)[^。！？；;\n]{{0,16}}@\s*{target}", text
        )
        if (direct and any(cue in direct.group(0) for cue in cues)) or reverse:
            return True
    # Source text can retain a literal @name even when structured participant
    # identity is missing. Treat an action next to that unresolved mention as
    # unavailable assignment authority, without trying to resolve the name.
    for mention in re.finditer(r"@(?!(?:所有人|全体成员|全体|all\b|everyone\b))", text, re.I):
        following = text[mention.end():]
        if self_name and following.startswith(self_name):
            continue
        clause = re.split(r"[。！？；;\n]", text[mention.start():], maxsplit=1)[0][:80]
        if any(cue in clause for cue in cues):
            return True
    return False

_SCOPE_ACTION_TERMS = (
    *(term for term in ACTION_TERMS if term not in {"请", "需要"}),
    "填报",
    "填写",
)

def _instruction_clause_scope(
    event: dict[str, Any], self_user: dict[str, Any]
) -> str:
    """Classify recipient scope only inside bounded, prospective action clauses."""
    text = _as_text(event.get("text") or event.get("content"))
    evidence: set[str] = set()
    for clause in re.split(r"[，,。！？!?；;\n]", text):
        clause = clause.strip()
        if not clause:
            continue
        action_matches = [
            match
            for term in _SCOPE_ACTION_TERMS
            for match in re.finditer(re.escape(term), clause)
        ]
        first_action = min((match.start() for match in action_matches), default=None)
        bounded_event = dict(event, text=clause)
        direct_self, self_basis = _self_assignment(bounded_event, self_user)
        direct_other = _has_explicit_other_assignment(bounded_event, self_user)
        if first_action is None:
            continue

        group_target = bool(
            first_action is not None
            and any(
                (position := clause.find(term)) >= 0 and position < first_action
                for term in WORKGROUP_COVERAGE_TERMS
            )
        )

        if direct_self:
            # Role aliases and plain-name references only count as recipients
            # when they occur before the action, rather than in its object.
            self_position_candidates = [
                position
                for value in (self_user.get("name"),)
                if value
                for position in [clause.find(_as_text(value))]
                if position >= 0
            ]
            if self_basis == "role_alias":
                self_position_candidates.extend(
                    position
                    for term in ("各总库工班长", "总库工班长")
                    if (position := clause.find(term)) >= 0
                )
            if self_position_candidates and first_action is not None and min(self_position_candidates) > first_action:
                direct_self = False
            elif self_basis == "self_and_workgroup_reference" and not group_target:
                direct_self = False

        if direct_other and group_target and first_action is not None:
            # A named person after a workgroup action is a handoff recipient
            # unless the clause gives that person a separate action as well.
            mentions = list(re.finditer(r"@\s*[^\s,，;；。！？!?、]+", clause))
            if mentions and all(
                mention.start() > first_action
                and not any(action.start() > mention.end() for action in action_matches)
                for mention in mentions
            ):
                direct_other = False

        if direct_self:
            evidence.add("self")
        if group_target:
            evidence.add("workgroup")
        if direct_other:
            evidence.add("other")

    if "other" in evidence and ("self" in evidence or "workgroup" in evidence):
        return "ambiguous"
    if "other" in evidence:
        return "outside_scope"
    if "self" in evidence or "workgroup" in evidence:
        return "eligible"
    return "unresolved"

_WIDE_CREATE_ACTION_TERMS = frozenset(
    {*(term for term in _SCOPE_ACTION_TERMS if term not in {"请", "需要"}), "发我", "发给我", "告知我"}
)

_WIDE_CREATE_ROLE_ALIASES = frozenset(
    {"工班长", "各工班长", "总库工班长", "各总库工班长"}
)

_WIDE_CREATE_GENERIC_MENTIONS = frozenset(
    {"所有人", "全体", "全体人员", "全体成员", "all", "everyone"}
)

_WIDE_CREATE_BLOCKED_REASONS = frozenset({
    "source_already_processed", "business_already_processed", "test_message",
    "completion_report", "completion_report_with_followup", "acknowledgement_only",
    "no_action_signal", "self_authored_notice", "self_authored_pure_person_mention",
    "self_notice_supporting_artifact", "contextual_retrieval_context_unresolved",
    "contextual_retrieval_partial", "thread_context_incomplete",
    "jev_v2_thread_item_update_requires_review", "jev_existing_item_state_requires_review",
    "jev_v2_thread_supplement_unmatched", "business_candidate_pool_overflow",
    "business_candidate_query_incomplete", "business_search_incomplete",
    "business_duplicate_requires_review", "business_candidate_no_match_requires_review",
    "business_claim_duplicate_unverified", "business_claim_source_action_missing",
    "business_duplicate_source_link_unavailable", "business_duplicate_source_link_failed",
    "cross_group_source_possible_duplicate", "attachment_task_title_unresolved",
    "composite_parent_plan_incomplete", "composite_child_recovery_incomplete",
    "composite_child_actions_incomplete", "manual_assignment_required",
    "confirmed_assignment_contract_invalid", "confirmed_area_handover_unverified",
    "authoritative_hazardous_waste_owner_unavailable", "external_executor_identity_lookup_failed",
    "writer_extension_contract_unsupported", "durable_create_claim_missing_action_id",
})

_WIDE_CREATE_SOURCE_WARNINGS = frozenset({
    "source_truncated", "jev_source_truncated", "attachment_content_unavailable",
    "self_authorship_unverified", "self_authored_requires_review", "identity_unverified",
    "source_identity_unverified", "workgroup_scope_unconfirmed",
})

_REVIEW_PERSONAL_PROTECTED_REASONS = frozenset({
    "source_already_processed", "business_already_processed", "test_message",
    "completion_report", "completion_report_with_followup", "acknowledgement_only",
    "no_action_signal", "writer_unavailable", "writer_extension_contract_unsupported",
    "assignment_audit_persistence_failed", "durable_create_claim_missing_action_id",
    "create_outcome_unknown", "create_link_outcome_unknown",
    "external_task_link_unconfirmed", "action_status_write_unconfirmed",
    "source_comment_outcome_unknown", "todo_readback_task_id_mismatch",
    "todo_readback_mismatch", "linked_task_readback_ambiguous",
    "linked_task_readback_unverified", "business_claim_duplicate_unverified",
    "business_claim_source_action_missing", "business_duplicate_source_link_unavailable",
    "business_duplicate_source_link_failed", "history_event_identity_unavailable",
    "history_event_scope_missing", "history_not_complete_or_valid",
    "history_event_not_in_complete_scan", "history_event_time_invalid",
})

_WIDE_CREATE_OTHER_ASSIGNMENT_RE = re.compile(
    r"(?:其他(?:岗位|人员|同事)|由\s*(?!我\b|本人\b)[^，,；;。！？!?\n]{1,16}"
    r"(?:负责|完成|处理|核对|提交|反馈)|交由\s*[^，,；;。！？!?\n]{1,16})"
)

_WIDE_CREATE_NUMBER_PREFIX_RE = re.compile(
    r"^\s*(?:(?:第[一二三四五六七八九十百]+条)|(?:[1-9][0-9]*\s*[、.)]))\s*"
)

def _wide_create_clauses(source_text: str) -> list[str]:
    """Split only at sentence/ordinal boundaries; commas stay in one task."""
    text = str(source_text or "")
    parts = re.split(
        r"(?<=[；;。！？!?\n])|(?=第[一二三四五六七八九十百]+条\s*)|(?=[1-9][0-9]*\s*[、.)])",
        text,
    )
    return [part.strip(" \t\r\n；;。！？!?") for part in parts if part.strip(" \t\r\n；;。！？!?")]

def _wide_create_mention_is_self_or_role(label: str, self_name: str) -> bool:
    compact = re.sub(r"\s+", "", str(label or "")).strip("()（）")
    return bool(
        compact
        and (compact == self_name or compact in _WIDE_CREATE_ROLE_ALIASES
             or compact.casefold() in _WIDE_CREATE_GENERIC_MENTIONS)
    )

def _wide_create_clause_scope(
    clause: str,
    event: dict[str, Any],
    self_user: dict[str, Any],
    plan: dict[str, Any],
) -> str:
    """Classify one clause without allowing a later named recipient to leak in."""
    text = str(clause or "").strip()
    self_name = _as_text(self_user.get("name"))
    if _WIDE_CREATE_OTHER_ASSIGNMENT_RE.search(text):
        return "other"
    action_positions = [
        match.start()
        for term in _WIDE_CREATE_ACTION_TERMS
        for match in re.finditer(re.escape(term), text)
    ]
    if not action_positions:
        return "none"
    first_action = min(action_positions)
    mention_matches = list(re.finditer(
        r"@\s*(各总库工班长|总库工班长|各工班长|工班长|所有人|全体人员|全体成员|全体|all|everyone|[^\s,，；;。！？!?、:：]+)",
        text,
        flags=re.IGNORECASE,
    ))
    role_positions = [
        match.start() for match in mention_matches
        if re.sub(r"\s+", "", match.group(1)).strip("()（）") in _WIDE_CREATE_ROLE_ALIASES
    ]
    first_role = min(role_positions) if role_positions else None
    for match in mention_matches:
        label = match.group(1)
        if _wide_create_mention_is_self_or_role(label, self_name):
            continue
        # A named co-mention after the trusted role/self mention is treated as
        # CC unless the source explicitly makes that person the executor.
        label_compact = re.sub(r"\s+", "", label).strip("()（）")
        direct_assignment = bool(
            re.search(
                rf"(?:由|交由|安排给|指定|仅由|让)\s*@?\s*{re.escape(label_compact)}",
                text,
            )
            or re.search(
                rf"@\s*{re.escape(label_compact)}\s*(?:负责|执行|完成|核对|提交|处理|反馈|报送|落实)",
                text,
            )
        )
        if direct_assignment or first_role is None or first_role > first_action:
            return "other"
    planned_names = {
        _as_text(value)
        for value in (
            *(plan.get("routed_executor_names") or []),
            *(plan.get("executor_names") or []),
        )
        if _as_text(value)
    }
    if planned_names - {self_name}:
        return "other"
    direct_self, _ = _self_assignment(dict(event, text=text, raw_payload={}), self_user)
    role_mention = bool(role_positions)
    # A generic role mention is accepted only under the explicit self-only
    # runtime policy. It never authorizes another person or a group send.
    if direct_self or role_mention:
        return "self"
    if any(term in text[:first_action] for term in WORKGROUP_COVERAGE_TERMS):
        return "self" if _instruction_clause_scope(dict(event, text=text), self_user) == "eligible" else "other"
    return "unresolved"

def _wide_create_title(clause: str, self_user: dict[str, Any]) -> str | None:
    """Build a title solely by removing recipient/presentation syntax."""
    title = _WIDE_CREATE_NUMBER_PREFIX_RE.sub("", str(clause or "")).strip()
    self_name = _as_text(self_user.get("name"))
    title = re.sub(r"\*{1,3}", "", title)
    title = re.sub(r"@\s*(?:工班长|各工班长|总库工班长|各总库工班长)(?:\([^)]*\)|（[^）]*）)?", "", title)
    if self_name:
        title = re.sub(r"@\s*" + re.escape(self_name) + r"(?:\([^)]*\)|（[^）]*）)?", "", title)
    title = re.sub(r"@\s*[^\s,，；;。！？!?、:：]+(?:\([^)]*\)|（[^）]*）)?", "", title)
    title = re.sub(r"^(?:通知|工作安排|请注意)\s*[:：]?\s*", "", title)
    title = re.sub(r"^(?:请|麻烦|烦请|提醒一下)\s*", "", title)
    title = re.sub(r"\s+", " ", title).strip(" ：:，,；;")
    if (
        not title or len(title) > 80 or "请知悉" in title
        or re.search(r"(?:转发供了解|仅供参考|不用(?:再)?处理|无需处理|已完成|已经完成|完成了)$", title)
    ):
        return None
    if not any(term in title for term in _WIDE_CREATE_ACTION_TERMS):
        return None
    if not re.search(r"[\u3400-\u9fffA-Za-z0-9]", title):
        return None
    return title

def _wide_create_due(
    event: dict[str, Any],
    selected_clause: str,
    date_candidates: Sequence[dict[str, Any]],
) -> tuple[str | None, str | None, str]:
    """Use one source date only; absence/ambiguity intentionally stays undated."""
    source = _as_text(event.get("text") or event.get("content"))
    try:
        run_day = _local_datetime(event.get("create_time")).date() if event.get("create_time") else datetime.now(CHINA_TZ).date()
        reference = _local_datetime(event.get("create_time")).replace(tzinfo=CHINA_TZ) if event.get("create_time") else None
        try:
            candidates = extract_due_candidates(
                source, run_day, include_context=True, reference_time=reference
            )
        except TypeError:
            # Recovery's older parser has the same source-date contract but no
            # reference_time keyword; explicit Gregorian dates remain bounded.
            candidates = extract_due_candidates(source, run_day, include_context=True)
    except (TypeError, ValueError):
        return None, None, "source_date_parse_failed"
    if not candidates:
        return None, None, "not_verified"
    selected: list[dict[str, Any]] = []
    selected_normalized = re.sub(r"\*+", "", selected_clause).strip()
    for candidate in candidates:
        span = _as_text(candidate.get("source_span"))
        span_normalized = re.sub(r"\*+", "", span).strip()
        if span_normalized and (
            span_normalized in selected_normalized or selected_normalized in span_normalized
        ):
            selected.append(candidate)
    if len(selected) != 1:
        return None, None, "ambiguous_source_date"
    candidate = selected[0]
    due_date = _as_text(candidate.get("due_date")) or None
    due_iso = _as_text(candidate.get("due_iso")) or None
    if not due_date or not due_iso:
        return None, None, "source_date_unverified"
    # A source's explicit noon is stronger than the parser's default 18:00;
    # never manufacture a date when the source did not provide one.
    if re.search(r"(?:中午|12\s*[:：]?\s*00|12\s*点)", selected_clause):
        due_iso = f"{due_date}T12:00:00+08:00"
        return due_date, due_iso, "explicit_source_noon"
    if candidate.get("role") != "deadline":
        return None, None, "date_role_unverified"
    return due_date, due_iso, "verified_source_deadline"

def _review_personal_business_key(event: dict[str, Any]) -> str | None:
    """Return an idempotency key bound only to the verified source identity."""
    conversation_id = _as_text(event.get("conversation_id"))
    message_id = _as_text(event.get("message_id"))
    if not conversation_id or not message_id:
        return None
    digest = hashlib.sha256(
        f"review-personal-v1\0{conversation_id}\0{message_id}".encode("utf-8")
    ).hexdigest()
    return "review1_" + digest[:56]

def _review_personal_title(event: dict[str, Any]) -> str:
    """Make a short source summary without carrying URLs or opaque IDs."""
    source = _as_text(event.get("text") or event.get("content"))
    source = re.sub(r"https?://\S+", "", source, flags=re.IGNORECASE)
    source = re.sub(r"(?:fileId|mediaId|resourceId)\s*[:=]\s*\S+", "", source, flags=re.IGNORECASE)
    source = re.sub(r"\[[^\]]*\]\([^)]*\)", "", source)
    source = re.sub(
        r"@\s*[^\s,，；;。！？!?、:：]+",
        "",
        source,
    )
    source = re.sub(r"\*{1,3}", "", source)
    source = re.sub(r"\s+", " ", source).strip(" ：:，,；;。！？!?、")
    if not source:
        return "待确认"
    return source[:32].rstrip(" ：:，,；;。！？!?、") or "待确认"

def _scope_fallback_context_is_complete(
    event: dict[str, Any],
    plan: dict[str, Any],
    candidate_plan: dict[str, Any],
    semantic_fallback: Any,
    self_user: dict[str, Any],
) -> bool:
    """Allow semantic escalation only when source facts and program routing are present."""
    source = str(event.get("text") or event.get("content") or "")
    try:
        fallback_limit = int(getattr(semantic_fallback, "max_source_chars", JevResolver.MAX_SOURCE_CHARS))
    except (TypeError, ValueError, OverflowError):
        return False
    if (
        not _has_substantive_jev_text(source)
        or len(source) > min(JevResolver.MAX_SOURCE_CHARS, fallback_limit)
    ):
        return False

    missing = set(plan.get("missing_fields") or [])
    if missing & {"referenced_content", "source_identity", "source_group", "source_text"}:
        return False
    warnings = set(plan.get("warnings") or []) | set(candidate_plan.get("warnings") or [])
    if warnings & {
        "self_authorship_unverified",
        "self_authored_requires_review",
        "identity_unverified",
        "source_identity_unverified",
        "source_truncated",
        "jev_source_truncated",
        "attachment_content_unavailable",
    }:
        return False

    if not all(
        _as_text(plan.get(key))
        for key in ("conversation_id", "message_id", "source_group")
    ):
        return False
    # Route ownership is program-selected. If the applicable routing probe has
    # no owner, semantic reasoning cannot supply one.
    if not _as_text(candidate_plan.get("route_owner")):
        return False
    if _has_explicit_other_assignment(event, self_user):
        return False
    return True

def _image_only_unreadable(event: dict[str, Any]) -> bool:
    text = _as_text(event.get("text") or event.get("content"))
    text = re.sub(r"\[图片消息\](?:\([^)]*\))?", " ", text)
    text = re.sub(r"(?:图片|照片|image)\s*[:：]?", " ", text, flags=re.I)
    text = re.sub(r"@[^\s]+(?:\([^)]*\))?", " ", text)
    if re.sub(r"[\s\W_]+", "", text, flags=re.UNICODE):
        return False

    def contains_image(value: Any) -> bool:
        if isinstance(value, dict):
            kind = _as_text(value.get("resourceIdType") or value.get("resource_id_type") or value.get("type")).casefold()
            content_type = _as_text(value.get("contentType") or value.get("content_type") or value.get("mimeType")).casefold()
            filename = _as_text(value.get("fileName") or value.get("file_name") or value.get("name")).casefold()
            if kind in {"image", "picture", "photo"} or content_type.startswith("image/") or filename.endswith((".jpg", ".jpeg", ".png", ".gif", ".webp", ".bmp")):
                return True
            return any(contains_image(item) for item in value.values())
        if isinstance(value, list):
            return any(contains_image(item) for item in value)
        return False

    message_type = _as_text(event.get("msg_type")).casefold()
    return "image" in message_type or "picture" in message_type or contains_image(event.get("resource_refs"))

def recall_business_candidates(
    plan: dict[str, Any],
    existing_actions: Sequence[dict[str, Any]],
    *,
    limit: int = JevResolver.MAX_BUSINESS_CANDIDATES,
    allow_simulated: bool = False,
) -> tuple[list[dict[str, str]], bool]:
    """Recall only externally linked tasks in the exact deterministic route bucket."""
    module = str(plan.get("route_module") or "").strip()
    owner = str(plan.get("route_owner") or "").strip()
    if not module or not owner:
        return [], False
    candidates: list[dict[str, str]] = []
    seen: set[tuple[str, str]] = set()
    overflow = False
    for row in existing_actions:
        if not isinstance(row, dict):
            continue
        business_key = str(row.get("business_key") or "").strip()
        linked_id = str(row.get("external_task_id") or "").strip()
        status = str(row.get("status") or "").upper()
        is_simulated_eligible = (
            allow_simulated is True
            and row.get("simulated") is True
            and bool(str(row.get("simulation_id") or "").strip())
            and status == "SUCCESS"
        )
        if not business_key and not linked_id:
            continue
        seen_identity = (
            ("external_task", linked_id)
            if linked_id
            else ("business_key", business_key)
        )
        if (
            str(row.get("route_module") or "").strip() != module
            or str(row.get("route_owner") or "").strip() != owner
            or not (linked_id or is_simulated_eligible)
            or status not in {"EXTERNAL_CREATED", "SUCCESS"}
            or seen_identity in seen
        ):
            continue
        text = str(row.get("source_text") or row.get("message_text") or row.get("text") or "").strip()
        create_time = str(row.get("message_time") or row.get("create_time") or "").strip()
        if not text or not create_time:
            continue
        if len(candidates) >= max(1, min(int(limit), JevResolver.MAX_BUSINESS_CANDIDATES)):
            overflow = True
            continue
        seen.add(seen_identity)
        candidate = {
            "key": f"business_{len(candidates)}",
            "text": text[:JevResolver.MAX_BUSINESS_TEXT_CHARS],
            "create_time": create_time[:64],
        }
        if len(text) > JevResolver.MAX_BUSINESS_TEXT_CHARS:
            # Jev keeps its established bounded candidate view, while semantic
            # fallback refuses to claim a faithful same/different judgment from
            # this incomplete local candidate.
            candidate["_semantic_source_truncated"] = True
        candidates.append(candidate)
    return candidates, overflow

def validate_jev_evaluation(
    completion: Any,
    date_candidates: Sequence[dict[str, Any]],
    business_candidates: Sequence[dict[str, Any]] = (),
) -> dict[str, Any]:
    """Enforce the Jev allowlist and map candidate keys back to local dates."""
    allowed_fields = {
        "action_probability", "action_signal", "semantic_intent", "item_status",
        "item_status_confidence", "item_status_margin", "due_candidate_key",
        "due_date_confidence", "due_date_margin", "due_date", "due_iso",
        "business_matches", "decision_boundary", "usage",
    }
    if not isinstance(completion, dict) or set(completion) - allowed_fields:
        raise ValueError("jev_result_contains_nonsemantic_fields")
    probability = completion.get("action_probability")
    if (
        isinstance(probability, bool)
        or not isinstance(probability, (int, float))
        or not math.isfinite(float(probability))
        or not 0 <= float(probability) <= 1
    ):
        raise ValueError("jev_action_probability_invalid")
    boundary = completion.get("decision_boundary")
    expected_boundary = {
        "action_yes_min": JevResolver.ACTION_YES_MIN,
        "action_no_max": JevResolver.ACTION_NO_MAX,
        "choice_confidence_min": JevResolver.CHOICE_CONFIDENCE_MIN,
        "choice_margin_min": JevResolver.CHOICE_MARGIN_MIN,
        "calibrated": False,
        "use": "semantic_triage_only_not_accuracy_or_write_authorization",
    }
    if boundary != expected_boundary:
        raise ValueError("jev_decision_boundary_invalid")
    probability = float(probability)
    expected_signal = (
        "yes" if probability >= JevResolver.ACTION_YES_MIN
        else "no" if probability <= JevResolver.ACTION_NO_MAX
        else "uncertain"
    )
    if completion.get("action_signal") != expected_signal:
        raise ValueError("jev_action_signal_conflict")
    if completion.get("semantic_intent") != ("follow_up" if expected_signal == "yes" else "uncertain"):
        raise ValueError("jev_semantic_intent_conflict")
    statuses = {"new", "change", "complete", "notice", "uncertain"}
    if completion.get("item_status") not in statuses:
        raise ValueError("jev_item_status_invalid")
    numeric_fields = (
        "item_status_confidence", "item_status_margin", "due_date_confidence", "due_date_margin"
    )
    for field in numeric_fields:
        value = completion.get(field)
        if (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(float(value))
            or not 0 <= float(value) <= 1
        ):
            raise ValueError("jev_" + field + "_invalid")
    candidate_map = {str(item["key"]): item for item in date_candidates}
    due_key = completion.get("due_candidate_key")
    if due_key in {"none", "uncertain"}:
        if "due_date" in completion or "due_iso" in completion:
            raise ValueError("jev_date_not_in_candidate_set")
        selected = None
    else:
        selected = candidate_map.get(str(due_key))
        if selected is None:
            raise ValueError("jev_date_not_in_candidate_set")
        if (
            completion.get("due_date") != selected.get("due_date")
            or completion.get("due_iso") != selected.get("due_iso")
        ):
            raise ValueError("jev_date_candidate_conflict")
    expected_business = {str(item["key"]) for item in business_candidates}
    raw_business = completion.get("business_matches", [])
    if not isinstance(raw_business, list):
        raise ValueError("jev_business_matches_invalid")
    business_matches: list[dict[str, Any]] = []
    seen_business: set[str] = set()
    for item in raw_business:
        if not isinstance(item, dict) or set(item) != {"candidate_key", "score", "confidence"}:
            raise ValueError("jev_business_match_invalid")
        key = str(item["candidate_key"])
        score = item["score"]
        confidence = item["confidence"]
        if (
            key not in expected_business
            or key in seen_business
            or isinstance(score, bool)
            or not isinstance(score, (int, float))
            or not math.isfinite(float(score))
            or not 0 <= float(score) <= 2
            or isinstance(confidence, bool)
            or not isinstance(confidence, (int, float))
            or not math.isfinite(float(confidence))
            or not 0 <= float(confidence) <= 1
        ):
            raise ValueError("jev_business_match_invalid")
        seen_business.add(key)
        business_matches.append({
            "candidate_key": key,
            "score": float(score),
            "confidence": float(confidence),
        })
    if seen_business != expected_business:
        raise ValueError("jev_business_candidate_result_mismatch")
    if "usage" in completion and not isinstance(completion["usage"], dict):
        raise ValueError("jev_usage_invalid")
    return {
        "action_probability": probability,
        "action_signal": expected_signal,
        "semantic_intent": completion["semantic_intent"],
        "item_status": completion["item_status"],
        "item_status_confidence": float(completion["item_status_confidence"]),
        "item_status_margin": float(completion["item_status_margin"]),
        "due_candidate_key": str(due_key),
        "due_date_confidence": float(completion["due_date_confidence"]),
        "due_date_margin": float(completion["due_date_margin"]),
        "selected_due_candidate": dict(selected) if selected else None,
        "business_matches": business_matches,
        "decision_boundary": dict(boundary),
    }

EXPORTS = {name: globals()[name] for name in ('_safe_resolver_failure', '_has_substantive_jev_text', 'ARRIVED_CONTEXT_LIMIT', 'ARRIVED_NOTICE_MAX_CONVERSATION_GAP', 'ARRIVED_NOTICE_MAX_AGE_SECONDS', 'CAUSAL_NOTICE_MAX_AGE_SECONDS', 'CONTEXT_FOLLOWUP_MAX_AGE_SECONDS', '_verified_message_sender', '_explicit_managed_workgroup_scope', '_has_explicit_other_assignment', '_SCOPE_ACTION_TERMS', '_instruction_clause_scope', '_WIDE_CREATE_ACTION_TERMS', '_WIDE_CREATE_ROLE_ALIASES', '_WIDE_CREATE_GENERIC_MENTIONS', '_WIDE_CREATE_BLOCKED_REASONS', '_WIDE_CREATE_SOURCE_WARNINGS', '_REVIEW_PERSONAL_PROTECTED_REASONS', '_WIDE_CREATE_OTHER_ASSIGNMENT_RE', '_WIDE_CREATE_NUMBER_PREFIX_RE', '_wide_create_clauses', '_wide_create_mention_is_self_or_role', '_wide_create_clause_scope', '_wide_create_title', '_wide_create_due', '_review_personal_business_key', '_review_personal_title', '_scope_fallback_context_is_complete', '_image_only_unreadable', 'recall_business_candidates', 'validate_jev_evaluation')}
EXPORTS.update({name: globals()[name] for name in ('classify_rule_first', 'historical_evidence', '_source_file_titles', '_is_attachment_only_source', '_resource_refs_contain_file', '_source_reference_ids', '_file_title_matches_notice', '_INSPECTION_CONTEXT_RE', '_RETRIEVAL_INSTRUCTION_RE', '_clean_inspection_item', '_retrieval_instruction', '_terminal_update_applies_to_managed_item', '_unfinished_inspection_status')})


def _contextual_retrieval_source_title(
    event: dict[str, Any],
    subject: Any,
) -> tuple[bool, str | None]:
    """Match a linked subject to the local unfinished-inspection retrieval instruction."""
    source = _as_text(event.get("text"))
    retrieval_matches = list(_RETRIEVAL_INSTRUCTION_RE.finditer(source))
    if not retrieval_matches:
        return False, None
    if len(retrieval_matches) != 1 or not isinstance(subject, str):
        return True, None

    match = retrieval_matches[0]
    prefix = match.group("meeting") + "取回云岬北送检"
    if not subject.startswith(prefix):
        return True, None
    item = subject[len(prefix):].strip()
    group = _as_text(event.get("group"))
    if not item or _clean_inspection_item(item, group) != item:
        return True, None
    instruction = _retrieval_instruction(source, item)
    if instruction is None:
        return True, None
    title = prefix + item
    if not 0 < len(title) <= 80:
        return True, None
    return True, title


def load_business_candidate_context(
    adapter: WorkQueryAdapter,
    runtime_config: dict[str, Any],
    self_user: dict[str, Any],
    actions: Sequence[dict[str, Any]],
    *,
    dws: DwsClient | None = None,
    max_candidates: int = JevResolver.MAX_BUSINESS_CANDIDATES,
) -> tuple[list[dict[str, Any]], str | None]:
    """Hydrate a small set of linked tasks through exact source-message keys."""
    group_by_conversation = {
        _as_text(row.get("conversation_id")): _as_text(row.get("group_name"))
        for row in runtime_config.get("config_group", [])
        if _as_text(row.get("purpose")) == "todo_scan"
        and _as_text(row.get("conversation_id"))
        and _as_text(row.get("group_name"))
    }
    eligible = [
        row for row in actions
        if isinstance(row, dict)
        and _as_text(row.get("conversation_id")) in group_by_conversation
        and _as_text(row.get("message_id"))
        and _as_text(row.get("external_task_id"))
        and _as_text(row.get("status")).upper() in {"EXTERNAL_CREATED", "SUCCESS"}
    ]
    eligible.sort(key=lambda row: _as_text(row.get("created_at")), reverse=True)
    max_candidates = max(1, min(int(max_candidates), JevResolver.MAX_BUSINESS_CANDIDATES))
    eligible = eligible[:max_candidates]

    hydrated: list[dict[str, Any]] = []
    for action in eligible:
        conversation_id = _as_text(action.get("conversation_id"))
        message_id = _as_text(action.get("message_id"))
        try:
            source_rows = read_all(
                adapter,
                "messages",
                conversation_id=conversation_id,
                message_id=message_id,
            )
        except Exception:
            return [], "business_candidate_source_unavailable"
        exact_rows = [
            row for row in source_rows
            if _as_text(row.get("conversation_id")) == conversation_id
            and _as_text(row.get("message_id")) == message_id
        ]
        if len(exact_rows) != 1:
            return [], "business_candidate_source_unavailable"
        source = exact_rows[0]
        text = _as_text(source.get("text"))
        message_time = _as_text(source.get("message_time"))
        if not text or not message_time:
            return [], "business_candidate_source_unavailable"
        try:
            run_date = _local_datetime(message_time).date()
        except (TypeError, ValueError):
            return [], "business_candidate_source_unavailable"
        event = {
            "conversation_id": conversation_id,
            "message_id": message_id,
            "group": group_by_conversation[conversation_id],
            "sender_id": source.get("sender_id"),
            "sender": source.get("sender_name"),
            "create_time": message_time,
            "text": text,
        }
        probe = plan_batch(
            {
                "config": runtime_config,
                "self_user": self_user,
                "existing_actions": [],
                "messages": [event],
            },
            mode="test",
            run_date=run_date,
        )["plans"][0]
        if "semantic_intent_needs_llm" in (probe.get("warnings") or []):
            route_event = dict(event)
            route_event["_llm_semantic_intent"] = "follow_up"
            probe = plan_batch(
                {
                    "config": runtime_config,
                    "self_user": self_user,
                    "existing_actions": [],
                    "messages": [route_event],
                },
                mode="test",
                run_date=run_date,
            )["plans"][0]
        if not probe.get("route_module") or not probe.get("route_owner"):
            retrieval_matches = list(_RETRIEVAL_INSTRUCTION_RE.finditer(text))
            if not retrieval_matches:
                continue
            if len(retrieval_matches) != 1 or dws is None:
                return [], "business_candidate_context_unavailable"
            external_task_id = action.get("external_task_id")
            if not isinstance(external_task_id, str) or not external_task_id.strip():
                return [], "business_candidate_context_unavailable"
            try:
                detail = dws.get_todo(external_task_id)
            except Exception:
                return [], "business_candidate_context_unavailable"
            if not isinstance(detail, dict):
                return [], "business_candidate_context_unavailable"
            task_id = detail.get("taskId")
            subject = detail.get("subject")
            is_done = detail.get("isDone")
            executor_infos = detail.get("executorInfos")
            contextual_retrieval, expected_title = _contextual_retrieval_source_title(
                event, subject
            )
            executor_name = _as_text(self_user.get("name"))
            remote_executor_name = (
                executor_infos[0].get("name")
                if isinstance(executor_infos, list)
                and len(executor_infos) == 1
                and isinstance(executor_infos[0], dict)
                else None
            )
            if (
                not contextual_retrieval
                or not expected_title
                or not isinstance(task_id, str)
                or task_id != external_task_id
                or not isinstance(subject, str)
                or subject != expected_title
                or not isinstance(is_done, bool)
                or not isinstance(executor_infos, list)
                or len(executor_infos) != 1
                or not isinstance(executor_infos[0], dict)
                or not isinstance(remote_executor_name, str)
                or not remote_executor_name.strip()
                or remote_executor_name != executor_name
                or not executor_name
            ):
                return [], "business_candidate_context_unavailable"
            if is_done:
                continue
            hydrated.append({
                **action,
                "route_module": "workgroup_follow_up",
                "route_owner": executor_name,
                "due_date": None,
                "title": subject,
                "source_text": f"{text}\n关联任务标题：{subject}",
                "message_time": message_time,
            })
            continue
        hydrated.append({
            **action,
            "route_module": probe.get("route_module"),
            "route_owner": probe.get("route_owner"),
            "due_date": probe.get("due_date"),
            "source_text": text,
            "message_time": message_time,
        })
    return hydrated, None


def uses_jev_v2_policy(resolver):
    return isinstance(resolver, JevV2Resolver) and getattr(resolver, "new_policy", False)


def hydrate_legacy_candidates(resolver, adapter, config, self_user, existing_actions, dws):
    business_candidate_pool_issue: str | None = None
    is_new_policy_v2 = (
        isinstance(resolver, JevV2Resolver)
        and getattr(resolver, "new_policy", False)
    )
    if isinstance(resolver, JevResolver) or is_new_policy_v2:
        business_context, business_candidate_pool_issue = load_business_candidate_context(
            adapter, config, self_user, existing_actions, dws=dws
        )
        context_by_source = {
            (_as_text(row.get("conversation_id")), _as_text(row.get("message_id"))): row
            for row in business_context
        }
        for action in existing_actions:
            context = context_by_source.get(
                (_as_text(action.get("conversation_id")), _as_text(action.get("message_id")))
            )
            if context:
                for key in ("route_module", "route_owner", "due_date", "source_text", "message_time"):
                    action[key] = context.get(key)
    return is_new_policy_v2, business_candidate_pool_issue

EXPORTS.update({name: globals()[name] for name in ('JevV2Resolver', 'CommandLlmResolver', 'DateRoleFallbackResolver', 'DeepSeekLlmResolver', 'HermesCodexLlmResolver', 'JevResolver', 'LlmError', 'SemanticFallbackResolver', 'TitleFieldResolver', '_message_mention_names', '_redact_jev_text', 'build_semantic_fallback_resolver', 'build_semantic_fallback_context', 'build_title_field_context', 'validate_semantic_fallback_result', 'validate_title_field_result', 'validate_date_role_fallback_result', 'load_business_candidate_context', '_contextual_retrieval_source_title')})
