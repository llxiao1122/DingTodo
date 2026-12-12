"""Aggregate-only reporting for event worker subprocesses."""
from typing import Any


_SAFE_RESOLVER_CODES = frozenset({
    "codex_runtime_initialization_failed", "codex_runtime_failed", "codex_runtime_incomplete",
    "codex_returned_non_json", "codex_missing_response_text", "codex_invalid_response",
    "date_role_source_incomplete", "date_role_candidates_invalid", "date_role_candidate_set_too_large",
    "date_role_candidate_invalid", "date_role_source_evidence_incomplete", "date_role_redaction_incomplete",
    "date_role_fallback_schema_invalid", "date_role_fallback_keys_invalid", "date_role_fallback_evidence_invalid",
    "date_role_fallback_identifiers_invalid", "date_role_resolver_contract_only", "date_role_runtime_failed",
    "date_role_runtime_incomplete", "date_role_returned_non_json", "date_role_invalid_response",
    "deepseek_transport_failed", "deepseek_invalid_response", "jev_redaction_incomplete",
    "jev_api_key_unavailable", "jev_transport_failed", "jev_invalid_response", "jev_v2_ineligible_plan",
    "jev_v2_candidate_invalid", "jev_date_candidate_invalid", "jev_v2_policy_context_invalid",
    "jev_v2_source_invalid", "jev_v2_source_incomplete",
    "jev_v2_answer_schema_invalid", "jev_v2_probability_invalid", "llm_command_failed",
    "llm_returned_non_json", "llm_result_must_be_object", "llm_cannot_override",
    "llm_result_has_no_completion", "semantic_fallback_schema_invalid", "semantic_fallback_enum_invalid",
    "semantic_fallback_due_key_invalid", "semantic_fallback_match_invalid", "semantic_fallback_title_invalid",
    "semantic_fallback_evidence_invalid", "semantic_fallback_due_candidate_missing",
    "semantic_fallback_source_invalid", "semantic_fallback_source_incomplete", "semantic_fallback_title_incomplete",
    "semantic_fallback_date_candidate_invalid", "semantic_fallback_business_candidate_invalid",
    "semantic_fallback_business_candidate_incomplete", "semantic_fallback_policy_context_invalid",
    "semantic_fallback_redaction_incomplete",
    "title_source_incomplete", "title_redaction_incomplete", "title_field_schema_invalid",
    "title_field_invalid", "title_field_evidence_invalid", "title_field_unredacted_or_placeholder",
    "title_runtime_failed", "title_runtime_incomplete", "title_returned_non_json",
    "title_compiler_invalid_title", "title_compiler_replan_incomplete",
})


_SAFE_JEV_TRANSPORT_CATEGORIES = frozenset({
    "connection", "dns", "http_status", "network", "other", "timeout", "tls",
})


def summary_result(result: dict[str, Any]) -> dict[str, Any]:
    """Keep listener subprocess output aggregate-only and free of source content."""
    summary_keys = (
        "status", "reason", "groups_attempted", "groups_complete", "messages",
        "messages_read", "writes", "external_todos_created", "group_messages_sent",
        "initial_cutoff", "parity_observer", "history_replay_complete",
    )
    output = {key: result[key] for key in summary_keys if key in result}
    stats = result.get("stats")
    if isinstance(stats, dict):
        output["stats"] = {
            key: value for key, value in stats.items()
            if key != "llm_calls" and isinstance(value, (int, float, bool))
        }
        raw_error_counts = stats.get("jev_error_counts")
        if isinstance(raw_error_counts, dict):
            safe_error_counts: dict[str, dict[str, int]] = {}
            for key, count in raw_error_counts.items():
                if not isinstance(key, str) or type(count) is not int or count < 1:
                    continue
                code, separator, stage = key.rpartition(":")
                if (
                    separator
                    and code in _SAFE_RESOLVER_CODES
                    and stage in {"transport", "schema", "validation"}
                ):
                    safe_error_counts.setdefault(code, {})[stage] = count
            if safe_error_counts:
                output["stats"]["jev_error_counts"] = safe_error_counts
        raw_transport_counts = stats.get("jev_transport_error_counts")
        if isinstance(raw_transport_counts, dict):
            safe_transport_counts = {
                category: count
                for category, count in raw_transport_counts.items()
                if category in _SAFE_JEV_TRANSPORT_CATEGORIES and type(count) is int and count > 0
            }
            if safe_transport_counts:
                output["stats"]["jev_transport_error_counts"] = safe_transport_counts
    parity = result.get("parity_observer")
    if isinstance(parity, dict):
        safe_parity = {
            key: value for key, value in parity.items()
            if key in {"enabled", "history_messages_added", "complete_history_scans", "error"}
            and isinstance(value, (int, bool))
        }
        output["parity_observer"] = safe_parity
    return output
