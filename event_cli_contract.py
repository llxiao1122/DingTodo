"""CLI validation helpers for the historical event worker."""

from __future__ import annotations

import argparse


def pi_startup_contract(*, production: bool, write_ledger: bool,
                        external_writes: bool, has_cutoff: bool,
                        legacy_semantics: bool) -> bool:
    """Whether the shared Pi durable-execution requirements are satisfied."""
    return (production and write_ledger and external_writes and has_cutoff
            and not legacy_semantics)


def validate_history_options(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    """Apply the same write and resolver gates to one-shot and resident runs."""
    terra_v2_policy = bool(getattr(args, "terra_v2_policy", False))
    resolver_flags = any((args.llm_jev, args.jev_v2_policy, terra_v2_policy,
                          args.semantic_fallback, args.title_fields, args.date_role_fallback))
    shadow_judgment = bool(getattr(args, "shadow_judgment", False))
    shadow_replay_outside_window_once = bool(
        getattr(args, "shadow_replay_outside_window_once", False)
    )
    daily_recovery = bool(getattr(args, "daily_recovery", False))
    todo_lifecycle_event = getattr(args, "todo_lifecycle_event", [])
    summary_only = bool(getattr(args, "summary_only", False))
    if args.allow_external_writes and args.mode != "production":
        parser.error("external todo writes require --mode production")
    if args.allow_external_writes and not args.write_ledger:
        parser.error("external todo writes require --write-ledger")
    policy_resolvers = sum(bool(value) for value in (
        args.llm_jev, args.jev_v2_policy, terra_v2_policy,
    ))
    if policy_resolvers > 1:
        parser.error("--llm-jev, --jev-v2-policy, and --terra-v2-policy select different resolvers")
    policy_enabled = bool(args.jev_v2_policy or terra_v2_policy)
    native_fallbacks = any((args.semantic_fallback, args.title_fields, args.date_role_fallback))
    if native_fallbacks and not policy_enabled:
        parser.error("native fallback flags require --jev-v2-policy or --terra-v2-policy")
    if args.supervised_rollout:
        if args.mode != "production" or not policy_enabled:
            parser.error("--supervised-rollout requires --mode production and a policy resolver")
        if not native_fallbacks:
            parser.error("--supervised-rollout requires at least one native fallback flag")
    if args.mode == "production" and native_fallbacks and not args.supervised_rollout:
        parser.error("production native fallbacks require --supervised-rollout")
    if shadow_judgment and (
        args.mode != "shadow" or args.write_ledger or args.allow_external_writes
        or not resolver_flags or todo_lifecycle_event or not summary_only
    ):
        parser.error("--shadow-judgment requires resolver flags in read-only shadow mode")
    if args.mode == "shadow" and resolver_flags and not shadow_judgment:
        parser.error("shadow resolver flags require --shadow-judgment")
    if args.mode != "shadow" and resolver_flags and not args.write_ledger:
        parser.error("non-shadow resolver flags require --write-ledger")
    if shadow_replay_outside_window_once and (
        args.mode != "shadow" or not daily_recovery or args.not_before is None
        or args.write_ledger or args.allow_external_writes or todo_lifecycle_event
        or not summary_only
    ):
        parser.error(
            "--shadow-replay-outside-window-once requires shadow daily-recovery, not-before, and no writes"
        )
