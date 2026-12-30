# example-work autocreate unit (deployed)

This directory is the production copy used by the active
`dingtodo-autocreate-candidate.timer` / `.service` 15-minute incremental scan
(using the private systemd state directory configured by the unit).

The current DWS `todo +create` leaf Schema reports `effect=write`,
`confirmation=user_required`, `idempotency=non_idempotent`. Following the
user's explicit authorization for self-only bounded auto-create, this exact
tuple is the prior authorization record: the create request passes a
fixed `--yes` only after that exact gate succeeds, only for a validated eligible
explicit self/leader assignment from fresh post-activation messages, and only
with executor=self. Model/CLI input cannot supply `--yes` or an executor.

Any missing, conflicting, stronger or unexpected schema contract fails closed
before durable intent/create. Source/title dedupe against complete DWS search,
durable intent before a single write, no retry on uncertain outcome, strict
readback verification, and the protected historical manual task `90000000001`
remain enforced. Rejudge stays a protected preview and never mass-backfills
backlog messages.


## Public release differences

This repository is a sanitized public release candidate based on the deployed source unit; it is not a byte-identical production backup or a deployment change.

- Organization, person, place, case, message and task identifiers, the protected historical manual task number, and private paths are replaced with consistent fictional placeholders (for example `示例工班`, `示例物资总库`, `示例用户`, `示例成员`, `示例专项检查`, `90000000001`).
- Deployment paths are placeholders (`/opt/example-work`, `/etc/example-work.env`, `/PATH/TO/CONFIGURE/...`). The external private background files read by `lookup_provider.py` are not committed; only their fixed placeholder path entries remain, and tests inject temporary fixtures.
- `vendor/`, cached bytecode, credentials, business data, logs, databases and backups are not committed. PyMySQL must be supplied by the deployer at runtime; isolated tests may temporarily use an existing external `vendor/` copy.
- The hidden `.direct-readonly-release/example-work` runtime files and offline isolated tests are included. Model and system executable paths are retained as runtime configuration, not as credentials.
