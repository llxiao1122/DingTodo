"""Validate a source-linked semantic decision; never derive an executor from it."""
from pi_evidence_contract import valid_core_span

FIELDS = {'audience', 'object', 'action', 'deadline'}
PROMPT = (
    'CREATE 的 evidence 还必须包含 scope 对象，仅含 target、basis、reason、relation。'
    'target 为 SELF（陆明舟本人）或 TEAM（本次明确覆盖云岬北工班）。basis 为包含受领者、事项、动作及限定条件的最短连续原文，可跨句，最多1500字。'
    'reason 用不超过160字解释发文范围、谁负责、办理什么及限制条件。relation 仅在独立新任务时为 NEW。'
    '结合发件人、发文群、前文和原文区分受领人、工作对象、协作人、抄送人。各工班长负责本班组数据属于工班长任务；并列名单不排除本人。'
    '注意例外名单、否定、已完成和条件未满足。只通知科室转达不代表已派给工班。知悉、传达与原报送分开判断。'
    '同一事项重发、补充、改期、取消或疑似已有任务选REVIEW，不重新建单。不同月份或批次可为新任务。多个独立义务无法完整表达选REVIEW。'
    '指派对象摘本人姓名或包含本班的集体称呼，不摘整串名单。只引用当前动作的期限。'
)


def verified_spans(text, evidence, owner='陆明舟'):
    from task_scope import GROUPS
    if not isinstance(evidence, dict) or set(evidence) != FIELDS | {'scope'}:
        raise ValueError('scope_missing')
    scope = evidence['scope']
    if not isinstance(scope, dict) or set(scope) != {'target', 'basis', 'reason', 'relation'}:
        raise ValueError('invalid_scope')
    basis, reason = scope['basis'], scope['reason']
    if (not isinstance(basis, str) or not 0 < len(basis) <= 1500 or basis not in text
            or not isinstance(reason, str) or not 1 <= len(reason.strip()) <= 160 or scope['relation'] != 'NEW'):
        raise ValueError('scope_not_verified')
    spans = {k: evidence[k] for k in FIELDS}
    if not all(valid_core_span(v, basis) for k, v in spans.items() if k != 'deadline' or v is not None):
        raise ValueError('scope_source_mismatch')
    audience = spans['audience']
    if not ((scope['target'] == 'TEAM' and audience in GROUPS) or
            (scope['target'] == 'SELF' and owner and audience in (owner, '@'+owner, '@'+owner+'('+owner+')'))):
        raise ValueError('scope_target_mismatch')
    return spans
