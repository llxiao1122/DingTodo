"""Identical source-span and deadline predicates shared by Pi callers."""
import re


def valid_core_span(span, text):
    return isinstance(span, str) and 0 < len(span.strip()) <= 100 and span in text


def action_deadline_clauses(text, action, deadline):
    return [clause for clause in re.split(r'[。；;，,\n]', text)
            if action in clause and deadline in clause]


def feedback_eod_clauses(text, audience, obj, action, deadline):
    """Bind a narrowly specified group-reply request to the preceding feedback task."""
    if (deadline not in ('下班前', '今天下班前')
            or not all(isinstance(s, str) and s.strip() for s in (text, audience, obj, action))
            or any(text.count(s) != 1 for s in (audience, obj, deadline))
            or not re.fullmatch(r'(?:大家|各位|各部门|各单位|各位同事|[\u4e00-\u9fff]{2,4})', audience)
            or re.search(r'和|及|与|并|以及|还有|然后|同时|负责|通知|提交|完成|审核', audience + obj)
            or re.search(r'附件|附表|附图|\[图片\]|\[文件\]|【图片】|【文件】', text)
            or re.search(r'\d{1,2}\s*(?:[:：]\s*\d{1,2}|点|时)', text)):
        return []
    # Do not infer an action from an acknowledgement or from an arbitrary verb.
    if not re.fullmatch(r'(?:反馈|回复|答复|回应)(?:意见|情况|建议|结果|问题)?', action):
        return []
    parts = re.split(r'[。；;，,\n]', text)
    task = re.compile(r'\s*(?:请|麻烦)?\s*(?:对|针对)?\s*' + re.escape(obj)
                      + r'\s*(?:进行|予以)?\s*' + re.escape(action) + r'\s*')
    request = re.compile(r'\s*(?:请|麻烦)?\s*' + re.escape(audience)
                         + r'\s*(?:请|务必|必须)?\s*' + re.escape(deadline)
                         + r'\s*(?:在|于)?\s*(?:本群|群里|群内|群中)\s*'
                           r'(?:回复|反馈|答复|回应)\s*[！!]?\s*')
    matches = [parts[i + 1] for i in range(len(parts) - 1)
               if task.fullmatch(parts[i]) and request.fullmatch(parts[i + 1])]
    # The colloquial 回下 form is accepted only as a complete, two-clause
    # request, not as an assignment or an event-date reference in a longer text.
    reply_down = re.compile(r'\s*(?:请|麻烦)?\s*' + re.escape(audience)
                            + r'\s*(?:请|务必|必须)?\s*' + re.escape(deadline)
                            + r'\s*(?:在|于)?\s*(?:本群|群里|群内|群中)\s*回下\s*[！!]?\s*')
    nonempty = [part for part in parts if part.strip()]
    if (not matches and len(nonempty) == 2 and len(parts) >= 2
            and task.fullmatch(parts[0]) and reply_down.fullmatch(parts[1])
            and not re.search(r'\d{1,4}\s*[年月日号]|(?:今天|明天|后天|本周|下周|周[一二三四五六日天])', obj)):
        matches = [parts[1]]
    if (not matches and len(nonempty) == 3 and action == '反馈'
            and re.fullmatch(r'\s*(?:@所有人\s+)?' + re.escape(obj) + r'\s*', nonempty[0])
            and re.fullmatch(r'\s*有无意见均需反馈\s*', nonempty[1])
            and re.fullmatch(r'\s*' + re.escape(audience) + r'\s*(?:在)?\s*'
                             + re.escape(deadline) + r'\s*在群里回下吧?\s*', nonempty[2])):
        matches = [nonempty[2]]
    return matches if len(matches) == 1 else []


def deadline_evidence(text, audience, obj, action, deadline):
    """Return matched clauses, limit role, and explicit-clock presence."""
    clauses = action_deadline_clauses(text, action, deadline) or feedback_eod_clauses(
        text, audience, obj, action, deadline)
    return clauses, has_explicit_limit(deadline, action, clauses), has_explicit_clock(deadline)


def has_explicit_limit(deadline, action, clauses):
    return bool(re.search(r'前|截止|截至|最迟|不晚于|限于', deadline)) or any(
        re.search(re.escape(deadline) + r'\s*(?:务必|必须)\s*' + re.escape(action), clause)
        for clause in clauses
    )


def has_explicit_clock(deadline):
    return bool(re.search(r'\d{1,2}\s*(?:[:：]\s*\d{1,2}|点|时)', deadline))
