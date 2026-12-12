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
            and re.fullmatch(r'\s*即使没有建议也请反馈\s*', nonempty[1])
            and re.fullmatch(r'\s*' + re.escape(audience) + r'\s*(?:在)?\s*'
                             + re.escape(deadline) + r'\s*在本群回下呀?\s*', nonempty[2])):
        matches = [nonempty[2]]
    return matches if len(matches) == 1 else []


def numbered_common_deadline(text, obj, action, deadline):
    """Bind only an unambiguous numbered list followed by a blanket deadline."""
    lines = text.splitlines()
    if not lines or not all(isinstance(s, str) and s.strip() for s in (obj, action, deadline)):
        return []
    numbered = [(i, re.match(r'^\s*(\d+)[.、]\s*(\S.*)$', line)) for i, line in enumerate(lines)]
    items = [(i, match) for i, match in numbered if match]
    if len(items) < 2 or [int(match.group(1)) for _, match in items] != list(range(1, len(items) + 1)):
        return []
    if any(items[i + 1][0] != items[i][0] + 1 for i in range(len(items) - 1)):
        return []
    end = items[-1][0] + 1
    if end >= len(lines):
        return []
    suffix = re.fullmatch(r'\s*以上(?:事项|工作)?(?:请|均请|均须|均需)?' + re.escape(deadline)
                          + r'(?:前)?完成[。.!！]?\s*(?:@[^\n]+)?\s*', lines[end])
    if not suffix or any(line.strip() and not line.strip().startswith('@') for line in lines[end + 1:]):
        return []
    bodies = [match.group(2) for _, match in items]
    if text.count(deadline) != 1 or sum(obj in body and action in body for body in bodies) != 1:
        return []
    if any(re.search(r'今天|今日|明天|明日|后天|本周|下周|\d{1,2}\s*[月日号]|\d{1,2}\s*[:：点时]|截止|截至|最迟|下班前', body) for body in bodies):
        return []
    if any(re.search(r'仅限|除外|分别|各自|其中|另行|各负责|不适用', body) for body in bodies):
        return []
    return [lines[end]]


def deadline_evidence(text, audience, obj, action, deadline):
    """Return matched clauses, limit role, and explicit-clock presence."""
    clauses = action_deadline_clauses(text, action, deadline) or feedback_eod_clauses(
        text, audience, obj, action, deadline) or numbered_common_deadline(text, obj, action, deadline)
    return clauses, has_explicit_limit(deadline, action, clauses), has_explicit_clock(deadline)


def has_explicit_limit(deadline, action, clauses):
    return bool(re.search(r'前|截止|截至|最迟|不晚于|限于', deadline)) or any(
        re.search(re.escape(deadline) + r'\s*(?:务必|必须)\s*' + re.escape(action), clause)
        for clause in clauses
    )


def has_explicit_clock(deadline):
    return bool(re.search(r'\d{1,2}\s*(?:[:：]\s*\d{1,2}|点|时)', deadline))
