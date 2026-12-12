"""Bind model spans to a local assignment; never infer a clock from a date alone."""
import re
from difflib import SequenceMatcher

GROUPS = ('云岬北工班','云岬北班组','云岬北工班长','各工班','各工班长','各班组','各班组长','各位工班长','各位班组长','工班长','班组长')
NEG = re.compile(r'取消|无需|不用|不必|不要|不再|禁止|暂缓|暂停|仅供参考|引述[：:]|引用[：:]|已完成|已提交|已反馈|仅供知悉')
WHEN = re.compile(r'(?:(?:今天|明天|后天|(?:本|下)?周[一二三四五六日天]|(?:\d{1,2}月)?\d{1,2}[日号])\s*)?(?:下午|上午|晚上)?(?:\d{1,2}(?:[:：]\d{2}|[点时](?:\d{1,2}分?|半)?)|下班)前|(?:今天|明天|后天|今晚|(?:本|下)?周[一二三四五六日天]|\d{1,2}月\d{1,2}[日号])前?|尽快|近期|抓紧')


def assignment(text, audience, obj, action):
    if obj == action or action in ('收到','谢谢','已阅','了解','通报'):
        return None
    if re.search(r'除(?:去)?(?:云岬北|陆明舟)|(?:云岬北|陆明舟)(?:工班|班组)?(?:除外|不参加|无需|不用)|(?:仅供参考|仅供知悉)', text):
        return None
    parts = [s.strip() for s in re.split(r'[。；;\n]', text) if s.strip()]
    matches = []
    for i, part in enumerate(parts):
        if action not in part or NEG.search(part):
            continue
        if obj not in part:
            # A preceding topic is evidence only with a local reference to it.
            if (not i or obj not in parts[i-1] or NEG.search(parts[i-1])
                    or not audience or audience not in part
                    or not re.search(r'该(?:项|表|报告|文件|通知|数据)|上述|以上|是否为最新版本', part)):
                continue
        if audience and audience not in part:
            if not i or not re.fullmatch(r'(?:请|通知|麻烦)?' + re.escape(audience) + r'[：:，,！! ]*', parts[i-1]):
                continue
            if re.search(r'^(?:请|由)(?:其他|其余)', part):
                continue
        if audience in ('工班长','班组长') and not re.search(r'(?:^|请|通知|麻烦|云岬北|各位?|[，,：:\s])' + audience, part if audience in part else parts[i-1]):
            continue
        if audience:
            if re.search(r'(?:抄送|仅知会)[:： ]*@?' + re.escape(audience), part) or re.search(r'已报送|已落实', part):
                continue
        if i + 1 < len(parts) and re.match(r'^(?:以上|此项|该项|本项|该任务|上述)?(?:取消|暂停|暂缓|不用|无需)', parts[i+1]):
            continue
        if i + 1 < len(parts) and re.fullmatch(r'(?:截止|最晚|请于)?(?:' + WHEN.pattern + r')', parts[i+1]):
            part += parts[i+1]
        # Do not borrow an event date or another action's clock across a comma.
        clauses = re.split(r'[，,]', part)
        local = [c for c in clauses if action in c]
        if len(local) == 1:
            index = clauses.index(local[0])
            part = local[0]
            for j in (index - 1, index + 1):
                if 0 <= j < len(clauses) and re.fullmatch(r'\s*(?:截止|截至|最晚|请于)?(?:' + WHEN.pattern + r')\s*', clauses[j]):
                    part += clauses[j]
        matches.append(part)
    return matches[0] if len(matches) == 1 else None


def local_time(part, deadline):
    if not part:
        return None
    hits = list(WHEN.finditer(part))
    if deadline and deadline in part and (not hits or all(m.group() in deadline for m in hits)) and (re.search(r'前|截止|截至|最迟|不晚于|尽快|近期|抓紧', deadline) or part.split(deadline, 1)[0].endswith(('截止','截至','最晚')) or part.split(deadline, 1)[1].startswith('前')):
        if part.split(deadline, 1)[1].startswith('前'):
            return deadline + '前'
        return deadline
    if len(hits) == 1:
        m = hits[0]
        if m.group().endswith('前') or m.group() in ('尽快','近期','抓紧','今天','明天','后天','今晚') or part[:m.start()].endswith(('截止','截至','最晚')):
            return m.group()
    return None


def task_time(part, deadline, stamp, now, config, gate):
    from department_deadline import department_deadline
    from routing import parse_due_datetime
    from pi_evidence_contract import has_explicit_clock
    value = local_time(part, deadline)
    if not value:
        return None, None
    if not re.search(r'前|截止|截至|最迟|不晚于', value) and not part.split(value, 1)[0].endswith(('截止','截至','最晚')):
        return None, value
    resolved = department_deadline(value, stamp, now, config, calendar_gate=gate)
    if resolved:
        return resolved[1], None
    if has_explicit_clock(value) and not re.search(r'半|一刻|三刻', value):
        _, due = parse_due_datetime(value, stamp.date())
        if due:
            return due, None
    return None, value


def similar_title(left, right):
    def clean(s):
        return re.sub(r'请|务必|尽快|完成|进行|[\W_]', '', s).replace('报送','提交').replace('上报','提交')
    a,b = clean(left),clean(right)
    return min(len(a),len(b)) >= 4 and (a in b or b in a or SequenceMatcher(None,a,b).ratio() >= .8)
