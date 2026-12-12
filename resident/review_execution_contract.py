"""Fail closed at the last local authorization boundary, including replay."""
import re


def supported_summary(title, source, spans):
    """Allow reordering evidenced phrases, not a percentage of unrelated text."""
    if not any(len(span.strip()) >= 2 and span.strip() in title for span in spans):
        if not any(title[i:i+2] in span for i in range(len(title)-1) for span in spans):
            return False
    for token in re.findall(r'[A-Za-z0-9]+', title):
        if not re.search(r'(?<![A-Za-z0-9])' + re.escape(token) + r'(?![A-Za-z0-9])', source):
            return False
    for phrase in re.split(r'意见跟进|要求|跟进|[并和与及的、，,\s]+', title):
        if not phrase:
            continue
        # Only concatenate whole source fragments of at least two characters.
        ends = {0}
        for end in range(2, len(phrase) + 1):
            if any(i + 2 <= end and phrase[i:end] in source for i in ends):
                ends.add(end)
        if len(phrase) not in ends:
            return False
    return True


def unique_fields(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError('duplicate_model_field')
    return result


def require_source_title(title, query, sources):
    if (not isinstance(title, str) or title != title.strip() or not 2 <= len(title) <= 100
            or not isinstance(query, str) or len(query.strip()) < 2 or query not in title
            or not sources or re.search(r'[\r\n\x00]', title)):
        raise ValueError('title_or_duplicate_query_invalid')
    for source in sources:
        text = (source.get('source') or {}).get('text')
        if (not isinstance(text, str) or title not in text or re.search(
                r'取消|无需|不用|不必|不要|不再|禁止|暂缓|暂停|仅供参考|引述[：:]|引用[：:]|[“”「」"]', text)):
            raise ValueError('review_title_source_unverified')


def explicit_self(text, ordinal, batch_id=None):
    if not isinstance(text, str) or type(ordinal) is not int or ordinal < 1:
        return False
    if batch_id:
        text = re.sub(r'^\s*复核编号\s*[:：]\s*' + re.escape(batch_id) + r'\s*[;；,，]', '', text)
    if '复核编号' in text:
        return False
    text = text.translate(str.maketrans('，；。', ',;.'))
    marks = list(re.finditer(r'(?:^|[,;\s])([1-9][0-9]*)\s*[,.:、]\s*', text))
    if marks:
        parts = [text[m.end():marks[i+1].start() if i+1 < len(marks) else len(text)]
                 for i, m in enumerate(marks) if m.group(1) == str(ordinal)]
        if len(parts) != 1:
            return False
        text = parts[0]
    elif ordinal != 1:
        return False
    return bool(re.fullmatch(r'(?:这条|请)?(?:创建|建立|建)(?:一条)?(?:待办)?,?(?:提醒我|由我执行|执行人是我|分配给我)(?:,?标注测试用)?',
                             re.sub(r'\s+', '', text).strip(',;.')))
