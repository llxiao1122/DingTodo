"""Pure extraction of attachment and quoted-message evidence."""
import re
import unicodedata
from typing import Any, Sequence

from event_normalization import _as_text

_FILE_TITLE_PATTERN = re.compile(
    r"(?<![\w])([^\s\[\]<>\"']{1,180}\.(?:docx?|xlsx?|xls|pdf|pptx?))(?=$|[?#]|[\s\]，,。；;））》])",
    re.IGNORECASE,
)
_FILE_EXTENSION_PATTERN = re.compile(r"\.(?:docx?|xlsx?|xls|pdf|pptx?)(?:$|[?#])", re.IGNORECASE)


def _source_file_titles(event: dict[str, Any]) -> list[tuple[str, str]]:
    """Return local-only (display title, normalized stem) attachment evidence."""
    titles: list[str] = []
    refs = event.get("resource_refs") or []

    def visit(value: Any) -> None:
        if isinstance(value, dict):
            for key, item in value.items():
                if str(key).casefold() in {
                    "name", "filename", "file_name", "filetitle", "file_title",
                    "originalname", "original_name", "title",
                } and isinstance(item, str) and _FILE_EXTENSION_PATTERN.search(item.strip()):
                    titles.append(item.strip().split("?")[0].split("#")[0])
                visit(item)
        elif isinstance(value, list):
            for item in value:
                visit(item)

    visit(refs)
    text = unicodedata.normalize("NFKC", _as_text(event.get("text") or event.get("content")))
    titles.extend(match.group(1).rstrip(".,，。；;））》") for match in _FILE_TITLE_PATTERN.finditer(text))

    result: list[tuple[str, str]] = []
    seen: set[str] = set()
    for title in titles:
        cleaned = title.strip().strip("'\"“”‘’<>[]()（）")
        stem = re.sub(r"\.(?:docx?|xlsx?|xls|pdf|pptx?)$", "", cleaned, flags=re.I)
        normalized = re.sub(r"[^\w\u4e00-\u9fff]+", "", unicodedata.normalize("NFKC", stem).casefold())
        if normalized and normalized not in seen:
            seen.add(normalized)
            result.append((cleaned, normalized))
    return result


def _is_attachment_only_source(event: dict[str, Any], titles: Sequence[tuple[str, str]]) -> bool:
    refs = event.get("resource_refs") or []
    has_file_ref = _resource_refs_contain_file(refs)
    text = unicodedata.normalize("NFKC", _as_text(event.get("text") or event.get("content")))
    bare_attachment_marker = bool(
        re.fullmatch(r"\s*(?:\[文件\]|\[附件\]|文件|附件)\s*", text, flags=re.I)
    )
    if not titles and not has_file_ref and not bare_attachment_marker:
        return False
    residual = _FILE_TITLE_PATTERN.sub(" ", text)
    residual = re.sub(r"\[(?:文件|附件)\]|(?:文件|附件)\s*[:：]?", " ", residual, flags=re.I)
    residual = re.sub(
        r"(?i)\b(?:fileId|mediaId|resourceId|resource_id)\s*[:=]\s*[^\s,，;；]+",
        " ",
        residual,
    )
    return not re.sub(r"[\s\W_]+", "", residual, flags=re.UNICODE)


def _resource_refs_contain_file(value: Any) -> bool:
    if isinstance(value, dict):
        kind = _as_text(value.get("resourceIdType") or value.get("resource_id_type") or value.get("type")).casefold()
        content_type = _as_text(value.get("contentType") or value.get("content_type")).casefold()
        if kind in {"file", "attachment", "fileid", "file_id"} or content_type.startswith("application/"):
            return True
        return any(_resource_refs_contain_file(item) for item in value.values())
    if isinstance(value, list):
        return any(_resource_refs_contain_file(item) for item in value)
    return False


def _source_reference_ids(event: dict[str, Any]) -> set[str]:
    values: set[str] = set()
    for key in ("reply_to_message_id", "quoted_message_id", "related_message_id"):
        value = event.get(key)
        if value not in (None, "") and not isinstance(value, (dict, list)):
            values.add(str(value))
    quoted = event.get("quoted_message")
    if isinstance(quoted, dict):
        for key in ("message_id", "messageId", "open_message_id", "openMessageId"):
            value = quoted.get(key)
            if value not in (None, ""):
                values.add(str(value))
    return values


def _file_title_matches_notice(title_stem: str, notice_text: str) -> bool:
    # Short generic names such as "意见.docx" do not establish an object link.
    generic = {"附件", "文件", "资料", "方案", "意见", "通知", "汇报", "document", "file"}
    return len(title_stem) >= 6 and title_stem not in generic and title_stem in re.sub(
        r"[^\w\u4e00-\u9fff]+", "", unicodedata.normalize("NFKC", notice_text).casefold()
    )
