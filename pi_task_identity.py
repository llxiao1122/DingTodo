"""Pure identity helpers for Pi task sources and business claims."""
from hashlib import sha256

from routing import _hash_key, normalize_text


def source_sha256(text: str) -> str:
    return sha256(text.encode('utf-8')).hexdigest()


def pi_business_key(title: str, owner: str, due_iso: str | None, source_day: str, text: str) -> str:
    return _hash_key('|'.join((normalize_text(title), owner, (due_iso or '')[:10], '', source_day, normalize_text(text))))
