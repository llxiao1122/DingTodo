"""Strict validation for the native DWS auth-status JSON payload."""
from __future__ import annotations


_REQUIRED_TRUE_FIELDS = ('success', 'authenticated', 'token_valid')


def is_usable_auth_status(payload: object) -> bool:
    """Return whether a native auth-status payload proves a valid login."""
    if not isinstance(payload, dict):
        return False
    return all(type(payload.get(field)) is bool and payload[field] is True
               for field in _REQUIRED_TRUE_FIELDS)
