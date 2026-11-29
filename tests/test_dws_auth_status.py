import pytest

from deploy.dws_auth_status import is_usable_auth_status


def test_native_auth_status_payload_is_accepted_without_generic_envelope():
    assert is_usable_auth_status({
        'success': True,
        'authenticated': True,
        'token_valid': True,
        'refresh_token_valid': True,
    })


@pytest.mark.parametrize('field', ['success', 'authenticated', 'token_valid'])
def test_auth_status_rejects_false_required_fields(field):
    payload = {'success': True, 'authenticated': True, 'token_valid': True}
    payload[field] = False

    assert not is_usable_auth_status(payload)


@pytest.mark.parametrize('field', ['success', 'authenticated', 'token_valid'])
def test_auth_status_rejects_missing_required_fields(field):
    payload = {'success': True, 'authenticated': True, 'token_valid': True}
    del payload[field]

    assert not is_usable_auth_status(payload)


@pytest.mark.parametrize('invalid_value', [None, 'true', 1, 0])
@pytest.mark.parametrize('field', ['success', 'authenticated', 'token_valid'])
def test_auth_status_rejects_non_boolean_required_fields(field, invalid_value):
    payload = {'success': True, 'authenticated': True, 'token_valid': True}
    payload[field] = invalid_value

    assert not is_usable_auth_status(payload)


def test_generic_success_envelope_is_not_authentication_evidence():
    assert not is_usable_auth_status({'ok': True, 'outcome': 'success'})
