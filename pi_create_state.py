"""Pure inspection of persisted create state; callers decide how to report it."""


def already_started(action):
    return bool(action) and action['status'] in ('CLAIMED', 'EXTERNAL_CREATED')


def verified_external(action):
    return bool(action and action['status'] == 'EXTERNAL_CREATED'
                and action['external_task_id'] and not action['last_error'])
