"""Run persisted create decisions once using the normal guarded production executor."""
import json
import os
from execute_create import execute_create


def build_processor(adapter):
    from dws_adapter import DwsClient
    from event_worker import EventProcessor, configure_writer_environment
    from polardb_work_writer.writer import WorkWriter
    configure_writer_environment()
    dws = DwsClient(confirmed_official_writes=True)
    owner = dws.get_self()
    if owner.get('name') != '李林骁' or owner.get('user_id') != os.environ['DINGTODO_PI_OWNER_ID']:
        raise ValueError('owner_identity_mismatch')
    response = adapter.query({'view':'runtime_config'})
    config = response.get('config')
    if not isinstance(config, dict):
        raise ValueError('runtime_config_unavailable')
    identity = {'task_owner_id': os.environ['DINGTODO_PI_RECEIPT_OWNER_ID'],
                'executor_info_id': os.environ['DINGTODO_PI_RECEIPT_INFO_ID']}
    if not all(identity.values()):
        raise ValueError('receipt_identity_missing')
    processor = EventProcessor({**config, 'pi_receipt_identity': identity}, owner, mode='production',
                               write_ledger=True, allow_external_writes=True, dws=dws, writer=WorkWriter())
    if not processor.writer_extension_supported:
        raise ValueError('writer_contract_unavailable')
    return processor


def apply_recorded_creates(db, adapter, connection_factory, processor_factory=build_processor):
    rows = db.execute("SELECT action_id,snapshot,decision_update_id FROM handoff WHERE decision='create' AND action_id NOT IN (SELECT action_id FROM test_only_handoff) ORDER BY action_id").fetchall()
    outcomes, errors = [], []
    if not rows:
        return {'outcomes': outcomes, 'errors': errors}
    processor = processor_factory(adapter)
    for row in rows:
        snapshot = json.loads(row['snapshot'])
        expected = dict(snapshot['action'], source_sha256=snapshot['source_sha256'])
        try:
            result = execute_create(processor, adapter, connection_factory, row['decision_update_id'], expected)
            outcomes.append({'action_id': row['action_id'], 'result': result})
        except Exception as error:
            errors.append({'action_id': row['action_id'], 'error_type': type(error).__name__, 'error': str(error)[:150]})
    return {'outcomes': outcomes, 'errors': errors}
