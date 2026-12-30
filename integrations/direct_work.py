"""Offline facts preparation and human-authored suggestion validation; never executes actions."""
import argparse
import json
from pathlib import Path
import sys

# Isolated Python does not put the repository on sys.path.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from integrations.worklist import _evidence, _item, _text, _valid_snapshot


def load():
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError('duplicate key')
            result[key] = value
        return result
    def invalid_constant(value):
        raise ValueError('invalid number')
    return json.load(sys.stdin, object_pairs_hook=unique, parse_constant=invalid_constant)


def prepare(snapshot):
    if not _valid_snapshot(snapshot):
        raise ValueError('invalid snapshot')
    return {'snapshot': snapshot, 'suggestions': [],
            'notice': '请填写建议后送入preview；空建议不代表判断完成。来源和待办ID尚须自行核实。',
            'confirmation_required': True}


def preview(data):
    if (not isinstance(data, dict) or not {'snapshot', 'suggestions'} <= set(data)
            or set(data) - {'snapshot', 'suggestions', 'notice', 'confirmation_required'}
            or ('notice' in data and not _text(data['notice']))
            or ('confirmation_required' in data and data['confirmation_required'] is not True)):
        raise ValueError('invalid input')
    snapshot, suggestions = data['snapshot'], data['suggestions']
    if not _valid_snapshot(snapshot) or not isinstance(suggestions, list):
        raise ValueError('invalid input')
    seen_ids, new_items = set(), []
    for suggestion in suggestions:
        if not isinstance(suggestion, dict) or set(suggestion) != {'op', 'id', 'item', 'why', 'evidence'}:
            raise ValueError('invalid suggestion')
        op, target, item = suggestion['op'], suggestion['id'], suggestion['item']
        if not _text(suggestion['why']) or not _evidence(suggestion['evidence'], snapshot['sources']):
            raise ValueError('invalid evidence')
        if op == 'add':
            if target is not None or not _item(item) or item in new_items or item in snapshot['items'].values():
                raise ValueError('duplicate or invalid addition')
            new_items.append(item)
        elif op in ('update', 'close'):
            if not _text(target) or target not in snapshot['items'] or target in seen_ids:
                raise ValueError('unknown or conflicting target')
            if (op == 'close' and item is not None) or (op == 'update' and (not _item(item) or item == snapshot['items'][target])):
                raise ValueError('invalid change')
            seen_ids.add(target)
        elif op in ('ignore', 'question'):
            if target is not None or item is not None:
                raise ValueError('invalid non-writing suggestion')
        else:
            raise ValueError('invalid operation')
    final_items = [s['item'] for s in suggestions if s['op'] in ('add', 'update')]
    untouched = [item for key, item in snapshot['items'].items() if key not in seen_ids]
    if any(item in untouched or item in final_items[:i] for i, item in enumerate(final_items)):
        raise ValueError('duplicate resulting item')
    if any(item == snapshot['items'][s['id']] for item in new_items for s in suggestions if s['op'] == 'close'):
        raise ValueError('conflicting close and add')
    referenced = {source_id for suggestion in suggestions for source_id, _ in suggestion['evidence']}
    return {'suggestions': suggestions, 'unreferenced_source_ids': [source_id for source_id in snapshot['sources'] if source_id not in referenced],
            'confirmation_required': True,
            'notice': '空建议不代表判断完成；仅校验结构和逐字引用，不证明来源真实、ID存在或业务判断正确，未执行任何操作。'}


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('command', choices=('prepare', 'preview'))
    args = parser.parse_args()
    try:
        result = prepare(load()) if args.command == 'prepare' else preview(load())
        print(json.dumps(result, ensure_ascii=False))
        return 0
    except (ValueError, TypeError, KeyError):
        print(json.dumps({'ok': False, 'error': 'invalid_input', 'confirmation_required': True}))
        return 1


if __name__ == '__main__':
    sys.exit(main())
