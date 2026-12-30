"""Candidate callback for direct_readonly.run; no I/O or entrypoint switch."""
from . import agent, sources


def make_ask(model_ask, lookup=None):
    if not callable(model_ask):
        raise ValueError('offline or explicitly authorized model callback required')

    def ask(safe):
        if (not isinstance(safe, dict) or set(safe) != {'me', 'items', 'sources'}
                or safe['me'] != '本人' or not isinstance(safe['items'], dict)
                or not isinstance(safe['sources'], dict)):
            raise ValueError('invalid safe snapshot')
        for key, item in safe['items'].items():
            if (not isinstance(key, str) or not key.strip() or not isinstance(item, dict)
                    or set(item) != {'action', 'done_when', 'due'}
                    or not all(isinstance(item[k], str) and item[k].strip() for k in ('action', 'done_when'))
                    or (item['due'] is not None and (not isinstance(item['due'], str) or not item['due'].strip()))):
                raise ValueError('invalid safe item')
        messages = [{'id': key, 'text': text} for key, text in safe['sources'].items()]

        def legacy_lookup(tool, source_id, query):
            if tool not in ('todos', 'search_tasks'):
                return []
            return [{'title': item['action'], 'status': '未完成'}
                    for item in safe['items'].values() if query.casefold() in item['action'].casefold()]

        suggestions = agent.decide(messages, lookup or legacy_lookup, ask=model_ask, old_compat=True,
                                   legacy_tools=lookup is None)
        result = []
        relations = []
        for suggestion in suggestions:
            op, action, why = suggestion['op'], suggestion['action'], suggestion['why']
            if (sources.redact(action) != action or sources.redact(why) != why
                    or (op == 'add' and any(sources.redact(value) != value
                        for value in (suggestion['done_when'], suggestion['due']) if value is not None))):
                raise ValueError('unsafe model output')
            if op in ('link', 'update', 'progress', 'close'):
                if 'case_id' in suggestion:
                    relations.append({'index': len(result), 'op': op, 'case_id': suggestion['case_id']})
                op, why = 'question', '请人工确认关联目标及后续处理：' + action + '；' + why
            elif op == 'question':
                why = action + '；' + why
            item = {'action': action, 'done_when': suggestion['done_when'], 'due': suggestion['due']} if op == 'add' else None
            result.append({'op': op, 'id': None, 'item': item, 'why': why,
                           'evidence': suggestion['evidence']})
        return {'suggestions': result, 'relations': relations} if lookup is not None else {'suggestions': result}
    return ask
