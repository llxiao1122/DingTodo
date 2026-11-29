from __future__ import annotations

import io
import json
import sys
import tempfile
import unittest
import urllib.error
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import event_worker
from llm_adapter import (
    OPENAI_SERVICE_ACCOUNT_API_KEY_ENV,
    DirectOpenAIResponsesSemanticFallbackResolver,
    LlmError,
    SemanticFallbackResolver,
    build_semantic_fallback_resolver,
)
from jev_v2 import JevV2Resolver
from test_jev_v2 import _runtime


SOURCE_MESSAGE = {
    'text': '请各工班明日前完成库存核对。',
    'create_time': '2026-10-06',
}
REVIEW_PLAN = {'decision': 'REVIEW', 'reason': 'jev_v2_action_uncertain'}
SEMANTIC_ANSWER = {
    'applicability': 'applicable',
    'followup': 'required',
    'title_span': None,
    'due_key': 'unknown',
    'same_work': {},
    'evidence_spans': ['各工班'],
}


class FakeHttpResponse:
    def __init__(self, payload):
        self.body = json.dumps(payload).encode('utf-8')

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def read(self, _limit):
        return self.body


class FakeCodexAgent:
    def __init__(self):
        self.calls = 0

    def run_conversation(self, *_args, **_kwargs):
        self.calls += 1
        return {'completed': True, 'final_response': json.dumps(SEMANTIC_ANSWER)}


class OpenAIResponsesSemanticFallbackTests(unittest.TestCase):
    def resolver(self):
        resolver = DirectOpenAIResponsesSemanticFallbackResolver(api_key='synthetic-test-key')
        resolver._with_dws_skill_context = lambda instruction: instruction
        return resolver

    def response(self, *, answer=SEMANTIC_ANSWER):
        return {
            'status': 'completed',
            'output': [{
                'type': 'message',
                'role': 'assistant',
                'content': [{
                    'type': 'output_text',
                    'text': json.dumps(answer),
                }],
            }],
        }

    def resolve(self, resolver):
        return resolver.resolve_context(SOURCE_MESSAGE, REVIEW_PLAN, date_candidates=[])

    def test_factory_uses_only_the_dedicated_service_account_key(self):
        with tempfile.TemporaryDirectory() as directory:
            fallback = build_semantic_fallback_resolver(environ={})
            direct = build_semantic_fallback_resolver(
                environ={OPENAI_SERVICE_ACCOUNT_API_KEY_ENV: 'synthetic-test-key'},
                dws_skills_root=directory,
            )

        self.assertIsNone(fallback)
        self.assertIs(type(direct), DirectOpenAIResponsesSemanticFallbackResolver)
        self.assertFalse(hasattr(direct, '_get_agent'))

    def test_legacy_resolver_remains_available_for_explicit_migration(self):
        agent = FakeCodexAgent()
        resolver = SemanticFallbackResolver(agent_factory=lambda **_kwargs: agent)
        resolver._with_dws_skill_context = lambda instruction: instruction

        result = self.resolve(resolver)

        self.assertEqual(result['applicability'], 'applicable')
        self.assertEqual(agent.calls, 1)

    def test_shared_evidence_validator_requires_nonblank_original_source_substrings(self):
        for evidence in ('not in source', '   ', '\n\t', 'plan-only title'):
            resolver = self.resolver()
            answer = {**SEMANTIC_ANSWER, 'evidence_spans': [evidence]}
            with patch.object(resolver, '_post_responses', return_value=self.response(answer=answer)):
                with self.assertRaisesRegex(ValueError, 'semantic_fallback_evidence_invalid'):
                    resolver.resolve_context(
                        {'text': '请依据原文办理库存核对。'},
                        {'decision': 'REVIEW', 'title': 'plan-only title'},
                        date_candidates=[],
                    )

        resolver = self.resolver()
        answer = {**SEMANTIC_ANSWER, 'evidence_spans': ['库存核对']}
        with patch.object(resolver, '_post_responses', return_value=self.response(answer=answer)):
            result = resolver.resolve_context(
                {'text': '请依据原文办理库存核对。'},
                {'decision': 'REVIEW', 'title': 'unrelated title'},
                date_candidates=[],
            )
        self.assertEqual(result['evidence_spans'], ['库存核对'])

    def test_invalid_evidence_stays_review_without_create_claim_or_external_todo(self):
        class Writer:
            is_durable_work_writer = True

            def __init__(self):
                self.requests = []

            def contract_info(self):
                return {
                    'contract_version': 'polardb-work-writer/0.2.0',
                    'schema_supported': True,
                    'operations': [
                        'claim_child_action', 'save_assignment_audit',
                        'link_external_task', 'save_action_result',
                    ],
                }

            def execute(self, request):
                self.requests.append(dict(request))
                if request.get('operation') == 'claim_action':
                    return {
                        'ok': True, 'committed': True, 'created': True,
                        'action_id': 'synthetic-review-action',
                        'row': {'status': request.get('status')},
                    }
                return {'ok': True, 'committed': True}

        class Dws:
            def __init__(self):
                self.create_calls = 0

            def search_todos(self, _query):
                return []

            def create_todo(self, *_args, **_kwargs):
                self.create_calls += 1
                return 'synthetic-task'

        runtime, self_user = _runtime()
        writer, dws = Writer(), Dws()
        resolver = self.resolver()
        invalid_answer = {**SEMANTIC_ANSWER, 'evidence_spans': ['not in source']}
        with patch.object(resolver, '_post_responses',
                          return_value=self.response(answer=invalid_answer)):
            processor = event_worker.EventProcessor(
                runtime,
                self_user,
                mode='production',
                write_ledger=True,
                allow_external_writes=True,
                dws=dws,
                writer=writer,
                llm_resolver=JevV2Resolver(new_policy=True, transport=self._uncertain_jev),
                semantic_fallback=resolver,
                existing_actions=[],
                business_candidate_query_complete=True,
                supervised_rollout=True,
            )
            plan = processor.process_batch([{
                'conversation_id': 'c1',
                'message_id': 'synthetic-source',
                'group': '物资调配室',
                'sender': '通知人',
                'sender_id': 'synthetic-sender',
                'create_time': '2026-10-06 10:00:00',
                'text': '请各工班核对库存并反馈结果。',
            }])[0]

        self.assertEqual(plan['decision'], 'REVIEW')
        self.assertEqual(plan['semantic_fallback_error'], {
            'code': 'semantic_fallback_evidence_invalid', 'stage': 'validation',
        })
        claim_statuses = [request['status'] for request in writer.requests
                          if request.get('operation') == 'claim_action']
        self.assertEqual(claim_statuses, ['REVIEW'])
        self.assertEqual(dws.create_calls, 0)
        self.assertEqual(processor.stats['external_todos_created'], 0)

    @staticmethod
    def _uncertain_jev(request, _timeout):
        answers = {}
        for name, question in request['questions'].items():
            if question['type'] == 'noul':
                value = {
                    'applies_to_workgroup': 0.50,
                    'needs_follow_up': 0.50,
                    'prospective_action': 0.90,
                }.get(name, 0.50)
                answers[name] = {'type': 'noul', 'noul': value}
            else:
                options = question['criteria']
                choice = 'none' if 'none' in options else next(iter(options))
                answers[name] = {
                    'type': 'choice', 'choice': choice,
                    'probabilities': {key: (0.99 if key == choice else 0.01 / max(1, len(options) - 1))
                                      for key in options},
                    'confidence': 0.99,
                }
        return {'answers': answers}

    def test_resident_provider_factory_is_used_only_when_fallback_is_enabled(self):
        args = SimpleNamespace(
            write_ledger=False,
            mode='production',
            allow_external_writes=False,
            jev_v2_policy=False,
            llm_jev=False,
            semantic_fallback=True,
            title_fields=False,
            date_role_fallback=False,
            supervised_rollout=True,
            not_before=None,
            daily_recovery=False,
            shadow_judgment=False,
            shadow_replay_outside_window_once=False,
            todo_lifecycle_event=[],
        )
        with patch.object(event_worker, 'WorkQueryAdapter', return_value=object()), \
             patch.object(event_worker, 'DingTalkReader', return_value=object()), \
             patch.object(event_worker, 'DwsClient', return_value=object()), \
             patch.object(event_worker, 'OneShotHistoryPoller') as poller, \
             patch.object(event_worker, 'build_semantic_fallback_resolver',
                          return_value='selected-fallback') as provider_factory:
            event_worker.build_history_poller(args)

        provider_factory.assert_called_once_with()
        self.assertEqual(poller.call_args.kwargs['semantic_fallback'], 'selected-fallback')

    def test_success_posts_one_bounded_responses_request_and_validates_output(self):
        resolver = self.resolver()
        with patch('llm_adapter.urllib.request.urlopen',
                   return_value=FakeHttpResponse(self.response())) as open_url:
            result = self.resolve(resolver)

        self.assertEqual(result['applicability'], 'applicable')
        open_url.assert_called_once()
        request = open_url.call_args.args[0]
        self.assertEqual(request.full_url, 'https://api.openai.com/v1/responses')
        self.assertEqual(request.method, 'POST')
        self.assertEqual(open_url.call_args.kwargs['timeout'], 45)
        payload = json.loads(request.data)
        self.assertEqual(payload['model'], 'gpt-6-luna')
        self.assertEqual(payload['reasoning'], {'effort': 'max'})
        self.assertEqual(payload['text']['format'], {'type': 'json_object'})
        self.assertFalse(payload['store'])

    def test_http_error_is_sanitized_without_reading_error_body(self):
        resolver = self.resolver()
        error = urllib.error.HTTPError(
            'https://api.openai.com/v1/responses', 429, 'rate limited', {},
            io.BytesIO(b'synthetic response body'),
        )
        with patch('llm_adapter.urllib.request.urlopen', side_effect=error):
            with self.assertRaisesRegex(LlmError, 'openai_responses_http_error:429'):
                self.resolve(resolver)

    def test_timeout_does_not_retry_or_leak_request_data(self):
        resolver = self.resolver()
        with patch('llm_adapter.urllib.request.urlopen', side_effect=TimeoutError) as open_url:
            with self.assertRaisesRegex(LlmError, 'openai_responses_transport_failed:TimeoutError'):
                self.resolve(resolver)
        open_url.assert_called_once()

    def test_invalid_response_shape_fails_closed(self):
        resolver = self.resolver()
        with patch('llm_adapter.urllib.request.urlopen',
                   return_value=FakeHttpResponse({'status': 'completed', 'output': []})):
            with self.assertRaisesRegex(LlmError, 'openai_responses_output_shape_invalid'):
                self.resolve(resolver)

    def test_invalid_semantic_schema_still_uses_shared_validator(self):
        resolver = self.resolver()
        with patch('llm_adapter.urllib.request.urlopen',
                   return_value=FakeHttpResponse(self.response(answer={'applicability': 'unknown'}))):
            with self.assertRaises(ValueError):
                self.resolve(resolver)


if __name__ == '__main__':
    unittest.main()
