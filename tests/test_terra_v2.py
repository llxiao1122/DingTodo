import json

import pytest

from jev_v2 import JevV2Resolver
from llm_adapter import LlmError
from terra_v2 import TerraV2Resolver


class FakeAgent:
    def __init__(self, response_factory):
        self.response_factory = response_factory
        self.calls = []

    def run_conversation(self, user_message, **kwargs):
        self.calls.append((user_message, kwargs))
        return {
            "completed": True,
            "final_response": json.dumps(self.response_factory(json.loads(user_message)), ensure_ascii=False),
        }


def _answer_payload(request):
    answers = {}
    for key, question in request["questions"].items():
        if question["type"] == "noul":
            answers[key] = {"type": "noul", "noul": 0.9}
            continue
        options = list(question["criteria"])
        answers[key] = {
            "type": "choice",
            "choice": options[0],
            "probabilities": {
                option: 0.9 if option == options[0] else 0.1 / max(1, len(options) - 1)
                for option in options
            },
            "confidence": 0.9,
        }
    return {"answers": answers}


def test_terra_is_jev_v2_subclass_and_preserves_bounded_contract():
    seen = {}

    def factory(**kwargs):
        seen["factory"] = kwargs
        seen["agent"] = FakeAgent(_answer_payload)
        return seen["agent"]

    resolver = TerraV2Resolver(agent_factory=factory, dws_skills_root="/root/.agents/skills")
    result = resolver.resolve(
        {
            "conversation_id": "synthetic-conversation",
            "group": "synthetic-group",
            "message_id": "current-message",
            "thread_id": "synthetic-thread",
            "text": "本人请核对虚构清单，周一交差异表。",
            "create_time": "2026-11-22T10:00:00+08:00",
            "thread_context_messages": [{
                "conversation_id": "synthetic-conversation",
                "group": "synthetic-group",
                "message_id": "prior-message",
                "thread_id": "synthetic-thread",
                "text": "本人此前负责虚构清单核对。",
                "create_time": "2026-11-22T09:00:00+08:00",
            }],
            "_jev_v2_policy_context": {
                "workgroup_role_mentioned": False,
                "all_employee_mentioned": False,
                "self_directly_mentioned": True,
                "other_person_mentioned": False,
                "broad_workgroup_mentioned": False,
            },
        },
        {"decision": "REVIEW"},
        date_candidates=[],
        business_candidates=[],
    )

    assert isinstance(resolver, JevV2Resolver)
    assert resolver.new_policy is True
    assert "applies_to_workgroup" in result
    assert seen["factory"]["provider"] == "openai-codex"
    assert seen["factory"]["requested_provider"] == "openai-codex"
    assert seen["factory"]["model"] == "gpt-6.1-terra"
    assert seen["factory"]["reasoning_config"] == {"enabled": True, "effort": "low"}
    assert seen["factory"]["enabled_toolsets"] == []
    assert seen["factory"]["max_iterations"] == 1
    request = json.loads(seen["agent"].calls[0][0])
    assert request["state"]["text"]
    assert request["state"]["thread_context"][0]["text"]
    assert "current-message" not in json.dumps(request, ensure_ascii=False)
    assert "synthetic-conversation" not in json.dumps(request, ensure_ascii=False)


def test_terra_rejects_extra_provider_fields():
    def factory(**_kwargs):
        def invalid(_request):
            valid = _answer_payload(_request)
            valid["unexpected"] = True
            return valid

        return FakeAgent(invalid)

    resolver = TerraV2Resolver(agent_factory=factory, dws_skills_root="/root/.agents/skills")
    with pytest.raises(LlmError, match="terra_codex_answer_schema_invalid"):
        resolver.resolve(
            {"text": "合成消息", "create_time": "2026-11-22T10:00:00+08:00"},
            {"decision": "REVIEW"},
            date_candidates=[],
            business_candidates=[],
        )


def test_terra_rejects_explicit_upstream_model_mismatch():
    def factory(**_kwargs):
        class MismatchedAgent(FakeAgent):
            def run_conversation(self, user_message, **kwargs):
                response = super().run_conversation(user_message, **kwargs)
                response["model"] = "gpt-6-luna"
                return response

        return MismatchedAgent(_answer_payload)

    resolver = TerraV2Resolver(agent_factory=factory, dws_skills_root="/root/.agents/skills")
    with pytest.raises(LlmError, match="terra_codex_model_mismatch"):
        resolver.resolve(
            {"text": "合成消息", "create_time": "2026-11-22T10:00:00+08:00"},
            {"decision": "REVIEW"},
            date_candidates=[],
            business_candidates=[],
        )
