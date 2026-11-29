"""Isolated Terra low adapter for the existing Jev v2 policy contract.

The resolver deliberately subclasses :class:`JevV2Resolver`.  This keeps the
existing redaction, context validation, question construction, answer
validation, and EventProcessor write gates unchanged.  Only the model
transport is different: a tool-free Hermes AIAgent requests the Terra model
and must return the same bounded ``{"answers": ...}`` object that Jev v2
expects.
"""

from __future__ import annotations

import json
import math
import threading
from pathlib import Path
from typing import Any

from jev_v2 import JevV2Resolver
from llm_adapter import HermesCodexLlmResolver, LlmError, _has_unredacted_jev_content


class TerraV2Resolver(JevV2Resolver):
    """Use official Hermes/Codex transport with Terra low for Jev v2 answers."""

    provider = "openai-codex"
    model = "gpt-6.1-terra"
    reasoning_config = {"enabled": True, "effort": "low"}

    def __init__(
        self,
        *,
        timeout: float = 60,
        agent_factory=None,
        dws_skills_root: str | Path | None = None,
    ):
        # JevV2Resolver owns the policy flags and redaction counters.  Its
        # API-key transport is bypassed by this class's _post implementation.
        super().__init__(api_key="terra-codex-transport", timeout=timeout, new_policy=True)
        self.agent_factory = agent_factory
        self.dws_skills_root = dws_skills_root
        self._agent = None
        self._lock = threading.Lock()

    def _get_agent(self):
        if self._agent is not None:
            return self._agent
        try:
            factory = self.agent_factory or HermesCodexLlmResolver._native_agent_factory()
            agent = factory(
                provider=self.provider,
                requested_provider=self.provider,
                api_mode="codex_responses",
                model=self.model,
                reasoning_config=dict(self.reasoning_config),
                max_iterations=1,
                enabled_toolsets=[],
                save_trajectories=False,
                quiet_mode=True,
                platform="tool",
                skip_context_files=True,
                skip_memory=True,
                skip_background_review=True,
                run_budget_seconds=self.timeout,
            )
            # Do not create a Hermes transcript or recovery dump for a message
            # being evaluated by the resident worker.
            agent._persist_disabled = True
            agent._dump_api_request_debug = lambda *_args, **_kwargs: None
            self._agent = agent
            return agent
        except Exception as exc:
            raise LlmError("terra_codex_runtime_initialization_failed:" + type(exc).__name__) from None

    @staticmethod
    def _finite_probability(value: Any) -> bool:
        return (
            not isinstance(value, bool)
            and isinstance(value, (int, float))
            and math.isfinite(float(value))
            and 0 <= float(value) <= 1
        )

    @classmethod
    def _validate_answers(cls, value: Any, questions: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(value, dict) or set(value) != {"answers"}:
            raise LlmError("terra_codex_answer_schema_invalid")
        answers = value.get("answers")
        if not isinstance(answers, dict) or set(answers) != set(questions):
            raise LlmError("terra_codex_answer_schema_invalid")
        for key, question in questions.items():
            answer = answers[key]
            if not isinstance(question, dict) or question.get("type") not in {"noul", "choice"}:
                raise LlmError("terra_codex_question_schema_invalid")
            if question["type"] == "noul":
                if (
                    not isinstance(answer, dict)
                    or set(answer) != {"type", "noul"}
                    or answer.get("type") != "noul"
                ):
                    raise LlmError("terra_codex_answer_schema_invalid")
                if not cls._finite_probability(answer.get("noul")):
                    raise LlmError("terra_codex_probability_invalid")
                continue
            options = question.get("criteria")
            if not isinstance(options, dict) or not options:
                raise LlmError("terra_codex_question_schema_invalid")
            if (
                not isinstance(answer, dict)
                or set(answer) != {"type", "choice", "probabilities", "confidence"}
            ):
                raise LlmError("terra_codex_answer_schema_invalid")
            if answer.get("type") != "choice" or answer.get("choice") not in options:
                raise LlmError("terra_codex_choice_invalid")
            probabilities = answer.get("probabilities")
            if (
                not isinstance(probabilities, dict)
                or set(probabilities) != set(options)
                or any(not cls._finite_probability(item) for item in probabilities.values())
                or abs(sum(float(item) for item in probabilities.values()) - 1.0) > 0.05
                or not cls._finite_probability(answer.get("confidence"))
            ):
                raise LlmError("terra_codex_choice_invalid")
        return {"answers": answers}

    def _post(self, payload: dict[str, Any]) -> dict[str, Any]:
        state = payload.get("state")
        questions = payload.get("questions")
        if not isinstance(state, str) or not isinstance(questions, dict):
            raise LlmError("terra_codex_request_schema_invalid")
        if _has_unredacted_jev_content(state):
            raise LlmError("jev_redaction_incomplete")
        try:
            state_object = json.loads(state)
        except (TypeError, json.JSONDecodeError):
            raise LlmError("terra_codex_request_schema_invalid") from None
        if not isinstance(state_object, dict):
            raise LlmError("terra_codex_request_schema_invalid")

        instruction = (
            "你是一个受限的 DingTodo 语义判断器。只判断当前消息的适用性、后续工作信号、"
            "当前消息与已核实上下文的关系、候选事项是否相同以及程序提供的日期候选。"
            "历史上下文只能用于判断当前消息关系，不得把历史任务的责任人、完成状态或归属转给当前消息；"
            "不得根据历史完成记录判断当前事项已完成。不得输出责任人、执行人、用户ID、群ID、创建/合并/忽略决定，"
            "不得执行任何外部写入。\n"
            "必须只返回一个 JSON 对象，顶层键必须恰好是 answers。answers 必须逐字使用 questions 的全部键。"
            "noul 问题的答案格式为 {\"type\":\"noul\",\"noul\":0到1之间的数字}。"
            "choice 问题的答案格式为 {\"type\":\"choice\",\"choice\":候选键,"
            "\"probabilities\":包含全部候选键且总和约为1的数字对象,\"confidence\":0到1之间的数字}。"
            "不要输出 Markdown、解释、额外键或未经 questions 提供的候选。"
        )
        instruction = HermesCodexLlmResolver._with_dws_skill_context(self, instruction)
        user_message = json.dumps(
            {"state": state_object, "questions": questions},
            ensure_ascii=False,
            separators=(",", ":"),
        )
        if _has_unredacted_jev_content(user_message):
            raise LlmError("jev_redaction_incomplete")
        with self._lock:
            agent = self._get_agent()
            try:
                response = agent.run_conversation(
                    user_message,
                    system_message=instruction,
                    conversation_history=[],
                )
            except Exception as exc:
                raise LlmError("terra_codex_runtime_failed:" + type(exc).__name__) from None
        reported_model = None
        if isinstance(response, dict):
            for key in ("model", "model_name", "served_model"):
                if isinstance(response.get(key), str) and response[key].strip():
                    reported_model = response[key].strip()
                    break
        if reported_model is not None and reported_model != self.model:
            raise LlmError("terra_codex_model_mismatch")
        if not isinstance(response, dict) or response.get("completed") is not True or response.get("failed") is True:
            raise LlmError("terra_codex_runtime_incomplete")
        content = response.get("final_response")
        if not isinstance(content, str):
            raise LlmError("terra_codex_missing_response_text")
        try:
            parsed = json.loads(content)
        except (TypeError, json.JSONDecodeError):
            raise LlmError("terra_codex_returned_non_json") from None
        return self._validate_answers(parsed, questions)
