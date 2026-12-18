"""Opt-in probabilistic judgments, separate from decision recording and rules."""

from collections.abc import Mapping
from dataclasses import dataclass
import json
import os
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlsplit

import requests

from ..ingest.ssrf import request_with_ssrf_guard
from ..utils.exceptions import ConfigurationError, ValidationError


class DecisionModelError(RuntimeError):
    """The selected provider could not return a valid decision-model result."""


@dataclass(frozen=True)
class DecisionQuestion:
    """A named yes/no, multiple-choice, or ordered-score judgment.

    For choice and score, options map stable names to descriptions. Insertion
    order defines the levels for a score, from lowest (0) to highest.
    """

    kind: Literal["predicate", "choice", "score"]
    instructions: str
    options: Mapping[str, str] | None = None


@dataclass(frozen=True)
class DecisionAnswer:
    """A normalized model answer, not an authorization or business decision."""

    kind: str
    probability: float | None = None  # Probability of yes, predicate only.
    choice: str | None = None
    score: float | None = None  # On the ordered 0..N-1 scale, not a probability.
    probabilities: dict[str, float] | None = None
    confidence: float | None = None  # Provider-specific, not calibrated accuracy.


@dataclass(frozen=True)
class DecisionJudgment:
    provider: str
    model: str
    answers: dict[str, DecisionAnswer]


def _valid_text(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _number(value: Any, maximum: float = 1) -> float:
    if type(value) not in (float, int) or not 0 <= value <= maximum:
        raise ValueError("invalid numeric result")
    return float(value)


class _Jev:
    model = "jev-1.14.0"
    supported_models = frozenset({model, "jev-1.16.0"})
    endpoint = "https://api.typesafe.ai/v1/systemone"
    key_env = "TYPESAFE_API_KEY"

    @staticmethod
    def encode(model, state, questions):
        encoded = {}
        for name, question in questions.items():
            wire = {"type": "noul" if question.kind == "predicate" else question.kind,
                    "instructions": question.instructions}
            if question.kind == "choice":
                wire["criteria"] = dict(question.options)
            elif question.kind == "score":
                wire["criteria"] = list(question.options.values())
            encoded[name] = wire
        return {"model": model, "state": state, "questions": encoded}

    @staticmethod
    def decode(answers, questions):
        if not isinstance(answers, dict) or answers.keys() != questions.keys():
            raise ValueError("unexpected answer names")
        for name, question in questions.items():
            answer = answers[name]
            if question.kind == "predicate":
                if answer["type"] != "noul":
                    raise ValueError("unexpected answer type")
                yield name, DecisionAnswer("predicate", probability=_number(answer["noul"]))
                continue
            options = list(question.options)
            distribution = answer["probabilities"]
            if question.kind == "score":
                indices = [str(i) for i in range(len(options))]
                if distribution.keys() != set(indices):
                    raise ValueError("unexpected score levels")
                distribution = dict(zip(options, (distribution[i] for i in indices), strict=True))
            yield name, _ranked(question.kind, options, answer, distribution)


class _AiXdecision:
    model = "aiXdecision-261115"
    endpoint = "http://127.0.0.1:8090/v1/decisions"
    key_env = None

    @staticmethod
    def encode(model, state, questions):
        if isinstance(state, dict):
            state = [{"role": "user", "content": [{"type": "input_json", "data": state}]}]
        encoded = []
        for name, question in questions.items():
            wire = {"type": question.kind, "name": name, "instructions": question.instructions}
            if question.kind == "choice":
                wire["choices"] = [
                    {"value": value, "description": text} for value, text in question.options.items()
                ]
            elif question.kind == "score":
                wire["levels"] = [
                    {"label": label, "description": text} for label, text in question.options.items()
                ]
            encoded.append(wire)
        return {"model": model, "input": state, "questions": encoded}

    @staticmethod
    def decode(answers, questions):
        if not isinstance(answers, list) or len(answers) != len(questions):
            raise ValueError("unexpected answer count")
        by_name = {item["name"]: item for item in answers}
        if by_name.keys() != questions.keys():
            raise ValueError("unexpected answer names")
        for name, question in questions.items():
            answer = by_name[name]
            if question.kind == "predicate":
                if answer["type"] != "predicate":
                    raise ValueError("unexpected answer type")
                yield name, DecisionAnswer("predicate", probability=_number(answer["probability"]))
                continue
            options = list(question.options)
            entries = answer["probabilities"]
            if not isinstance(entries, list) or len(entries) != len(options):
                raise ValueError("unexpected distribution length")
            if question.kind == "score":
                levels = {entry["value"]: entry for entry in entries if type(entry["value"]) is int}
                if levels.keys() != set(range(len(options))):
                    raise ValueError("unexpected score levels")
                distribution = {key: levels[i]["probability"] for i, key in enumerate(options)}
            else:
                distribution = {entry["value"]: entry["probability"] for entry in entries}
            yield name, _ranked(question.kind, options, answer, distribution)


def _ranked(kind, options, answer, distribution):
    if answer["type"] != kind or not isinstance(distribution, dict) or distribution.keys() != set(options):
        raise ValueError("unexpected answer type or distribution")
    probabilities = {name: _number(distribution[name]) for name in options}
    if abs(sum(probabilities.values()) - 1) > 0.02:
        raise ValueError("incomplete probability mass")
    confidence = _number(answer["confidence"])
    if kind == "choice":
        choice = answer["choice"]
        if not isinstance(choice, str) or choice not in probabilities:
            raise ValueError("unknown choice")
        return DecisionAnswer(kind, choice=choice, probabilities=probabilities, confidence=confidence)
    return DecisionAnswer(kind, score=_number(answer["score"], len(options) - 1),
                          probabilities=probabilities, confidence=confidence)


_PROVIDERS = {"jev": _Jev, "aixdecision": _AiXdecision}


class DecisionModelClient:
    """Select an explicit judgment provider without coupling it to graph storage."""

    @classmethod
    def from_config(cls, config: Mapping[str, Any] | str | Path) -> "DecisionModelClient":
        """Read a top-level decision_model mapping or a Semantica YAML/JSON file."""
        if not isinstance(config, Mapping):
            from ..core.config_manager import ConfigManager

            config = ConfigManager().load_from_file(config).to_dict()
        settings = config.get("decision_model")
        if not isinstance(settings, Mapping):
            raise ConfigurationError("decision_model must be a mapping")
        provider = settings.get("provider")
        if not isinstance(provider, str) or provider not in _PROVIDERS:
            raise ConfigurationError("decision_model.provider must be jev or aixdecision")
        if settings.keys() - ({"provider", "timeout_seconds"} | _PROVIDERS.keys()):
            raise ConfigurationError("unknown decision_model configuration key")
        aix_profile = settings.get("aixdecision")
        if isinstance(aix_profile, Mapping) and "model" in aix_profile:
            raise ConfigurationError("decision_model.aixdecision does not accept a model override")
        profile = settings.get(provider, {})
        return cls(provider, profile=profile, timeout_seconds=settings.get("timeout_seconds", 15))

    def __init__(self, provider: str, *, profile: Mapping[str, Any], timeout_seconds: float):
        if not isinstance(provider, str) or provider not in _PROVIDERS:
            raise ConfigurationError("decision_model.provider must be jev or aixdecision")
        adapter = _PROVIDERS[provider]
        fields = {"endpoint", "api_key_env", "allow_private_ips"}
        if provider == "jev":
            fields.add("model")
        if not isinstance(profile, Mapping) or profile.keys() - fields:
            raise ConfigurationError("invalid decision_model provider profile")
        model = profile.get("model", adapter.model)
        if provider == "jev" and (not isinstance(model, str) or model not in _Jev.supported_models):
            raise ConfigurationError("decision_model.jev.model must be jev-1.14.0 or jev-1.16.0")
        if type(timeout_seconds) not in (int, float) or not 0 < timeout_seconds <= 300:
            raise ConfigurationError("decision_model.timeout_seconds must be in (0, 300]")
        endpoint = profile.get("endpoint", adapter.endpoint)
        try:
            if not _valid_text(endpoint) or any(c.isspace() or ord(c) < 32 for c in endpoint):
                raise ValueError
            parsed = urlsplit(endpoint)
            if (parsed.scheme not in ("https", "http") or not parsed.hostname
                    or parsed.username is not None or parsed.password is not None
                    or parsed.query or parsed.fragment or parsed.port == 0):
                raise ValueError
        except ValueError:
            raise ConfigurationError("invalid decision_model endpoint") from None
        key_env = profile.get("api_key_env", adapter.key_env)
        if (provider == "jev" or key_env is not None) and (
            not _valid_text(key_env) or not key_env.isascii()
            or not key_env.isidentifier() or parsed.scheme != "https"
        ):
            raise ConfigurationError("decision_model API keys require an environment variable and HTTPS")
        private = profile.get("allow_private_ips", provider == "aixdecision" and parsed.hostname in
                              {"127.0.0.1", "::1", "localhost"})
        if type(private) is not bool or (provider == "jev" and private):
            raise ConfigurationError("only aiXdecision may allow a private endpoint")
        self.provider = provider
        self.model = model
        self._adapter = adapter
        self._endpoint = endpoint
        self._private = private
        self._timeout = timeout_seconds
        self._key_env = key_env

    def judge(
        self, state: str | dict[str, Any], questions: Mapping[str, DecisionQuestion]
    ) -> DecisionJudgment:
        """Send caller-selected evidence only, without writes or implicit fallback."""
        if not (_valid_text(state) or isinstance(state, dict)):
            raise ValidationError("decision-model state must be nonblank text or a JSON object")
        try:
            json.dumps(state, allow_nan=False)
        except (TypeError, ValueError):
            raise ValidationError("decision-model state must be JSON-serializable") from None
        if not isinstance(questions, Mapping) or not 1 <= len(questions) <= 100:
            raise ValidationError("supply between 1 and 100 named decision questions")
        questions = dict(questions)
        for name, question in questions.items():
            if (not _valid_text(name) or not isinstance(question, DecisionQuestion)
                    or not _valid_text(question.instructions)):
                raise ValidationError("invalid decision question")
            options = question.options
            if question.kind == "predicate" and options is None:
                continue
            maximum = {"choice": 255, "score": 10}.get(question.kind, 0)
            if (not isinstance(options, Mapping) or not 2 <= len(options) <= maximum
                    or not all(_valid_text(k) and _valid_text(v) for k, v in options.items())):
                raise ValidationError("invalid decision question type or options")
            questions[name] = DecisionQuestion(question.kind, question.instructions, dict(options))

        headers = {}
        if self._key_env is not None:
            token = os.getenv(self._key_env)
            if not token or not token.isascii() or not all(33 <= ord(c) <= 126 for c in token):
                raise ConfigurationError("missing or invalid decision-model API key environment variable")
            headers["Authorization"] = f"Bearer {token}"

        try:
            with requests.Session() as session:
                # Do not pick up implicit netrc credentials or environment proxies.
                session.trust_env = False
                with request_with_ssrf_guard(
                    "POST", self._endpoint,
                    session=session,
                    json=self._adapter.encode(self.model, state, questions),
                    headers=headers, timeout=self._timeout, allow_private_ips=self._private,
                    allow_private_ips_on_redirect=False, max_redirects=0,
                ) as response:
                    response.raise_for_status()
                    if not 200 <= response.status_code < 300:
                        raise ValueError("unexpected HTTP status")
                    body = response.json()
            if body["model"] != self.model:
                raise ValueError("unexpected model")
            answers = dict(self._adapter.decode(body["answers"], questions))
        except (requests.RequestException, ValidationError, AttributeError, ValueError, KeyError, TypeError):
            # Provider bodies can contain the input; do not propagate them into logs/traces.
            raise DecisionModelError(f"{self.provider} decision request failed or returned invalid data") from None
        return DecisionJudgment(self.provider, self.model, answers)
