import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from unittest.mock import Mock

import pytest
import requests

from semantica.context import AgentContext, DecisionModelClient, DecisionModelError, DecisionQuestion
from semantica.context import decision_model_client as module
from semantica.utils.exceptions import ConfigurationError, ValidationError


QUESTIONS = {
    "ready": DecisionQuestion("predicate", "Is the change ready?"),
    "route": DecisionQuestion("choice", "Where next?", {"review": "Review it", "done": "Finish"}),
    "severity": DecisionQuestion("score", "How risky?", {"low": "Minor", "high": "Serious"}),
}
STATE = {"tests": "pending"}
JEV = {
    "model": "jev-1.14.0",
    "answers": {
        "ready": {"type": "noul", "noul": 0.1},
        "route": {"type": "choice", "choice": "review", "confidence": 0.8,
                  "probabilities": {"review": 0.9, "done": 0.1}},
        "severity": {"type": "score", "score": 0.7, "confidence": 0.4,
                     "probabilities": {"0": 0.3, "1": 0.7}},
    },
}
AIX = {
    "model": "aiXdecision-261115",
    "answers": [
        {"name": "severity", "type": "score", "score": 0.7, "confidence": 0.4,
         "probabilities": [{"value": 1, "label": "high", "probability": 0.7},
                           {"value": 0, "label": "low", "probability": 0.3}]},
        {"name": "ready", "type": "predicate", "probability": 0.1},
        {"name": "route", "type": "choice", "choice": "review", "confidence": 0.8,
         "probabilities": [{"value": "review", "probability": 0.9},
                           {"value": "done", "probability": 0.1}]},
    ],
}


def mock_response(payload, status=200):
    response = requests.Response()
    response.status_code = status
    response._content = json.dumps(payload).encode()
    response._content_consumed = True
    return response


def test_same_business_call_switches_using_yaml(tmp_path, monkeypatch):
    monkeypatch.setenv("SEM_TEST_JEV_KEY", "synthetic-key")
    endpoint = "https://api.typesafe.ai/v1/systemone"
    aix_endpoint = "http://127.0.0.1:8090/v1/decisions"
    path = tmp_path / "semantica.yaml"
    requests_seen = []

    def transport(method, url, **kwargs):
        requests_seen.append((method, url, kwargs))
        return mock_response({endpoint: JEV, aix_endpoint: AIX}[url])

    monkeypatch.setattr(module, "request_with_ssrf_guard", transport)

    def run(provider):
        path.write_text(
            f"graph_db:\n  dialect: nebula\ndecision_model:\n  provider: {provider}\n"
            "  timeout_seconds: 3\n  jev:\n    api_key_env: SEM_TEST_JEV_KEY\n"
            f"  aixdecision:\n    endpoint: {aix_endpoint}\n"
        )
        return AgentContext(vector_store=Mock(), decision_model_config=path).judge(STATE, QUESTIONS)

    first, second = run("jev"), run("aixdecision")
    assert first.answers == second.answers
    assert first.model == "jev-1.14.0" and second.model == "aiXdecision-261115"
    assert first.answers["ready"].probability == 0.1 and first.answers["ready"].confidence is None
    assert first.answers["route"].choice == "review"
    assert first.answers["severity"].probabilities == {"low": 0.3, "high": 0.7}
    jev, aix = (capture[2] for capture in requests_seen)
    assert [(method, url) for method, url, _ in requests_seen] == [("POST", endpoint), ("POST", aix_endpoint)]
    assert jev["headers"] == {"Authorization": "Bearer synthetic-key"} and aix["headers"] == {}
    assert jev["json"] == {
        "model": "jev-1.14.0", "state": STATE,
        "questions": {
            "ready": {"type": "noul", "instructions": "Is the change ready?"},
            "route": {"type": "choice", "instructions": "Where next?", "criteria": QUESTIONS["route"].options},
            "severity": {"type": "score", "instructions": "How risky?", "criteria": ["Minor", "Serious"]},
        },
    }
    assert aix["json"] == {
        "model": "aiXdecision-261115",
        "input": [{"role": "user", "content": [{"type": "input_json", "data": STATE}]}],
        "questions": [
            {"type": "predicate", "name": "ready", "instructions": "Is the change ready?"},
            {"type": "choice", "name": "route", "instructions": "Where next?",
             "choices": [{"value": "review", "description": "Review it"}, {"value": "done", "description": "Finish"}]},
            {"type": "score", "name": "severity", "instructions": "How risky?",
             "levels": [{"label": "low", "description": "Minor"}, {"label": "high", "description": "Serious"}]},
        ],
    }
    assert not jev["allow_private_ips"] and aix["allow_private_ips"]
    assert all(x["max_redirects"] == 0 and x["timeout"] == 3 for x in (jev, aix))


@pytest.mark.parametrize("configured,returned", [
    (None, "jev-1.14.0"),
    ("jev-1.14.0", "jev-1.14.0"),
    ("jev-1.16.0", "jev-1.16.0"),
    ("jev-1.16.0", "jev-1.14.0"),
])
def test_jev_version_from_yaml(configured, returned, tmp_path, monkeypatch):
    path = tmp_path / "semantica.yaml"
    path.write_text("decision_model:\n  provider: jev\n"
                    + (f"  jev:\n    model: {configured}\n" if configured else ""))
    monkeypatch.setenv("TYPESAFE_API_KEY", "synthetic-key")
    transport = Mock(return_value=mock_response({**JEV, "model": returned}))
    monkeypatch.setattr(module, "request_with_ssrf_guard", transport)
    client = DecisionModelClient.from_config(path)
    requested = configured or "jev-1.14.0"
    if requested == returned:
        result = client.judge(STATE, QUESTIONS)
        assert result.model == requested
        assert result.answers["route"].choice == "review"
    else:
        with pytest.raises(DecisionModelError):
            client.judge(STATE, QUESTIONS)
    transport.assert_called_once()
    assert transport.call_args.kwargs["json"] == {**module._Jev.encode(requested, STATE, QUESTIONS)}


@pytest.mark.parametrize("model", [None, 1.16, [], "jev-latest", "jev-preview", "jev-1.15.0"])
def test_reject_unrecognized_jev_model(model):
    with pytest.raises(ConfigurationError, match=r"jev\.model"):
        DecisionModelClient("jev", profile={"model": model}, timeout_seconds=3)


@pytest.mark.parametrize("selected", ["jev", "aixdecision"])
def test_jev_version_not_valid_for_aixdecision(selected):
    with pytest.raises(ConfigurationError):
        DecisionModelClient.from_config({"decision_model": {
            "provider": selected, "aixdecision": {"model": "jev-1.16.0"},
        }})


def test_loopback_http_contract():
    seen = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            seen.append((self.path, json.loads(self.rfile.read(int(self.headers["Content-Length"])))))
            data = json.dumps(AIX).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            client = DecisionModelClient.from_config({"decision_model": {
                "provider": "aixdecision", "aixdecision": {
                    "endpoint": f"http://127.0.0.1:{server.server_port}/v1/decisions"
                },
            }})
            assert client.judge("Synthetic evidence", QUESTIONS).answers["severity"].score == 0.7
            assert seen[0][0] == "/v1/decisions" and seen[0][1]["input"] == "Synthetic evidence"
        finally:
            server.shutdown()
            thread.join()


@pytest.mark.parametrize("settings", [
    {"provider": "unknown"},
    {"provider": "aixdecision", "timeout_seconds": False},
    {"provider": "aixdecision", "timeout_seconds": float("nan")},
    {"provider": "jev", "jev": {"endpoint": "http://api.typesafe.ai/v1/systemone"}},
    {"provider": "jev", "jev": {"allow_private_ips": True}},
    {"provider": "aixdecision", "aixdecision": {"endpoint": "http://someone:pass@127.0.0.1"}},
    {"provider": "aixdecision", "aixdecision": {"api_key": "not-here"}},
    {"provider": "aixdecision", "aixdecision": {"allow_private_ips": "false"}},
])
def test_invalid_config(settings):
    with pytest.raises(ConfigurationError):
        DecisionModelClient.from_config({"decision_model": settings})


@pytest.mark.parametrize("payload,status", [
    ({"model": "wrong", "answers": []}, 200),
    ({"model": AIX["model"], "answers": []}, 200),
    ({"model": AIX["model"], "answers": [AIX["answers"][1]] * 3}, 200),
    ({"model": AIX["model"], "answers": [AIX["answers"][0], {
        "name": "ready", "type": "predicate", "probability": True}, AIX["answers"][2]]}, 200),
    ({"model": AIX["model"], "answers": [*AIX["answers"][:2], {"name": "route", "type": "choice",
        "choice": "not-an-option", "probabilities": AIX["answers"][2]["probabilities"], "confidence": 0.9}]}, 200),
    ({"input": "secret document echoed by provider"}, 500),
])
def test_invalid_response_does_not_fallback_or_leak(payload, status, monkeypatch):
    transport = Mock(return_value=mock_response(payload, status))
    monkeypatch.setattr(module, "request_with_ssrf_guard", transport)
    client = DecisionModelClient.from_config({"decision_model": {"provider": "aixdecision"}})
    with pytest.raises(DecisionModelError) as exc:
        client.judge(STATE, QUESTIONS)
    assert "secret document" not in str(exc.value)
    transport.assert_called_once()


def test_not_configured_and_missing_key_do_not_call_network(monkeypatch):
    transport = Mock()
    monkeypatch.setattr(module, "request_with_ssrf_guard", transport)
    monkeypatch.delenv("TYPESAFE_API_KEY", raising=False)
    with pytest.raises(ValueError, match="configure decision_model_config"):
        AgentContext(vector_store=Mock()).judge(STATE, QUESTIONS)
    client = DecisionModelClient.from_config({"decision_model": {"provider": "jev"}})
    with pytest.raises(ConfigurationError, match="environment variable"):
        client.judge(STATE, QUESTIONS)
    with pytest.raises(ValidationError, match="options"):
        client.judge(STATE, {"route": DecisionQuestion("choice", "Choose", {"solo": "One"})})
    transport.assert_not_called()


def test_timeout_is_reported_without_switching_provider(monkeypatch):
    transport = Mock(side_effect=requests.Timeout("secret request body"))
    monkeypatch.setattr(module, "request_with_ssrf_guard", transport)
    client = DecisionModelClient.from_config({"decision_model": {"provider": "aixdecision"}})
    with pytest.raises(DecisionModelError, match="aixdecision") as exc:
        client.judge(STATE, QUESTIONS)
    assert "secret" not in str(exc.value)
    transport.assert_called_once()


def test_recording_with_provider_configured_does_not_invoke_it(monkeypatch):
    transport = Mock()
    monkeypatch.setattr(module, "request_with_ssrf_guard", transport)
    context = AgentContext(
        vector_store=Mock(), knowledge_graph=Mock(), decision_tracking=True,
        decision_model_config={"decision_model": {"provider": "jev"}},
    )
    assert context.record_decision("testing", "a scenario", "a reason", "approved", 0.8)
    transport.assert_not_called()
