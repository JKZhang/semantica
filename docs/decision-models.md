# Configurable decision models

Semantica's decision models make probabilistic judgments about text or structured
evidence. They do not replace `PolicyEngine`, authorize actions, or write the graph.
Calling `record_decision()` does not send a model request, even if a provider is
configured. A model call requires an explicit `judge()`.

## Configure once, switch by provider

Add this section to the same Semantica YAML file that holds `graph_db`:

```yaml
decision_model:
  provider: jev  # change to aixdecision to switch
  timeout_seconds: 15
  jev:
    api_key_env: TYPESAFE_API_KEY
    model: jev-1.16.0  # optional; omit to keep jev-1.14.0
  aixdecision:
    endpoint: http://127.0.0.1:8090/v1/decisions
```

- **`jev`** accepts the exact IDs **`jev-1.14.0`** (default) and
  **`jev-1.16.0`**, and uses the native
  [TypeSafe System One API](https://docs.typesafe.ai/api/system-one). Set
  `TYPESAFE_API_KEY` in the process environment. This adapter uses TypeSafe's
  native schema, not an OpenAI-compatible or DefAPI gateway schema. Floating
  aliases such as `jev-latest` are not accepted; the response must identify
  the exact requested model. Test your confidence thresholds before switching.
- **`aixdecision`** pins **aiXdecision-261115** (4B). Start the
  [official PyTorch or vLLM server](https://github.com/aixcoder-plugin/aiXdecision-4b)
  and check its `/health` endpoint before pointing Semantica at `/v1/decisions`.
  Semantica is the HTTP client; it does not start the model server or load weights.
  A trusted non-loopback private deployment requires `allow_private_ips: true`
  in the `aixdecision` profile. An authenticated reverse proxy can use
  `api_key_env` with HTTPS. Only the selected provider's credentials are read.

Construct the client again after changing the file. Provider and graph database
selection are independent, so changing one does not change the other.

## Use the same API for either provider

```python
from semantica.context import DecisionModelClient, DecisionQuestion

model = DecisionModelClient.from_config("semantica.yaml")
result = model.judge(
    {"summary": "Unit tests passed. Integration tests are still pending."},
    {
        "verified": DecisionQuestion("predicate", "Have all tests passed?"),
        "next_step": DecisionQuestion(
            "choice", "Which review step is appropriate?",
            {"review": "Ask for additional review", "finish": "Close the review"},
        ),
        "severity": DecisionQuestion(
            "score", "How serious is the remaining gap?",
            {"minor": "Non-blocking", "major": "Blocks completion"},
        ),
    },
)
print(result.provider, result.model, result.answers["verified"].probability)
```

If you already use `AgentContext`, pass
`decision_model_config="semantica.yaml"` to its constructor and call
`context.judge(state, questions)`. No graph or vector lookup is performed by
the decision client. Send only the evidence you intend to disclose to the selected
provider.

| Question kind | Normalized result |
| --- | --- |
| `predicate` | `probability` of yes. No separate confidence. |
| `choice` | Selected `choice`, probability per option, and provider `confidence`. |
| `score` | Numeric position from 0 to N − 1, probability per named level, and provider `confidence`. The order of the input levels matters. |

Thresholds and review policies belong in application code. Calibrate them on
representative data for each provider; provider confidence is not measured
accuracy. Timeouts, HTTP failures, and invalid responses raise
`DecisionModelError`. The client does not silently switch providers, guess an
answer, or execute an action. Keep secrets in environment variables, not YAML.
