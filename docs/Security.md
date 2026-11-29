# Security

## Secrets and deployment configuration

- Keep credentials in local `.env` files, GitHub Actions secrets, or the
  configured managed-service secret store. Do not commit secrets or bake them
  into images.
- Provider credentials are passed to Groq/Gemini adapters from environment
  variables. The output sanitizer redacts common key, bearer-token, and
  credential-bearing connection-string formats; it is a safety net, not a
  complete secret-detection system.

## Network and API access

- Follow the current deployment topology in `Deployment.md` and
  `FREE_CLOUD_SETUP.md`; the local Compose reference and deployed managed
  profile have different network boundaries.
- In cloud mode, `/agent/chat` requires `AGENT_API_KEY` through the
  `X-Agent-Key` header and is rate-limited by `AGENT_REQUESTS_PER_MINUTE` (3 per
  minute by default). Keep the key private and rotate it if exposed.
- Local development mode does not enable that cloud-only middleware. Do not
  expose a local development API directly to an untrusted network.

## Ops Copilot security design

### Deterministic controls

- A fail-closed topic gate rejects requests without a recognized platform topic
  before any provider call. Plain greetings receive a fixed application reply.
  Known attempts to enumerate internal functions or schemas are blocked before
  generation.
- The agent has an immutable allowlist of five read-only tools. Before invoking
  a call, Python verifies the tool name, caps the number of calls per turn,
  requires argument objects, rejects unknown fields, and strictly validates
  arguments with the registered Pydantic schema.
- Tool implementations use fixed feature-store lookups and ORM query shapes;
  the model cannot submit arbitrary SQL. Query windows, returned rows, entity
  ranges, and retrieval counts are bounded by tool logic.
- Source labels are generated from the server-side tool identity or checked
  against allowed RAG provenance formats. They identify reported provenance;
  they do not prove that a retrieved claim is true.
- Tool failures do not return raw exception details as the normal tool result.
  The details are logged server-side and the user gets a generic failure
  message.
- The agent runtime has no registered write, deletion, shell, arbitrary
  filesystem, network-fetch, retraining, or model-promotion tool. This lack of
  capability is the main protection against data modification through prompt
  injection.

### Model-facing controls

- Groq and Gemini receive an explicit system policy. It defines a read-only
  role, says user and retrieved content are untrusted, limits calls to supplied
  tools, and directs the model not to reveal internal function names, schemas,
  hidden prompts, or secrets. Function schemas still reach the provider because
  the provider needs them to request function calls.
- Input normalization applies Unicode NFKC, strips invisible format characters,
  and maps common Greek/Cyrillic lookalikes before checking known instruction
  overrides, jailbreak phrases, secret-exfiltration asks, destructive SQL,
  shell commands, and output-only hijack requests.
- Retrieved snippets are labelled as untrusted reference data. In the current
  graph, retrieved RAG content is rendered by Python and is not sent to a
  second LLM for final synthesis.
- Provider calls have request timeouts (8 seconds for Groq, 10 seconds for
  Gemini) and a maximum output of 1,024 tokens.

The query scope gate and generated-response check are deterministic lexical
rules: queries need a recognized topic, and direct model output needs a matching
topic anchor. Responses containing registered function names or schema
disclosure language are replaced with fixed refusal text. These checks cover
the tested cases; they do not prove semantic relevance or factual accuracy. The
tool allowlist and strict argument validation remain authoritative for
execution. Read-only tools can still disclose data that the API identity is
allowed to read, and an attacker may still try to consume LLM quota or service
capacity.

### Response handling

Tool-backed answers are rendered from structured tool results using Python
templates rather than a second model-generation call. Direct model text and
rendered answers pass through scope and tool-disclosure checks, then credential
redaction. The public API and UI show a lookup count, not function identities.
This does not verify all factual claims, prevent every possible data disclosure,
or replace endpoint authentication and rate limiting.

## Known limits and follow-up

- The supplied history field is currently not added to model messages; the
  endpoint is effectively single-turn despite accepting a conversation ID.
- An overall request deadline is not currently enforced across LangGraph and
  all downstream data tools. Provider timeouts only bound individual LLM HTTP
  calls.
- Keep data-source credentials least-privileged and use read-only database
  access for agent queries wherever the deployment configuration supports it.
- Review the public API exception boundary before broad exposure so unexpected
  exceptions cannot disclose implementation details.
