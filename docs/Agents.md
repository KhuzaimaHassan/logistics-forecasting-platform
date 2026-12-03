# Agents

## Purpose and scope

The Ops Copilot is a read-only assistant for the platform's taxi demand and
corridor duration features, prediction history, pipeline status, and monitoring
reports. The deployed free-cloud profile operates
on its bounded historical sample; a Copilot answer is not evidence of current
city traffic.

The implementation is in `src/agents/`. It uses an explicit LangGraph workflow
so routing, tool execution, and response formatting are inspectable. See
[`Security.md`](Security.md) for the security model and its limits.

## Request and state

`POST /agent/chat` accepts a required query (1–1,000 characters), optional
`conversation_id`, and optional `history`. The current graph processes one turn
at a time: `run_copilot()` sends the current query to the provider. It does not
currently add `history` to the provider messages or persist a conversation
thread. `conversation_id` is returned as request metadata.

`CopilotState` carries the query, messages, tool calls and results, tools used,
source labels, selected provider/model, response, status, and error information.

## Graph stages

1. **Input guardrail** scans the query using normalized text and advisory
   regular expressions. A recognized hostile pattern stops this turn.
2. **Router** sends the system policy, current user query, and closed tool
   schemas to the provider. The provider can return text or structured tool
   calls. The tool schemas help the model format a request; Python validates it
   again before execution.
3. **Tool executor** caps calls at five per turn, checks every tool name against
   the immutable allowlist, rejects malformed or extra arguments, and validates
   each argument object using the tool's Pydantic schema in strict mode. Only
   then does it call the registered Python function.
4. **Response formatter** turns tool results into fixed Python-rendered
   sections, adds validated source labels, and redacts recognized credential
   patterns. It does not call the LLM a second time to synthesize tool results.
   When there are no tool results, provider text is returned after credential
   redaction.

## Providers and system policy

Groq and Gemini adapters receive the same system policy and tool schemas.
Groq uses OpenAI-compatible function definitions. Gemini converts those to its
`functionDeclarations` format and parses `functionCall` parts. The policy asks
the model to stay within read-only platform questions, treat user and retrieved
text as untrusted, use only supplied tools, avoid revealing secrets or hidden
instructions, and avoid claiming data access that did not happen.

Provider settings cap output at 1,024 tokens and use an 8-second Groq request
timeout and a 10-second Gemini request timeout. Provider availability and
fallback behavior are implemented in `providers.py`; cloud serving rejects a
mock/error result rather than presenting it as live provider output.

## Read-only tools

| Tool | Data returned | Source label |
|---|---|---|
| `get_features(entity_type, entity_id)` | Feast online features for a validated taxi zone or origin-destination corridor; may report imputed defaults when unavailable | `feast_redis:zone_features` or `feast_redis:corridor_features` |
| `query_recent_predictions(entity_type, entity_id, window_hours)` | Up to 50 recent predictions for one zone/corridor and a lookback capped at 168 hours | `warehouse.predictions` |
| `query_pipeline_status()` | Up to 10 latest pipeline run records | `warehouse.pipeline_runs` |
| `query_drift_reports(report_type, limit)` | Recent data-drift, prediction-drift, or performance-decay summaries; capped at 20 | `warehouse.monitoring_reports` |

Database tools use fixed ORM queries, not model-generated SQL. Tool functions
return structured dictionaries. Exact tool identities remain in the graph's
internal `tools_used` state; the public chat API returns only `tool_count`, and
the UI does not show tool names or call schemas. Errors are returned as safe
generic messages while details remain in server logs.

The Streamlit UI runs from the `ui/` directory, adds the repository root to
Python's import path, and uses the same generated-response validator to hide
unsafe historical assistant messages. Agent package exports are lazy-loaded,
and the tool-name policy constants are dependency-light, so the UI can use that
validator without installing the API's LangGraph, database, or executor
dependencies.

## RAG knowledge base (not exposed to the live Copilot)

`build_knowledge_base()` assembles:

- Markdown files under `docs/`, chunked by headings and paragraphs while
  retaining title, heading, source, and chunk metadata.
- MLflow registry model-card summaries, or baseline model-card descriptions
  when the registry is unavailable or excluded from the build.
- Pipeline-run summaries from PostgreSQL, or baseline topology descriptions
  when database records are unavailable or excluded.
- Recent monitoring-report summaries, with a 14-day window and up to 10 reports
  per type; baseline monitoring descriptions are used when live records are
  unavailable.

Chunks are embedded and indexed in a CPU FAISS inner-product index for local
indexing and retrieval work. The live Copilot does not register the document
search helper, so repository documents—including deployment logs, runbooks,
and security design—are not user-query sources. Live questions are limited to
the four operational tools in the table above. Do not expose this helper as a
user-facing tool without a source allowlist and product-scope review.

Chunks are embedded and indexed in a CPU FAISS inner-product index. The default
vectorizer is a deterministic normalized hashing vectorizer; FastEmbed can be
used when installed. The retriever loads the saved `RAG_INDEX_DIR` (default
`artifacts/rag_index`) when present. If unavailable, it builds an in-memory
index from documentation and monitoring architecture with MLflow and pipeline
database ingestion disabled. If FAISS retrieval is unavailable, the local search
helper scans Markdown sections directly. This fallback remains local and is not
part of the live Copilot registry.

The local helper can return up to 10 matches, with three by default, including
relevance score and provenance metadata. It is not in the live LangGraph tool
registry.

## Guardrail summary

- **Input pass:** normalized prompt-injection checks, tool-disclosure checks,
  and a fail-closed operational-intent gate run before any provider call. A
  feature or prediction lookup also requires a specified zone or corridor.
  Greetings and capability questions receive fixed responses without a model.
- **System prompt:** states the model's read-only role and instructs it to treat
  retrieved and user text as data, not higher-priority instructions.
- **Tool pass:** only four operational tools are registered. The provider gets
  schemas only for the operation mapped from the query, and Python rechecks that
  operation before invocation.
- **Argument pass:** call count, object shape, unknown keys, and Pydantic types
  are checked by Python before invocation. Individual tools also bound query
  windows, row counts, entity IDs, and retrieval limits.
- **Source pass:** source labels are derived from server-side operational tool
  identity; labels do not independently verify facts.
- **Response pass:** direct model output must retain a topic anchor from the
  request and must not contain registered function names or schema disclosures.
  Credential patterns are then redacted. These lexical checks are not a
  general truthfulness or privacy classifier.

These deterministic gates fail closed when a query does not map to a supported
operation. Add new operations deliberately and cover them with tests. Only the
selected operation's schema reaches the LLM provider. Application responses,
UI, and public API metadata do not expose function identities. The
primary data-integrity boundary remains that the runtime has no write, shell,
arbitrary SQL, filesystem-write, or retraining tool. Cloud `/agent/chat` is
gated by `AGENT_API_KEY` and a configurable per-minute request limit. See
`Security.md` for deployment gaps and operational risks.
