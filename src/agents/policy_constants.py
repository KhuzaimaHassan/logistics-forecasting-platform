"""Lightweight policy values shared by agent guardrails and tool registry."""

# Keep this set aligned with ``TOOL_ALLOWLIST`` in tools.py. The registry test
# enforces equality while allowing front ends to import response policy without
# importing LangChain, database models, or the executor implementation.
ALLOWLISTED_TOOL_NAMES = frozenset(
    {
        "get_features",
        "query_recent_predictions",
        "query_pipeline_status",
        "search_logs_and_model_cards",
        "query_drift_reports",
    }
)
