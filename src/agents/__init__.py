"""Ops Copilot package with lazy public exports.

Importing a small policy helper from this package must not load the LangGraph
runtime, database layer, or tool implementation. Service entry points can still
import the historical re-exports below on demand.
"""

from importlib import import_module

_EXPORTS = {
    "AGENT_TOOLS": ("tools", "AGENT_TOOLS"),
    "TOOL_ALLOWLIST": ("tools", "TOOL_ALLOWLIST"),
    "ALLOWLISTED_TOOL_NAMES": ("guardrails", "ALLOWLISTED_TOOL_NAMES"),
    "SecurityViolationError": ("guardrails", "SecurityViolationError"),
    "get_features": ("tools", "get_features"),
    "get_features_tool": ("tools", "get_features_tool"),
    "query_recent_predictions": ("tools", "query_recent_predictions"),
    "query_recent_predictions_tool": ("tools", "query_recent_predictions_tool"),
    "query_pipeline_status": ("tools", "query_pipeline_status"),
    "query_pipeline_status_tool": ("tools", "query_pipeline_status_tool"),
    "search_logs_and_model_cards": ("tools", "search_logs_and_model_cards"),
    "search_logs_and_model_cards_tool": ("tools", "search_logs_and_model_cards_tool"),
    "validate_tool_execution": ("guardrails", "validate_tool_execution"),
    "check_prompt_injection": ("guardrails", "check_prompt_injection"),
    "isolate_retrieved_content": ("guardrails", "isolate_retrieved_content"),
    "sanitize_output": ("guardrails", "sanitize_output"),
    "CopilotState": ("state", "CopilotState"),
    "BaseLLMProvider": ("providers", "BaseLLMProvider"),
    "GroqProvider": ("providers", "GroqProvider"),
    "GeminiProvider": ("providers", "GeminiProvider"),
    "MockLLMProvider": ("providers", "MockLLMProvider"),
    "get_llm_provider": ("providers", "get_llm_provider"),
    "create_copilot_graph": ("graph", "create_copilot_graph"),
    "run_copilot": ("graph", "run_copilot"),
}

__all__ = list(_EXPORTS)


def __getattr__(name: str):
    """Load a public symbol only when a caller requests it."""
    try:
        module_name, attribute_name = _EXPORTS[name]
    except KeyError as exc:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}") from exc
    value = getattr(import_module(f"{__name__}.{module_name}"), attribute_name)
    globals()[name] = value
    return value
