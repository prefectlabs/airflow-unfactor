"""External MCP client for Prefect documentation search.

Uses FastMCP Client to communicate with the Prefect MCP server
via the Streamable HTTP transport. Errors are returned explicitly.
"""

import asyncio
import os
from typing import Any

from fastmcp import Client

# Defaults
DEFAULT_PREFECT_URL = "https://docs.prefect.io/mcp"
DEFAULT_TIMEOUT = 15.0


async def search_prefect_mcp(query: str) -> dict[str, Any]:
    """Search Prefect documentation via the Prefect MCP server.

    Configuration via environment variables:
        MCP_PREFECT_ENABLED: "true" (default) or "false"
        MCP_PREFECT_URL: MCP server URL (default: https://docs.prefect.io/mcp)

    Args:
        query: Search query for Prefect docs.

    Returns:
        Dict with search results, or {"error": "..."} on failure.
    """
    enabled = os.getenv("MCP_PREFECT_ENABLED", "true").lower() != "false"
    if not enabled:
        return {"error": "Prefect MCP search is disabled (MCP_PREFECT_ENABLED=false)"}

    url = os.getenv("MCP_PREFECT_URL", DEFAULT_PREFECT_URL).rstrip("/")

    try:
        async with asyncio.timeout(DEFAULT_TIMEOUT), Client(url) as client:
            result = await client.call_tool("search_prefect", {"query": query})
            results = [item.text for item in result.content if item.type == "text"]
            return {"results": results, "query": query, "source": url}
    except TimeoutError:
        return {"error": f"Prefect MCP request timed out after {DEFAULT_TIMEOUT}s"}
    except Exception as e:
        error_msg = str(e)
        if "connect" in error_msg.lower() or "refused" in error_msg.lower():
            return {
                "error": f"Cannot connect to Prefect MCP at {url}. Use lookup_concept for offline mappings."
            }
        if "timeout" in error_msg.lower():
            return {"error": f"Prefect MCP request timed out after {DEFAULT_TIMEOUT}s"}
        return {"error": f"Prefect MCP error: {error_msg}"}
