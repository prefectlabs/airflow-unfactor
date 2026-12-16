"""Exercise migration file handling through the MCP protocol."""

import json

import pytest
from fastmcp import Client

from airflow_unfactor.server import mcp


@pytest.mark.asyncio
async def test_tool_annotations():
    async with Client(mcp) as client:
        tools = await client.list_tools()
    for tool in tools:
        hints = tool.annotations
        assert hints is not None
        wire = hints.model_dump(by_alias=True)
        assert wire["readOnlyHint"] == (
            tool.name in {"read_dag", "lookup_concept", "validate", "search_prefect_docs"}
        )
        assert wire["openWorldHint"] == (tool.name == "search_prefect_docs")
        assert wire["destructiveHint"] is False


@pytest.mark.asyncio
async def test_scaffold_preserves_existing_project(tmp_path):
    readme = tmp_path / "README.md"
    readme.write_text("mine")
    async with Client(mcp) as client:
        result = await client.call_tool(
            "scaffold", {"output_directory": str(tmp_path)}, raise_on_error=False
        )
    assert result.is_error
    assert "empty directory" in result.content[0].text
    assert list(tmp_path.iterdir()) == [readme]
    assert readme.read_text() == "mine"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "options",
    [
        {"workspace": ".."},
        {"flow_names": ["../other"]},
        {"flow_names": ["/other"]},
        {"workspace": r"nested\dir"},
        {"schedule_interval": "@daily", "include_prefect_yaml": False},
    ],
)
async def test_scaffold_rejects_invalid_options_before_writing(tmp_path, options):
    async with Client(mcp) as client:
        result = await client.call_tool(
            "scaffold", {"output_directory": str(tmp_path), **options}, raise_on_error=False
        )
    assert result.is_error
    assert not list(tmp_path.iterdir())


@pytest.mark.asyncio
async def test_scaffold_then_deploy_and_report(tmp_path):
    output = {"output_directory": str(tmp_path)}
    async with Client(mcp) as client:
        result = await client.call_tool("scaffold", {**output, "include_prefect_yaml": False})
        assert "prefect.yaml" not in json.loads(result.content[0].text)["created_files"]
        assert not (tmp_path / "prefect.yaml").exists()
        for tool, filename, args in [
            (
                "generate_deployment",
                "prefect.yaml",
                {"flows": [{"flow_name": "etl", "entrypoint": "flow.py:etl"}]},
            ),
            (
                "generate_migration_report",
                "MIGRATION.md",
                {"decisions": [], "dag_path": "dag.py", "flow_path": "flow.py"},
            ),
        ]:
            path = tmp_path / filename
            await client.call_tool(tool, {**output, **args})
            assert path.read_text()
            path.write_text("manual edits")
            result = await client.call_tool(tool, {**output, **args}, raise_on_error=False)
            assert result.is_error
            assert "already exists" in result.content[0].text
            assert path.read_text() == "manual edits"


@pytest.mark.asyncio
async def test_deployment_leaves_dangling_link_alone(tmp_path):
    target = tmp_path / "elsewhere"
    (tmp_path / "prefect.yaml").symlink_to(target)
    async with Client(mcp) as client:
        result = await client.call_tool(
            "generate_deployment",
            {"output_directory": str(tmp_path), "flows": []},
            raise_on_error=False,
        )
    assert result.is_error
    assert not target.exists()
