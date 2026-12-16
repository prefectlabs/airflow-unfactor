"""File creation shared by the migration tools."""

from pathlib import Path

from fastmcp.exceptions import ToolError


def create_file(path: Path, content: str) -> None:
    try:
        with path.open("x", encoding="utf-8") as file:
            file.write(content)
    except FileExistsError as exc:
        raise ToolError(
            f"{path} already exists. Generate files in a new directory and review the diff."
        ) from exc
