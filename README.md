# Airflow Unfactor

Airflow Unfactor helps an AI coding assistant convert Apache Airflow DAGs into Prefect flows. The local MCP server reads your DAG, looks up Prefect equivalents, and checks the syntax of the code your assistant writes.

This is the PrefectLabs fork of [George Coyne’s Airflow Unfactor](https://github.com/gabcoyne/airflow-unfactor). The commands below use the PrefectLabs branch. The original PyPI release does not include the file protections or updated documentation search.

## Convert your first DAG

Install Git and [uv](https://docs.astral.sh/uv/getting-started/installation/) and use a coding assistant that supports local MCP servers. With Claude Code, run this in your project directory.

```bash
claude mcp add airflow-unfactor -- uvx --from git+https://github.com/prefectlabs/airflow-unfactor.git@main airflow-unfactor
```

For other clients, add this entry to your MCP configuration.

```json
{
  "mcpServers": {
    "airflow-unfactor": {
      "command": "uvx",
      "args": ["--from", "git+https://github.com/prefectlabs/airflow-unfactor.git@main", "airflow-unfactor"]
    }
  }
}
```

Start a new session. The assistant receives the full DAG source, so remove credentials and use a model approved for your code. Try the [example](#example) below or substitute your own DAG path.

> Use airflow-unfactor to convert `dags/my_etl.py` into a Prefect 3 flow in `flows/my_etl.py`. Leave the DAG unchanged. Validate the flow and list any scheduling, retry, or connection settings I need to configure separately.

Review the generated code before running it. Syntax validation cannot verify behavior. Run both workflows with the same test inputs in an isolated environment and compare results before switching schedules.

## File access and documentation search

Run the server with access only to the project files you intend to share. It can read paths available to your account. The optional `search_prefect_docs` tool sends its query to the Prefect documentation server. Set `MCP_PREFECT_ENABLED=false` in the server environment to disable it.

Use `scaffold` in a new or empty directory. If you plan to call `generate_deployment`, set `include_prefect_yaml` to `false` when scaffolding and provide the schedule during deployment generation. The write tools refuse to replace existing files. To update a project, generate files in a separate directory and review the diff.

## How It Works

The server exposes seven tools over MCP. The LLM reads raw DAG source code, looks up translation knowledge, and generates the Prefect flow.

| Tool | What It Does |
|------|-------------|
| `read_dag` | Returns raw DAG source code with metadata (path, size, line count) |
| `lookup_concept` | Airflow→Prefect translation knowledge — operators, patterns, connections |
| `validate` | Syntax-checks generated code and returns both sources for comparison |
| `search_prefect_docs` | Searches live Prefect docs for anything not in the pre-compiled knowledge |
| `scaffold` | Creates a Prefect project directory structure (not code) |
| `generate_deployment` | Writes prefect.yaml deployment configuration from DAG metadata |
| `generate_migration_report` | Writes MIGRATION.md with conversion decisions and a before-production checklist |

No AST parsing. No template engine. The LLM reads the code directly, just like a developer would.

## Example

Save this Airflow 2.10 example as `dags/my_etl.py`.
```python
from airflow import DAG
from airflow.operators.python import PythonOperator

def extract():
    return {"users": [1, 2, 3]}

def transform(ti):
    data = ti.xcom_pull(task_ids="extract")
    return [u * 2 for u in data["users"]]

with DAG("my_etl", schedule=None, catchup=False) as dag:
    t1 = PythonOperator(task_id="extract", python_callable=extract)
    t2 = PythonOperator(task_id="transform", python_callable=transform)
    t1 >> t2
```

A corresponding Prefect flow in `flows/my_etl.py` should return `[2, 4, 6]`.
```python
from prefect import flow, task

@task
def extract():
    return {"users": [1, 2, 3]}

@task
def transform(data):
    return [u * 2 for u in data["users"]]

@flow(name="my_etl")
def my_etl():
    data = extract()
    result = transform(data)
    return result

if __name__ == "__main__":
    assert my_etl() == [2, 4, 6]
```

The `>>` dependency chain becomes explicit data passing through return values. XCom is gone. It's just Python.

## Translation Knowledge

The server ships with 78 pre-compiled Airflow→Prefect translation entries covering operators, patterns, connections, and core concepts. These are compiled by Colin from live Airflow source and Prefect documentation.

When the pre-compiled knowledge doesn't cover something, `search_prefect_docs` queries the Prefect documentation MCP server at docs.prefect.io in real time.

## Documentation

Full docs: [gabcoyne.github.io/airflow-unfactor](https://gabcoyne.github.io/airflow-unfactor)

## Development

```bash
git clone https://github.com/prefectlabs/airflow-unfactor.git
cd airflow-unfactor
uv sync --extra dev

# Run tests
uv run --extra dev pytest

# Lint
uv run --extra dev ruff check

# Compile translation knowledge
cd colin && colin run
```

## License

MIT — see [LICENSE](LICENSE).
