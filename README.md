# Airflow Unfactor

Airflow Unfactor helps an AI coding assistant convert Apache Airflow DAGs into Prefect flows. The local MCP server reads your DAG, looks up Prefect equivalents, and checks the syntax of the code your assistant writes.

This is the PrefectLabs fork of [George Coyne’s Airflow Unfactor](https://github.com/gabcoyne/airflow-unfactor). The quickstart uses the original [1.0.0 release on PyPI](https://pypi.org/project/airflow-unfactor/1.0.0/).

## Convert your first DAG

Install [uv](https://docs.astral.sh/uv/getting-started/installation/) and use a coding assistant that supports local MCP servers. With Claude Code, run this in your project directory.

```bash
claude mcp add airflow-unfactor -- uvx airflow-unfactor==1.0.0
```

For other clients, add this entry to your MCP configuration.

```json
{
  "mcpServers": {
    "airflow-unfactor": {
      "command": "uvx",
      "args": ["airflow-unfactor==1.0.0"]
    }
  }
}
```

Start a new session. The assistant receives the full DAG source, so remove credentials and use a model approved for your code. Try the [example](#example) below or substitute your own DAG path.

> Use airflow-unfactor to convert `dags/my_etl.py` into a Prefect 3 flow in `flows/my_etl.py`. Leave the DAG unchanged. Validate the flow and list any scheduling, retry, or connection settings I need to configure separately.

Review the generated code before running it. Syntax validation cannot verify behavior. Run both workflows with the same test inputs in an isolated environment and compare results before switching schedules.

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
