# Insurance lakehouse

A portfolio project on Databricks Free Edition: three insurance entities with different source systems, brought together in one lakehouse. All data is synthetic.

**Status:** landing, bronze, the quality gate, silver and gold (star schema, KPI table and metric view) work in dev, with a daily job that loads, checks and sends alerts. GitHub checks every pull request, including the bundle. Every column in silver and gold is classified and tagged, personal data is masked, and each entity sees only its own rows in gold and its own tables in silver. The dashboard and the prod deployment are planned.

| Read | For |
|---|---|
| [Functional design](docs/functional-design.md) | What the system does and for whom |
| [Technical design](docs/technical-design.md) | How it is built and deployed |
| [Decision records](docs/adr/) | Why it is built this way |
| [Backlog](docs/backlog.md) | What is still open |
| [Exam coverage](docs/exam-coverage.md) | Which objectives of the Databricks Data Engineer Professional exam it covers |

## Try it locally

Needs Python 3.12 and [uv](https://docs.astral.sh/uv/). No Databricks account is needed.

```bash
uv sync
uv run pytest
uv run python -m generator --output generator/output
```
