# Spark Data Quality Checks (PySpark)

## Project Summary

This project demonstrates a reusable data quality framework built with
Apache Spark (PySpark).

It provides a single entry-point function that runs multiple data quality
checks on a Spark DataFrame, including schema validation, null analysis,
type mismatch detection, and anomaly pattern detection.

The project is fully containerized with Docker and designed to reflect
production-inspired Spark ETL workflows.

---

## Architecture

- Apache Spark (PySpark)
- JupyterLab
- Docker
- pytest for Spark-based unit tests

The project is designed to mimic how data quality checks are typically
applied in Spark-based ETL pipelines before loading data into downstream
systems.

---

## What This Demonstrates

- Designing a reusable data quality engine in PySpark
- Single-entry-point API for orchestrating multiple DQ checks
- Schema validation (missing & unexpected columns)
- Column-level null analysis
- Record-level type mismatch detection
- Rare pattern detection using masked values
- Performance-aware Spark design (caching, stack, window functions)
- Clean separation of notebooks, source code, and tests
- Local Spark development using Docker and JupyterLab

---

## How to Run

### Prerequisites
- Docker
- Docker Compose

### Steps

```bash
git clone https://github.com/<your-username>/DQ-Spark-Notebook.git
cd DQ-Spark-Notebook/docker
docker compose up
```

Open JupyterLab:

```
http://localhost:8890
```

Open the demo notebook:

```
notebooks/spark_data_quality_demo.ipynb
```

---

## Example Usage

```python
from dq.checks import dq_check, print_dq_summary

results = dq_check(
    df,
    col_expected=schema,
    checks=["summary", "schema", "nulls", "type_mismatch", "anomalies"],
    freq_threshold=0.001,
    rows_threshold=10
)

print_dq_summary(results)
```

The `dq_check` function orchestrates all configured data quality checks
and returns a structured results dictionary suitable for logging,
monitoring, or failing a pipeline.

---

## Spark UI (Performance & Jobs)

When a Spark job is running, the Spark Web UI is available at:

```
http://localhost:4040
```

Additional Spark applications may use ports:

```
4041–4050
```

The Spark UI allows inspection of:
- Jobs and stages
- Task execution details
- DAG visualization
- Shuffle and storage metrics

This is useful for debugging and performance analysis.

---

## Project Structure

```text
DQ-Spark-Notebook/
├── data/        # Sample datasets
├── docker/      # Docker Compose configuration
├── notebooks/   # Demo notebook
├── src/         # Reusable Spark logic
│   └── dq/
├── tests/       # pytest-based Spark tests
└── README.md
```

## Design Decisions

- **Single computational entry point**  
  The framework exposes a single function (`dq_check`) responsible for
  executing all data quality checks and returning structured results.

- **Separate reporting helper**  
  A lightweight helper function (`print_dq_summary`) is provided for
  human-readable output in notebooks or local runs, keeping presentation
  concerns separate from computation.

- **Configurable checks**  
  All data quality checks are optional and can be enabled or disabled
  via configuration, allowing the framework to adapt to different
  pipeline stages and data volumes.

- **Cost-aware validation**  
  More computationally expensive checks (e.g. anomaly detection) are
  intended to be run selectively rather than on every pipeline execution.

## Notes

This project is intended as a learning and portfolio showcase.
It is not production-ready but follows production-inspired structure
and conventions.
