# Data Engineering Lab — Airflow & dbt

> A hands-on lab for data engineers. Build production-grade data pipelines with Apache Airflow and dbt — from a local Docker Compose setup to a Kubernetes-deployed platform.

---

## Who this is for

Data engineers, analytics engineers, and backend engineers who want to move beyond tutorials and build real pipelines with real tooling. No prior Airflow or dbt experience required for Phase 1. By Phase 10 you will be running dbt in CI, managing DAG versioning, and operating Airflow on Kubernetes.

---

## Lab structure

| Phase | Title | Key concepts |
|---|---|---|
| 1 | Local Airflow | Docker Compose, DAG anatomy, scheduler, webserver |
| 2 | First DAG | PythonOperator, BashOperator, task dependencies, XCom |
| 3 | First dbt project | models, sources, refs, `dbt run`, `dbt test` |
| 4 | Airflow + dbt | DbtTaskGroup, astronomer-cosmos, end-to-end pipeline |
| 5 | Real data pipeline | PostgreSQL → dbt staging → dbt marts → reporting table |
| 6 | Data quality | dbt schema tests, custom tests, Great Expectations |
| 7 | Airflow on Kubernetes | KubernetesExecutor, KubernetesPodOperator, Helm |
| 8 | Advanced dbt | Incremental models, snapshots, macros, packages |
| 9 | Observability | Airflow metrics → Prometheus, dbt artifacts → dashboard |
| 10 | Production patterns | CI/CD for dbt, DAG versioning, SLA misses, dead letter queues |

---

## The scenario

**CoverLine** — the same health insurance platform from the [Platform Engineering Lab](https://github.com/wb-platform-engineering-lab/platform-engineering-lab-gke) — needs a proper data platform. Claims data lives in PostgreSQL. Analysts need clean, tested, documented data in a warehouse. The engineering team needs pipelines that fail loudly, recover gracefully, and ship on a schedule.

You will build it.

---

## Prerequisites

- Docker Desktop (phases 1–6)
- Python 3.9–3.12
- `kubectl` + GKE cluster (phases 7–10)

---

## Getting started

```bash
git clone https://github.com/wb-platform-engineering-lab/data-engineering-lab.git
cd data-engineering-lab
# Start with Phase 1
```

---

[Platform Engineering Lab →](https://github.com/wb-platform-engineering-lab/platform-engineering-lab-gke)
