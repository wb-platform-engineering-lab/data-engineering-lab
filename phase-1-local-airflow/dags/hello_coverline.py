"""
Phase 1 — Hello CoverLine

The simplest possible DAG. Three tasks run in sequence:
  extract → transform → load

Nothing real happens yet — each task prints a message. The goal is to
understand the DAG anatomy before writing anything more complex.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

# ---------------------------------------------------------------------------
# Default arguments applied to every task in this DAG
# ---------------------------------------------------------------------------

DEFAULT_ARGS = {
    "owner": "coverline-data-team",
    "depends_on_past": False,       # each run is independent
    "retries": 1,                   # retry once on failure
    "retry_delay": timedelta(minutes=1),
    "email_on_failure": False,
}

# ---------------------------------------------------------------------------
# Task functions
# ---------------------------------------------------------------------------


def extract(**context) -> dict:
    """Simulate reading raw claims from a source system."""
    print("Connecting to source system...")
    print("Fetching raw claims for:", context["ds"])  # ds = execution date string

    # In a real pipeline this would query PostgreSQL, an API, or a file.
    raw_claims = [
        {"claim_id": 1, "member_id": 1001, "amount": 450.00, "type": "specialist"},
        {"claim_id": 2, "member_id": 1002, "amount": 120.00, "type": "prescription"},
        {"claim_id": 3, "member_id": 1003, "amount": 800.00, "type": "dental"},
    ]

    print(f"Extracted {len(raw_claims)} claims.")

    # XCom: push the data so the next task can read it
    context["ti"].xcom_push(key="raw_claims", value=raw_claims)
    return raw_claims


def transform(**context) -> dict:
    """Simulate cleaning and validating the raw claims."""
    raw_claims = context["ti"].xcom_pull(task_ids="extract", key="raw_claims")

    print(f"Transforming {len(raw_claims)} raw claims...")

    transformed = []
    for claim in raw_claims:
        # Validate: skip claims with no amount
        if not claim.get("amount"):
            print(f"  Skipping claim {claim['claim_id']} — missing amount")
            continue

        transformed.append({
            **claim,
            "amount_eur": round(claim["amount"], 2),
            "status": "pending",
            "processed_at": context["ds"],
        })

    print(f"Transformed {len(transformed)} valid claims.")
    context["ti"].xcom_push(key="transformed_claims", value=transformed)
    return transformed


def load(**context) -> None:
    """Simulate writing the cleaned claims to a data warehouse."""
    transformed = context["ti"].xcom_pull(task_ids="transform", key="transformed_claims")

    print(f"Loading {len(transformed)} claims to warehouse...")

    for claim in transformed:
        # In a real pipeline this would INSERT into PostgreSQL / BigQuery.
        print(f"  → claim_id={claim['claim_id']} | {claim['type']} | €{claim['amount_eur']}")

    print("Load complete.")


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------

with DAG(
    dag_id="hello_coverline",
    default_args=DEFAULT_ARGS,
    description="Phase 1 — first DAG: extract → transform → load",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["phase-1", "beginner"],
) as dag:

    t_extract = PythonOperator(
        task_id="extract",
        python_callable=extract,
    )

    t_transform = PythonOperator(
        task_id="transform",
        python_callable=transform,
    )

    t_load = PythonOperator(
        task_id="load",
        python_callable=load,
    )

    # Task dependencies: extract must finish before transform,
    # transform must finish before load.
    t_extract >> t_transform >> t_load
