# Phase 1 — Local Airflow

> **Concepts introduced:** Docker Compose, Airflow components, DAG anatomy, the scheduler, XCom | **Difficulty:** Beginner

---

## The problem

CoverLine processes thousands of insurance claims every day. Today that means a developer running a Python script manually on their laptop every Monday morning. It fails silently. Nobody knows when it last ran. The analytics team is waiting.

The data engineering team's first task: get Airflow running locally so we can start building pipelines that run on a schedule, fail loudly, and can be monitored.

---

## What you will build

A local Airflow environment running in Docker. By the end of this phase you will have:

- Airflow running on your machine in under five minutes
- A working DAG with three tasks running in sequence
- A clear mental model of every Airflow component and what it does

---

## How Airflow works

Before touching any code, understand the four components that make up an Airflow deployment:

```
┌─────────────────────────────────────────────────────────┐
│                      Docker Compose                      │
│                                                         │
│  ┌──────────────┐   reads DAG files   ┌─────────────┐  │
│  │  Scheduler   │ ──────────────────► │  DAG files  │  │
│  │              │                     │  (./dags/)  │  │
│  │  - Parses    │                     └─────────────┘  │
│  │    DAGs      │  queues task runs                     │
│  │  - Triggers  │ ──────────────────► ┌─────────────┐  │
│  │    runs      │                     │  Metadata   │  │
│  └──────────────┘                     │  Database   │  │
│                                       │ (PostgreSQL)│  │
│  ┌──────────────┐   reads state  ►    └─────────────┘  │
│  │  Webserver   │ ◄──────────────────                   │
│  │              │                     ┌─────────────┐  │
│  │  - UI        │                     │  Triggerer  │  │
│  │  - REST API  │                     │             │  │
│  └──────────────┘                     │  - Deferred │  │
│                                       │    tasks    │  │
│                                       └─────────────┘  │
└─────────────────────────────────────────────────────────┘
```

| Component | What it does |
|---|---|
| **Scheduler** | Parses DAG files, decides when to run tasks, writes task instances to the database |
| **Webserver** | Serves the Airflow UI and REST API — reads state from the database |
| **Triggerer** | Handles deferred (async) tasks — you will use this in later phases |
| **Metadata database** | PostgreSQL — stores every DAG, task instance, run, and log pointer |

The scheduler is the heart of Airflow. It does not execute tasks — in this setup (`LocalExecutor`) it executes them in subprocesses. In production (phases 7–10) a `KubernetesExecutor` runs each task in its own pod.

---

## Concepts introduced

| Concept | What it is |
|---|---|
| **DAG** | Directed Acyclic Graph — a Python file that defines tasks and their dependencies |
| **Operator** | A template for a task type. `PythonOperator` runs a Python function. `BashOperator` runs a shell command |
| **Task instance** | One run of one task in one DAG run |
| **XCom** | Cross-communication — the mechanism tasks use to pass small values to each other |
| **execution_date** | The logical date a DAG run represents — not the wall-clock time it ran |
| **catchup** | Whether Airflow should back-fill missed runs since `start_date` |

---

## Challenge 1 — Start Airflow

### Step 1: Create the required directories

Airflow needs `dags/`, `logs/`, and `plugins/` directories mounted into the containers. The `logs/` and `plugins/` directories are not in the repo — create them:

```bash
cd phase-1-local-airflow
mkdir -p logs plugins
```

On Linux, set the Airflow user ID to avoid permission errors:

```bash
echo "AIRFLOW_UID=$(id -u)" > .env
```

On macOS this is not required.

### Step 2: Start the stack

```bash
docker compose up -d
```

This starts five services: `postgres`, `airflow-init` (runs once to migrate the DB and create the admin user), `airflow-webserver`, `airflow-scheduler`, and `airflow-triggerer`.

Watch the initialisation complete:

```bash
docker compose logs -f airflow-init
```

Expected final line:

```
airflow-init  | Admin user admin created
airflow-init exited with code 0
```

### Step 3: Verify all services are healthy

```bash
docker compose ps
```

Expected output:

```
NAME                   STATUS          PORTS
airflow-init           exited (0)
airflow-scheduler      running (healthy)
airflow-triggerer      running
airflow-webserver      running (healthy)   0.0.0.0:8080->8080/tcp
postgres               running (healthy)   0.0.0.0:5433->5432/tcp
```

If `airflow-webserver` shows `starting` wait 30 seconds and re-run.

### Step 4: Open the UI

Open [http://localhost:8080](http://localhost:8080) and log in:

- **Username:** `admin`
- **Password:** `admin`

You will see the DAGs list. `hello_coverline` should appear — paused by default.

---

## Challenge 2 — Explore the Airflow UI

Before running anything, spend five minutes learning the UI. These are the views you will use every day.

### DAGs list

The home screen. Each row is a DAG. Columns show:

| Column | Meaning |
|---|---|
| Toggle (left) | Pause / unpause. Paused DAGs are not scheduled |
| Runs | Coloured circles for recent runs — green=success, red=failed, yellow=running |
| Schedule | The cron expression or preset (`@daily`, `@hourly`) |
| Last run | Wall-clock time of the most recent run |
| Next run | When the scheduler will trigger the next run |

### Grid view

Click `hello_coverline` → **Grid**. This is your primary debugging view. Each column is a DAG run. Each row is a task. Click any cell to see logs.

### Graph view

Click **Graph**. Shows the task dependency graph for the selected DAG run. For `hello_coverline` you will see:

```
extract → transform → load
```

### Task instance logs

Click any task in Grid view → **Log**. Every `print()` statement in your Python callable appears here. This is where you debug failures.

---

## Challenge 3 — Understand the DAG anatomy

Open `phase-1-local-airflow/dags/hello_coverline.py`. Every production DAG has the same four sections:

### Section 1: Default arguments

```python
DEFAULT_ARGS = {
    "owner": "coverline-data-team",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
    "email_on_failure": False,
}
```

These apply to every task unless overridden at the task level. `retries=1` means each task automatically retries once before marking as failed.

### Section 2: Task functions

Each task is a plain Python function. The `**context` parameter gives you access to Airflow runtime variables:

```python
def extract(**context) -> dict:
    print("Execution date:", context["ds"])  # "2024-01-01"
    ...
```

Common context keys:

| Key | Value |
|---|---|
| `ds` | Execution date as string: `"2024-01-15"` |
| `ds_nodash` | Same without dashes: `"20240115"` |
| `ti` | The TaskInstance object — used for XCom |
| `dag_run` | The DagRun object |
| `next_ds` | Next execution date |

### Section 3: XCom — passing data between tasks

Tasks are isolated processes. To pass data from `extract` to `transform`, use XCom:

```python
# In extract: push data
context["ti"].xcom_push(key="raw_claims", value=raw_claims)

# In transform: pull data
raw_claims = context["ti"].xcom_pull(task_ids="extract", key="raw_claims")
```

XCom values are stored in the metadata database. Keep them small — under 48 KB. For larger datasets, write to a file or database and pass the path or ID via XCom.

### Section 4: DAG definition and task wiring

```python
with DAG(
    dag_id="hello_coverline",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,          # do not back-fill past runs
    tags=["phase-1"],
) as dag:

    t_extract   = PythonOperator(task_id="extract",   python_callable=extract)
    t_transform = PythonOperator(task_id="transform", python_callable=transform)
    t_load      = PythonOperator(task_id="load",      python_callable=load)

    t_extract >> t_transform >> t_load  # dependency chain
```

`>>` is Airflow's bitshift operator for setting dependencies. `t_extract >> t_transform` means: *run transform only after extract succeeds*.

> **Why `catchup=False`?** With `start_date=datetime(2024, 1, 1)` and `@daily`, Airflow would try to back-fill hundreds of runs since January 2024. `catchup=False` tells it: only run the most recent interval.

---

## Challenge 4 — Trigger and monitor your first DAG run

### Step 1: Unpause the DAG

In the UI, toggle `hello_coverline` from paused to active. The scheduler will now evaluate it.

Or via the CLI:

```bash
docker compose exec airflow-scheduler airflow dags unpause hello_coverline
```

### Step 2: Trigger a manual run

In the UI: **DAGs → hello_coverline → Trigger DAG** (play button, top right).

Or via the CLI:

```bash
docker compose exec airflow-scheduler airflow dags trigger hello_coverline
```

### Step 3: Watch the run in Grid view

Click **Grid**. A new column appears on the right. Watch the task states change:

```
extract   → running (yellow) → success (green)
transform → queued  (grey)   → running → success
load      → queued           → running → success
```

Click `extract` → **Log** to see:

```
[2024-01-01, 06:00:00 UTC] {logging_mixin.py} INFO - Connecting to source system...
[2024-01-01, 06:00:00 UTC] {logging_mixin.py} INFO - Fetching raw claims for: 2024-01-01
[2024-01-01, 06:00:00 UTC] {logging_mixin.py} INFO - Extracted 3 claims.
```

### Step 4: Inspect XCom values

In the UI: **Admin → XComs**. You will see entries for `raw_claims` and `transformed_claims` from the run that just completed. Click any entry to see the stored value.

### Step 5: Trigger a second run and compare

Trigger the DAG again. In Grid view you now have two columns. Both should be green. The scheduler treats each run independently because `depends_on_past=False`.

---

## Challenge 5 — Break something and fix it

The best way to learn Airflow's retry and failure behaviour is to cause a failure deliberately.

### Step 1: Introduce a bug

Edit `dags/hello_coverline.py`. In the `transform` function, add a line that raises an exception:

```python
def transform(**context) -> dict:
    raw_claims = context["ti"].xcom_pull(task_ids="extract", key="raw_claims")
    raise ValueError("Simulated transform failure — data validation failed")
    ...
```

Save the file. Airflow picks up DAG changes automatically within 30 seconds — no restart needed.

### Step 2: Trigger a run and watch it fail

Trigger the DAG. In Grid view:

- `extract` → green (success)
- `transform` → orange (retrying), then red (failed)
- `load` → grey (skipped — upstream failed)

Click `transform` → **Log**. You will see the full Python traceback.

### Step 3: Fix the bug and clear the task

Remove the `raise ValueError` line. Save. Then in the UI, click the failed `transform` task → **Clear** → **Confirm**.

Clearing marks the task as pending and re-queues it. The DAG run resumes from the failed task — `extract` does not re-run.

> **This is one of Airflow's most valuable features.** When a pipeline fails at step 8 of 10 due to a transient network error, you fix the issue and re-run from step 8. You do not re-run steps 1–7.

---

## Teardown

```bash
docker compose down
```

To also remove the database volume (start fresh next time):

```bash
docker compose down -v
```

---

## What you built

| Before | After |
|---|---|
| A Python script run manually on Monday mornings | A scheduled pipeline with retries, logs, and a UI |
| Silent failures — nobody knows if it ran | Every run is visible in the Grid view with full logs |
| No way to re-run just the failed step | Clear a failed task and resume from the failure point |
| One developer knows how it works | The DAG is code — it is in Git, it is reviewable |

---

## Key things to remember

- The **scheduler** parses DAGs and triggers runs — it does not execute tasks in this setup (`LocalExecutor` does)
- **XCom** is for small values only — pass file paths or IDs for larger data
- **`catchup=False`** is almost always what you want for new DAGs
- DAG file changes are picked up automatically — no restart needed
- **Clear** a failed task to re-run from that point without re-running upstream tasks

---

→ **Next: [Phase 2 — Operators, Sensors, and Branching](../phase-2-operators/README.md)**
