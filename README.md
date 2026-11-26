# QueuePulse — Phase 1 Core Job Engine

QueuePulse is a fault-tolerant, database-backed background job worker and scheduler engine written in pure Python (standard library only for SQLite; DB-API 2.0 / `pymysql` optional for MySQL 8+).

## Folder Structure

```text
├── demo.py                      # End-to-end CLI demo with live queue/DLQ metrics
├── pyproject.toml               # Python project configuration
├── src/
│   ├── models/
│   │   └── job.py               # JobStatus state machine, Job, DeadLetterRecord, JobEvent, QueueMetrics
│   ├── broker/
│   │   ├── schema.py            # SQLite & MySQL DDL (jobs, idempotency_keys, dead_letter_queue, job_events)
│   │   ├── database.py          # Transactional adapters (SQLite BEGIN IMMEDIATE / MySQL FOR UPDATE SKIP LOCKED)
│   │   ├── backoff.py           # Exponential backoff: base_delay * (2 ** attempt)
│   │   └── queue.py             # JobBroker: enqueue, atomic claim, complete, fail, DLQ replay, metrics
│   ├── handlers/
│   │   ├── registry.py          # Thread-safe TaskRegistry & TaskContext
│   │   └── sample_tasks.py      # Simulated flaky/failing webhooks & async report generation
│   └── worker/
│       └── runner.py            # Multi-threaded WorkerRunner, timeout wrapper, lease reaper, SIGINT shutdown
└── tests/
    ├── test_state_machine.py
    ├── test_broker.py
    ├── test_concurrency.py
    └── test_worker.py
```

## State Machine

```text
  PENDING ──(claim)──▶ RUNNING ──(success)──────────▶ COMPLETED
                          │
                          ├──(retryable error)──────▶ RETRYING ──(due + claim)──▶ RUNNING
                          │
                          └──(max_retries / fatal)──▶ DEAD_LETTER ──(manual replay)──▶ PENDING
```

All state transitions are validated against `VALID_TRANSITIONS` and logged into `job_events`.

## Running Tests & Demo

```bash
python3 -m unittest discover -s tests -v
python3 demo.py
```

## Phase 2 Readiness

`Job`, `DeadLetterRecord`, `JobEvent`, and `QueueMetrics` expose `.to_dict()` serializers, and `JobBroker` provides `list_jobs()`, `get_job()`, `get_job_events()`, `list_dlq()`, `replay_dlq_job()`, and `get_metrics()` for direct wiring into a Phase-2 REST API and dashboard.
