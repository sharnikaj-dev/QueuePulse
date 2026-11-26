"""DDL schemas for SQLite and MySQL backends."""

from __future__ import annotations

SQLITE_DDL_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS jobs (
        id TEXT PRIMARY KEY,
        task_name TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        status TEXT NOT NULL CHECK (
            status IN ('PENDING', 'RUNNING', 'COMPLETED', 'RETRYING', 'DEAD_LETTER')
        ),
        priority INTEGER NOT NULL DEFAULT 0,
        idempotency_key TEXT,
        attempts INTEGER NOT NULL DEFAULT 0,
        max_retries INTEGER NOT NULL DEFAULT 3,
        base_delay_seconds REAL NOT NULL DEFAULT 1.0,
        max_delay_seconds REAL NOT NULL DEFAULT 300.0,
        timeout_seconds REAL NOT NULL DEFAULT 30.0,
        scheduled_at TEXT NOT NULL,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        started_at TEXT,
        completed_at TEXT,
        locked_by TEXT,
        locked_at TEXT,
        lease_expires_at TEXT,
        last_error TEXT,
        last_error_type TEXT,
        result_json TEXT
    );
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_jobs_claim
    ON jobs (status, scheduled_at, priority DESC, created_at ASC);
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_jobs_lease
    ON jobs (status, lease_expires_at);
    """,
    """
    CREATE TABLE IF NOT EXISTS idempotency_keys (
        idempotency_key TEXT PRIMARY KEY,
        job_id TEXT NOT NULL,
        expires_at TEXT NOT NULL,
        created_at TEXT NOT NULL
    );
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_idempotency_expires
    ON idempotency_keys (expires_at);
    """,
    """
    CREATE TABLE IF NOT EXISTS dead_letter_queue (
        id TEXT PRIMARY KEY,
        job_id TEXT NOT NULL UNIQUE,
        task_name TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        attempts INTEGER NOT NULL,
        max_retries INTEGER NOT NULL,
        error_message TEXT NOT NULL,
        error_type TEXT NOT NULL,
        failed_at TEXT NOT NULL,
        replayed_at TEXT,
        FOREIGN KEY (job_id) REFERENCES jobs(id) ON DELETE CASCADE
    );
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_dlq_failed_at
    ON dead_letter_queue (failed_at DESC);
    """,
    """
    CREATE TABLE IF NOT EXISTS job_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        job_id TEXT NOT NULL,
        from_status TEXT,
        to_status TEXT NOT NULL,
        worker_id TEXT,
        detail TEXT,
        created_at TEXT NOT NULL,
        FOREIGN KEY (job_id) REFERENCES jobs(id) ON DELETE CASCADE
    );
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_job_events_job_id
    ON job_events (job_id, created_at ASC);
    """,
)

MYSQL_DDL_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS jobs (
        id CHAR(36) NOT NULL PRIMARY KEY,
        task_name VARCHAR(255) NOT NULL,
        payload_json LONGTEXT NOT NULL,
        status ENUM('PENDING', 'RUNNING', 'COMPLETED', 'RETRYING', 'DEAD_LETTER') NOT NULL,
        priority INT NOT NULL DEFAULT 0,
        idempotency_key VARCHAR(255) NULL,
        attempts INT NOT NULL DEFAULT 0,
        max_retries INT NOT NULL DEFAULT 3,
        base_delay_seconds DOUBLE NOT NULL DEFAULT 1.0,
        max_delay_seconds DOUBLE NOT NULL DEFAULT 300.0,
        timeout_seconds DOUBLE NOT NULL DEFAULT 30.0,
        scheduled_at DATETIME(6) NOT NULL,
        created_at DATETIME(6) NOT NULL,
        updated_at DATETIME(6) NOT NULL,
        started_at DATETIME(6) NULL,
        completed_at DATETIME(6) NULL,
        locked_by VARCHAR(128) NULL,
        locked_at DATETIME(6) NULL,
        lease_expires_at DATETIME(6) NULL,
        last_error TEXT NULL,
        last_error_type VARCHAR(255) NULL,
        result_json LONGTEXT NULL,
        INDEX idx_jobs_claim (status, scheduled_at, priority DESC, created_at ASC),
        INDEX idx_jobs_lease (status, lease_expires_at)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
    """,
    """
    CREATE TABLE IF NOT EXISTS idempotency_keys (
        idempotency_key VARCHAR(255) NOT NULL PRIMARY KEY,
        job_id CHAR(36) NOT NULL,
        expires_at DATETIME(6) NOT NULL,
        created_at DATETIME(6) NOT NULL,
        INDEX idx_idempotency_expires (expires_at)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
    """,
    """
    CREATE TABLE IF NOT EXISTS dead_letter_queue (
        id CHAR(36) NOT NULL PRIMARY KEY,
        job_id CHAR(36) NOT NULL UNIQUE,
        task_name VARCHAR(255) NOT NULL,
        payload_json LONGTEXT NOT NULL,
        attempts INT NOT NULL,
        max_retries INT NOT NULL,
        error_message TEXT NOT NULL,
        error_type VARCHAR(255) NOT NULL,
        failed_at DATETIME(6) NOT NULL,
        replayed_at DATETIME(6) NULL,
        INDEX idx_dlq_failed_at (failed_at DESC),
        CONSTRAINT fk_dlq_job FOREIGN KEY (job_id) REFERENCES jobs(id) ON DELETE CASCADE
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
    """,
    """
    CREATE TABLE IF NOT EXISTS job_events (
        id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
        job_id CHAR(36) NOT NULL,
        from_status VARCHAR(32) NULL,
        to_status VARCHAR(32) NOT NULL,
        worker_id VARCHAR(128) NULL,
        detail TEXT NULL,
        created_at DATETIME(6) NOT NULL,
        INDEX idx_job_events_job_id (job_id, created_at ASC),
        CONSTRAINT fk_events_job FOREIGN KEY (job_id) REFERENCES jobs(id) ON DELETE CASCADE
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
    """,
)
