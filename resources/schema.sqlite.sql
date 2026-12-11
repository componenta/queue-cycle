CREATE TABLE {{ledger}} (
    row_id TEXT COLLATE BINARY PRIMARY KEY,
    queue_name TEXT COLLATE BINARY NOT NULL CHECK (length(CAST(queue_name AS BLOB)) BETWEEN 1 AND 128),
    logical_id TEXT COLLATE BINARY NOT NULL CHECK (length(CAST(logical_id AS BLOB)) BETWEEN 1 AND 255),
    raw_body BLOB NOT NULL,
    raw_headers BLOB NOT NULL,
    original_delay_ms INTEGER NOT NULL CHECK (original_delay_ms >= 0),
    state TEXT NOT NULL CHECK (state IN ('ready', 'leased', 'failed', 'completed', 'discarded')),
    generation INTEGER NOT NULL CHECK (generation > 0),
    retry_count INTEGER NOT NULL CHECK (retry_count >= 0),
    delivery_count INTEGER NOT NULL CHECK (delivery_count >= 0),
    lifetime_deliveries INTEGER NOT NULL CHECK (lifetime_deliveries >= 0),
    redrive_count INTEGER NOT NULL CHECK (redrive_count >= 0),
    max_deliveries INTEGER NOT NULL CHECK (max_deliveries > 0),
    available_at TEXT COLLATE BINARY NOT NULL,
    lease_token TEXT COLLATE BINARY,
    lease_until TEXT COLLATE BINARY,
    received_at TEXT COLLATE BINARY,
    current_failure_id TEXT COLLATE BINARY,
    created_at TEXT COLLATE BINARY NOT NULL,
    terminal_at TEXT COLLATE BINARY,
    dedup_until TEXT COLLATE BINARY,
    UNIQUE (queue_name, logical_id),
    CHECK ((state = 'leased' AND lease_token IS NOT NULL AND lease_until IS NOT NULL AND received_at IS NOT NULL)
        OR (state <> 'leased' AND lease_token IS NULL AND lease_until IS NULL)),
    CHECK ((state = 'failed') = (current_failure_id IS NOT NULL)),
    CHECK ((state IN ('completed', 'discarded')) = (terminal_at IS NOT NULL)),
    CHECK (state IN ('completed', 'discarded') OR dedup_until IS NULL)
) STRICT;
CREATE TABLE {{failures}} (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    failure_id TEXT COLLATE BINARY NOT NULL UNIQUE,
    ledger_id TEXT COLLATE BINARY REFERENCES queue_messages (row_id),
    queue_name TEXT COLLATE BINARY NOT NULL,
    logical_id TEXT COLLATE BINARY NOT NULL,
    generation INTEGER NOT NULL CHECK (generation > 0),
    raw_body BLOB NOT NULL,
    raw_headers BLOB NOT NULL,
    retry_count INTEGER NOT NULL CHECK (retry_count >= 0),
    delivery_count INTEGER NOT NULL CHECK (delivery_count > 0),
    received_at TEXT COLLATE BINARY NOT NULL,
    failed_at TEXT COLLATE BINARY NOT NULL,
    reason TEXT NOT NULL CHECK (reason IN ('decode', 'handler', 'rejected', 'delivery_limit')),
    exception_type TEXT,
    description TEXT,
    status TEXT NOT NULL CHECK (status IN ('pending', 'redriven', 'discarded')),
    redrive_delay_ms INTEGER,
    redrive_generation INTEGER,
    resolved_at TEXT COLLATE BINARY,
    retained_until TEXT COLLATE BINARY,
    CHECK ((status = 'pending' AND ledger_id IS NOT NULL AND resolved_at IS NULL)
        OR (status <> 'pending' AND resolved_at IS NOT NULL)),
    CHECK ((status = 'redriven' AND redrive_delay_ms IS NOT NULL AND redrive_generation IS NOT NULL)
        OR (status <> 'redriven' AND redrive_delay_ms IS NULL AND redrive_generation IS NULL)),
    CONSTRAINT "{{marker}}" CHECK (1)
) STRICT;
CREATE INDEX main.queue_ready ON queue_messages (queue_name, available_at, row_id) WHERE state = 'ready';
CREATE INDEX main.queue_leased ON queue_messages (queue_name, lease_until, row_id) WHERE state = 'leased';
CREATE INDEX main.queue_terminal ON queue_messages (queue_name, dedup_until, row_id) WHERE state IN ('completed', 'discarded') AND dedup_until IS NOT NULL;
CREATE INDEX main.queue_failure_page ON queue_failures (queue_name, sequence);
CREATE INDEX main.queue_failure_filtered_page ON queue_failures (queue_name, status, sequence);
CREATE INDEX main.queue_failure_cleanup ON queue_failures (queue_name, retained_until, failure_id) WHERE status <> 'pending' AND retained_until IS NOT NULL;
CREATE INDEX main.queue_failure_ledger ON queue_failures (ledger_id, failure_id);
