-- Migration 12: Add job_events table for tracking job lifecycle events
-- This table records all significant events in a job's lifecycle for audit and debugging purposes.

CREATE TABLE IF NOT EXISTS job_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id INTEGER NOT NULL,
    cluster TEXT NOT NULL,
    start_time INTEGER NOT NULL,
    event_time INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    source TEXT NOT NULL,
    old_state TEXT,
    new_state TEXT,
    old_monitoring_status INTEGER,
    new_monitoring_status INTEGER,
    details TEXT,
    message TEXT
);

-- Index for querying events by job identifier (job_id + cluster + start_time)
CREATE INDEX IF NOT EXISTS job_events_job_lookup
  ON job_events (job_id, cluster, start_time, event_time DESC);

-- Index for querying events by cluster
CREATE INDEX IF NOT EXISTS job_events_cluster
  ON job_events (cluster, event_time DESC);

-- Index for querying events by event_type
CREATE INDEX IF NOT EXISTS job_events_event_type
  ON job_events (event_type, event_time DESC);
