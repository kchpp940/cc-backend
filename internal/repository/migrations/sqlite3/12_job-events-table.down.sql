-- Migration 12: Drop job_events table and indexes

DROP INDEX IF EXISTS job_events_job_lookup;
DROP INDEX IF EXISTS job_events_cluster;
DROP INDEX IF EXISTS job_events_event_type;
DROP TABLE IF EXISTS job_events;
