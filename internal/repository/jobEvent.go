// Copyright (C) NHR@FAU, University Erlangen-Nuremberg.
// All rights reserved. This file is part of cc-backend.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	cclog "github.com/ClusterCockpit/cc-lib/v2/ccLogger"
	"github.com/ClusterCockpit/cc-lib/v2/schema"
	sq "github.com/Masterminds/squirrel"
	"github.com/jmoiron/sqlx"
)

const (
	EventTypeRESTStart          = "rest_start"
	EventTypeRESTStop           = "rest_stop"
	EventTypeNATSStart          = "nats_start"
	EventTypeNATSStop           = "nats_stop"
	EventTypeStateChange        = "state_change"
	EventTypeMonitoringChange   = "monitoring_change"
	EventTypeArchiveTriggered   = "archive_triggered"
	EventTypeArchiveStarted     = "archive_started"
	EventTypeArchiveSucceeded   = "archive_succeeded"
	EventTypeArchiveFailed      = "archive_failed"
	EventTypeArchiveRollback    = "archive_rollback"
	EventTypeJobCreated         = "job_created"
	EventTypeJobStopped         = "job_stopped"
	EventTypeCacheTransfer      = "cache_transfer"
)

const (
	SourceRESTAPI   = "rest_api"
	SourceNATS      = "nats"
	SourceRepository = "repository"
	SourceArchiver  = "archiver"
)

type JobEvent struct {
	ID                  *int64  `db:"id"`
	JobID               int64   `db:"job_id"`
	Cluster             string  `db:"cluster"`
	StartTime           int64   `db:"start_time"`
	EventTime           int64   `db:"event_time"`
	EventType           string  `db:"event_type"`
	Source              string  `db:"source"`
	OldState            *string `db:"old_state"`
	NewState            *string `db:"new_state"`
	OldMonitoringStatus *int32  `db:"old_monitoring_status"`
	NewMonitoringStatus *int32  `db:"new_monitoring_status"`
	Details             *string `db:"details"`
	Message             *string `db:"message"`
}

type JobEventRepository struct {
	DB        *sqlx.DB
	stmtCache *sq.StmtCache
	driver    string
}

var (
	jobEventRepoOnce sync.Once
	jobEventRepoInstance *JobEventRepository
)

func GetJobEventRepository() *JobEventRepository {
	jobEventRepoOnce.Do(func() {
		db := GetConnection()
		jobEventRepoInstance = &JobEventRepository{
			DB:        db.DB,
			driver:    db.Driver,
			stmtCache: sq.NewStmtCache(db.DB),
		}
	})
	return jobEventRepoInstance
}

func (r *JobEventRepository) RecordEvent(
	job *schema.Job,
	eventType string,
	source string,
	oldState *string,
	newState *string,
	oldMonitoringStatus *int32,
	newMonitoringStatus *int32,
	details map[string]interface{},
	message string,
) error {
	if job == nil {
		return fmt.Errorf("job cannot be nil")
	}

	event := &JobEvent{
		JobID:               job.JobID,
		Cluster:             job.Cluster,
		StartTime:           job.StartTime,
		EventTime:           time.Now().Unix(),
		EventType:           eventType,
		Source:              source,
		OldState:            oldState,
		NewState:            newState,
		OldMonitoringStatus: oldMonitoringStatus,
		NewMonitoringStatus: newMonitoringStatus,
	}

	if message != "" {
		event.Message = &message
	}

	if details != nil && len(details) > 0 {
		detailsJSON, err := json.Marshal(details)
		if err != nil {
			cclog.Warnf("Error marshaling event details for job %d: %v", job.JobID, err)
		} else {
			detailsStr := string(detailsJSON)
			event.Details = &detailsStr
		}
	}

	return r.InsertEvent(event)
}

func (r *JobEventRepository) InsertEvent(event *JobEvent) error {
	stmt := sq.Insert("job_events").
		Columns("job_id", "cluster", "start_time", "event_time", "event_type", "source",
			"old_state", "new_state", "old_monitoring_status", "new_monitoring_status",
			"details", "message").
		Values(event.JobID, event.Cluster, event.StartTime, event.EventTime, event.EventType, event.Source,
			event.OldState, event.NewState, event.OldMonitoringStatus, event.NewMonitoringStatus,
			event.Details, event.Message)

	result, err := stmt.RunWith(r.stmtCache).Exec()
	if err != nil {
		cclog.Errorf("Error inserting job event for job %d (type=%s): %v", event.JobID, event.EventType, err)
		return fmt.Errorf("failed to insert job event: %w", err)
	}

	id, err := result.LastInsertId()
	if err == nil {
		event.ID = &id
	}

	cclog.Debugf("Recorded job event: jobId=%d, type=%s, source=%s", event.JobID, event.EventType, event.Source)
	return nil
}

func (r *JobEventRepository) InsertEventWithTx(tx *sqlx.Tx, event *JobEvent) error {
	stmt := sq.Insert("job_events").
		Columns("job_id", "cluster", "start_time", "event_time", "event_type", "source",
			"old_state", "new_state", "old_monitoring_status", "new_monitoring_status",
			"details", "message").
		Values(event.JobID, event.Cluster, event.StartTime, event.EventTime, event.EventType, event.Source,
			event.OldState, event.NewState, event.OldMonitoringStatus, event.NewMonitoringStatus,
			event.Details, event.Message)

	result, err := stmt.RunWith(tx).Exec()
	if err != nil {
		cclog.Errorf("Error inserting job event with tx for job %d (type=%s): %v", event.JobID, event.EventType, err)
		return fmt.Errorf("failed to insert job event with tx: %w", err)
	}

	id, err := result.LastInsertId()
	if err == nil {
		event.ID = &id
	}

	cclog.Debugf("Recorded job event with tx: jobId=%d, type=%s, source=%s", event.JobID, event.EventType, event.Source)
	return nil
}

func (r *JobEventRepository) RecordEventWithTx(
	tx *sqlx.Tx,
	job *schema.Job,
	eventType string,
	source string,
	oldState *string,
	newState *string,
	oldMonitoringStatus *int32,
	newMonitoringStatus *int32,
	details map[string]interface{},
	message string,
) error {
	if job == nil {
		return fmt.Errorf("job cannot be nil")
	}

	event := &JobEvent{
		JobID:               job.JobID,
		Cluster:             job.Cluster,
		StartTime:           job.StartTime,
		EventTime:           time.Now().Unix(),
		EventType:           eventType,
		Source:              source,
		OldState:            oldState,
		NewState:            newState,
		OldMonitoringStatus: oldMonitoringStatus,
		NewMonitoringStatus: newMonitoringStatus,
	}

	if message != "" {
		event.Message = &message
	}

	if details != nil && len(details) > 0 {
		detailsJSON, err := json.Marshal(details)
		if err != nil {
			cclog.Warnf("Error marshaling event details for job %d: %v", job.JobID, err)
		} else {
			detailsStr := string(detailsJSON)
			event.Details = &detailsStr
		}
	}

	return r.InsertEventWithTx(tx, event)
}

func (r *JobEventRepository) GetEventsByJob(
	ctx context.Context,
	jobID int64,
	cluster string,
	startTime int64,
) ([]*JobEvent, error) {
	user := GetUserFromContext(ctx)
	if user == nil {
		return nil, fmt.Errorf("user context is nil")
	}

	if !user.HasAnyRole([]schema.Role{schema.RoleAdmin, schema.RoleSupport, schema.RoleManager}) {
		return nil, fmt.Errorf("not authorized to access job events")
	}

	query := sq.Select("id", "job_id", "cluster", "start_time", "event_time",
		"event_type", "source", "old_state", "new_state",
		"old_monitoring_status", "new_monitoring_status", "details", "message").
		From("job_events").
		Where("job_id = ?", jobID).
		Where("cluster = ?", cluster).
		Where("start_time = ?", startTime).
		OrderBy("event_time ASC, id ASC")

	rows, err := query.RunWith(r.stmtCache).Query()
	if err != nil {
		cclog.Errorf("Error querying job events for job %d: %v", jobID, err)
		return nil, fmt.Errorf("failed to query job events: %w", err)
	}
	defer rows.Close()

	var events []*JobEvent
	for rows.Next() {
		event := &JobEvent{}
		err := rows.Scan(
			&event.ID, &event.JobID, &event.Cluster, &event.StartTime, &event.EventTime,
			&event.EventType, &event.Source, &event.OldState, &event.NewState,
			&event.OldMonitoringStatus, &event.NewMonitoringStatus, &event.Details, &event.Message,
		)
		if err != nil {
			cclog.Warnf("Error scanning job event row: %v", err)
			return nil, fmt.Errorf("failed to scan job event: %w", err)
		}
		events = append(events, event)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating job event rows: %w", err)
	}

	cclog.Debugf("Returned %d events for job %d on %s", len(events), jobID, cluster)
	return events, nil
}

func (r *JobEventRepository) GetEventsByCluster(
	ctx context.Context,
	cluster string,
	fromTime int64,
	toTime int64,
	limit int,
) ([]*JobEvent, error) {
	user := GetUserFromContext(ctx)
	if user == nil {
		return nil, fmt.Errorf("user context is nil")
	}

	if !user.HasAnyRole([]schema.Role{schema.RoleAdmin, schema.RoleSupport, schema.RoleManager}) {
		return nil, fmt.Errorf("not authorized to access job events")
	}

	query := sq.Select("id", "job_id", "cluster", "start_time", "event_time",
		"event_type", "source", "old_state", "new_state",
		"old_monitoring_status", "new_monitoring_status", "details", "message").
		From("job_events").
		Where("cluster = ?", cluster).
		OrderBy("event_time DESC, id DESC")

	if fromTime > 0 {
		query = query.Where("event_time >= ?", fromTime)
	}
	if toTime > 0 {
		query = query.Where("event_time <= ?", toTime)
	}
	if limit > 0 {
		query = query.Limit(uint64(limit))
	}

	rows, err := query.RunWith(r.stmtCache).Query()
	if err != nil {
		cclog.Errorf("Error querying job events for cluster %s: %v", cluster, err)
		return nil, fmt.Errorf("failed to query job events: %w", err)
	}
	defer rows.Close()

	var events []*JobEvent
	for rows.Next() {
		event := &JobEvent{}
		err := rows.Scan(
			&event.ID, &event.JobID, &event.Cluster, &event.StartTime, &event.EventTime,
			&event.EventType, &event.Source, &event.OldState, &event.NewState,
			&event.OldMonitoringStatus, &event.NewMonitoringStatus, &event.Details, &event.Message,
		)
		if err != nil {
			cclog.Warnf("Error scanning job event row: %v", err)
			return nil, fmt.Errorf("failed to scan job event: %w", err)
		}
		events = append(events, event)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating job event rows: %w", err)
	}

	for i, j := 0, len(events)-1; i < j; i, j = i+1, j-1 {
		events[i], events[j] = events[j], events[i]
	}

	cclog.Debugf("Returned %d events for cluster %s", len(events), cluster)
	return events, nil
}
