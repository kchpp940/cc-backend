// Copyright (C) NHR@FAU, University Erlangen-Nuremberg.
// All rights reserved. This file is part of cc-backend.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package repository

import (
	"encoding/json"
	"fmt"

	cclog "github.com/ClusterCockpit/cc-lib/v2/ccLogger"
	"github.com/ClusterCockpit/cc-lib/v2/schema"
	sq "github.com/Masterminds/squirrel"
	"github.com/jmoiron/sqlx"
)

const (
	// secondsPerDay is the number of seconds in 24 hours, used for duplicate detection.
	secondsPerDay = 86400
)

const NamedJobCacheInsert string = `INSERT INTO job_cache (
	job_id, hpc_user, project, cluster, subcluster, cluster_partition, array_job_id, num_nodes, num_hwthreads, num_acc,
	shared, monitoring_status, smt, job_state, start_time, duration, walltime, footprint, energy, energy_footprint, resources, meta_data
) VALUES (
	:job_id, :hpc_user, :project, :cluster, :subcluster, :cluster_partition, :array_job_id, :num_nodes, :num_hwthreads, :num_acc,
  :shared, :monitoring_status, :smt, :job_state, :start_time, :duration, :walltime, :footprint,  :energy, :energy_footprint, :resources, :meta_data
);`

const NamedJobInsert string = `INSERT INTO job (
	job_id, hpc_user, project, cluster, subcluster, cluster_partition, array_job_id, num_nodes, num_hwthreads, num_acc,
	shared, monitoring_status, smt, job_state, start_time, duration, walltime, footprint, energy, energy_footprint, resources, meta_data
) VALUES (
	:job_id, :hpc_user, :project, :cluster, :subcluster, :cluster_partition, :array_job_id, :num_nodes, :num_hwthreads, :num_acc,
  :shared, :monitoring_status, :smt, :job_state, :start_time, :duration, :walltime, :footprint,  :energy, :energy_footprint, :resources, :meta_data
);`

// InsertJobDirect inserts a job directly into the job table (not job_cache).
// Use this when the returned ID will be used for operations on the job table
// (e.g., adding tags), or for imported jobs that are already completed.
func (r *JobRepository) InsertJobDirect(job *schema.Job) (int64, error) {
	r.Mutex.Lock()
	defer r.Mutex.Unlock()

	res, err := r.DB.NamedExec(NamedJobInsert, job)
	if err != nil {
		cclog.Warn("Error while NamedJobInsert (direct)")
		return 0, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		cclog.Warn("Error while getting last insert ID (direct)")
		return 0, err
	}

	return id, nil
}

func (r *JobRepository) InsertJob(job *schema.Job) (int64, error) {
	r.Mutex.Lock()
	defer r.Mutex.Unlock()

	res, err := r.DB.NamedExec(NamedJobCacheInsert, job)
	if err != nil {
		cclog.Warn("Error while NamedJobInsert")
		return 0, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		cclog.Warn("Error while getting last insert ID")
		return 0, err
	}

	return id, nil
}

func (r *JobRepository) SyncJobs() ([]*schema.Job, error) {
	r.Mutex.Lock()
	defer r.Mutex.Unlock()

	query := sq.Select(jobCacheColumns...).From("job_cache")

	rows, err := query.RunWith(r.stmtCache).Query()
	if err != nil {
		cclog.Errorf("Error while running query %v", err)
		return nil, err
	}
	defer rows.Close()

	jobs := make([]*schema.Job, 0, 50)
	for rows.Next() {
		job, err := scanJob(rows)
		if err != nil {
			cclog.Warn("Error while scanning rows")
			return nil, err
		}
		jobs = append(jobs, job)
	}

	// Transfer cached jobs to main table and clear cache in a single transaction.
	tx, err := r.DB.Beginx()
	if err != nil {
		cclog.Errorf("SyncJobs: begin transaction: %v", err)
		return nil, err
	}
	defer tx.Rollback()

	// Use INSERT OR IGNORE to skip jobs already transferred by the stop path
	_, err = tx.Exec(
		"INSERT OR IGNORE INTO job (job_id, cluster, subcluster, start_time, hpc_user, project, cluster_partition, array_job_id, num_nodes, num_hwthreads, num_acc, shared, monitoring_status, smt, job_state, duration, walltime, footprint, energy, energy_footprint, resources, meta_data) SELECT job_id, cluster, subcluster, start_time, hpc_user, project, cluster_partition, array_job_id, num_nodes, num_hwthreads, num_acc, shared, monitoring_status, smt, job_state, duration, walltime, footprint, energy, energy_footprint, resources, meta_data FROM job_cache")
	if err != nil {
		cclog.Errorf("Error while Job sync: %v", err)
		return nil, err
	}

	_, err = tx.Exec("DELETE FROM job_cache")
	if err != nil {
		cclog.Errorf("Error while Job cache clean: %v", err)
		return nil, err
	}

	if err := tx.Commit(); err != nil {
		cclog.Errorf("SyncJobs: commit transaction: %v", err)
		return nil, err
	}

	// Resolve correct job.id from the job table. The IDs read from job_cache
	// are from a different auto-increment sequence and must not be used to
	// query the job table.
	for _, job := range jobs {
		var newID int64
		if err := sq.Select("job.id").From("job").
			Where("job.job_id = ? AND job.cluster = ? AND job.start_time = ?",
				job.JobID, job.Cluster, job.StartTime).
			RunWith(r.stmtCache).QueryRow().Scan(&newID); err != nil {
			cclog.Warnf("SyncJobs: could not resolve job table id for job %d on %s: %v",
				job.JobID, job.Cluster, err)
			continue
		}
		job.ID = &newID
	}

	return jobs, nil
}

// transferCachedJobToMainWithTx moves a job from job_cache to the job table
// within an existing transaction. Caller must hold r.Mutex. Does NOT commit the transaction.
// Returns the new job table ID.
func (r *JobRepository) transferCachedJobToMainWithTx(tx *sqlx.Tx, cacheID int64) (int64, error) {
	var job schema.Job
	err := tx.Get(&job, "SELECT job_id, cluster, start_time, job_state, monitoring_status FROM job_cache WHERE id = ?", cacheID)
	if err != nil {
		cclog.Warnf("Error fetching cached job %d before transfer: %v", cacheID, err)
	}

	res, err := tx.Exec(
		"INSERT INTO job (job_id, cluster, subcluster, start_time, hpc_user, project, cluster_partition, array_job_id, num_nodes, num_hwthreads, num_acc, shared, monitoring_status, smt, job_state, duration, walltime, footprint, energy, energy_footprint, resources, meta_data) SELECT job_id, cluster, subcluster, start_time, hpc_user, project, cluster_partition, array_job_id, num_nodes, num_hwthreads, num_acc, shared, monitoring_status, smt, job_state, duration, walltime, footprint, energy, energy_footprint, resources, meta_data FROM job_cache WHERE id = ?",
		cacheID)
	if err != nil {
		return 0, fmt.Errorf("transferring cached job %d to main table failed: %w", cacheID, err)
	}

	newID, err := res.LastInsertId()
	if err != nil {
		return 0, fmt.Errorf("getting new job ID after transfer failed: %w", err)
	}

	_, err = tx.Exec("DELETE FROM job_cache WHERE id = ?", cacheID)
	if err != nil {
		return 0, fmt.Errorf("deleting cached job %d after transfer failed: %w", cacheID, err)
	}

	if job.JobID != 0 {
		job.ID = &newID
		eventRepo := GetJobEventRepository()
		state := string(job.State)
		err = eventRepo.RecordEventWithTx(tx, &job, EventTypeCacheTransfer, SourceRepository,
			nil, &state, nil, &job.MonitoringStatus,
			map[string]interface{}{"oldCacheID": cacheID, "newJobID": newID},
			"Job transferred from cache to main table")
		if err != nil {
			return 0, fmt.Errorf("TransferCachedJobToMainWithTx: record event: %w", err)
		}
	}

	return newID, nil
}

// TransferCachedJobToMain moves a job from job_cache to the job table.
// Caller must hold r.Mutex. Returns the new job table ID.
func (r *JobRepository) TransferCachedJobToMain(cacheID int64) (int64, error) {
	tx, err := r.DB.Beginx()
	if err != nil {
		return 0, fmt.Errorf("TransferCachedJobToMain: begin transaction: %w", err)
	}
	defer tx.Rollback()

	newID, err := r.transferCachedJobToMainWithTx(tx, cacheID)
	if err != nil {
		return 0, err
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("TransferCachedJobToMain: commit: %w", err)
	}

	return newID, nil
}

// Start inserts a new job in the table, returning the unique job ID.
// Statistics are not transfered!
func (r *JobRepository) Start(job *schema.Job) (id int64, err error) {
	job.RawFootprint, err = json.Marshal(job.Footprint)
	if err != nil {
		return -1, fmt.Errorf("REPOSITORY/JOB > encoding footprint field failed: %w", err)
	}

	job.RawResources, err = json.Marshal(job.Resources)
	if err != nil {
		return -1, fmt.Errorf("REPOSITORY/JOB > encoding resources field failed: %w", err)
	}

	job.RawMetaData, err = json.Marshal(job.MetaData)
	if err != nil {
		return -1, fmt.Errorf("REPOSITORY/JOB > encoding metaData field failed: %w", err)
	}

	r.Mutex.Lock()
	defer r.Mutex.Unlock()

	tx, err := r.DB.Beginx()
	if err != nil {
		return -1, fmt.Errorf("Start: begin transaction: %w", err)
	}
	defer tx.Rollback()

	res, err := tx.NamedExec(NamedJobCacheInsert, job)
	if err != nil {
		cclog.Warn("Error while NamedJobInsert in tx")
		return -1, err
	}
	id, err = res.LastInsertId()
	if err != nil {
		cclog.Warn("Error while getting last insert ID in tx")
		return -1, err
	}

	cachedJob := *job
	cachedJob.ID = &id
	eventRepo := GetJobEventRepository()
	newState := string(job.State)
	err = eventRepo.RecordEventWithTx(tx, &cachedJob, EventTypeJobCreated, SourceRepository,
		nil, &newState, nil, &job.MonitoringStatus,
		map[string]interface{}{"cache": true}, "Job created in job_cache")
	if err != nil {
		return -1, fmt.Errorf("Start: record event: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return -1, fmt.Errorf("Start: commit transaction: %w", err)
	}

	return id, nil
}

// StartDirect inserts a new job directly into the job table (not job_cache).
// Use this when the returned ID will immediately be used for job table
// operations such as adding tags.
func (r *JobRepository) StartDirect(job *schema.Job) (id int64, err error) {
	job.RawFootprint, err = json.Marshal(job.Footprint)
	if err != nil {
		return -1, fmt.Errorf("REPOSITORY/JOB > encoding footprint field failed: %w", err)
	}

	job.RawResources, err = json.Marshal(job.Resources)
	if err != nil {
		return -1, fmt.Errorf("REPOSITORY/JOB > encoding resources field failed: %w", err)
	}

	job.RawMetaData, err = json.Marshal(job.MetaData)
	if err != nil {
		return -1, fmt.Errorf("REPOSITORY/JOB > encoding metaData field failed: %w", err)
	}

	r.Mutex.Lock()
	defer r.Mutex.Unlock()

	tx, err := r.DB.Beginx()
	if err != nil {
		return -1, fmt.Errorf("StartDirect: begin transaction: %w", err)
	}
	defer tx.Rollback()

	res, err := tx.NamedExec(NamedJobInsert, job)
	if err != nil {
		cclog.Warn("Error while NamedJobInsert (direct) in tx")
		return -1, err
	}
	id, err = res.LastInsertId()
	if err != nil {
		cclog.Warn("Error while getting last insert ID (direct) in tx")
		return -1, err
	}

	cachedJob := *job
	cachedJob.ID = &id
	eventRepo := GetJobEventRepository()
	newState := string(job.State)
	err = eventRepo.RecordEventWithTx(tx, &cachedJob, EventTypeJobCreated, SourceRepository,
		nil, &newState, nil, &job.MonitoringStatus,
		map[string]interface{}{"cache": false}, "Job created directly in job table")
	if err != nil {
		return -1, fmt.Errorf("StartDirect: record event: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return -1, fmt.Errorf("StartDirect: commit transaction: %w", err)
	}

	return id, nil
}

// stopWithTx updates the job state within an existing transaction.
// Caller must hold r.Mutex. Does NOT commit the transaction.
func (r *JobRepository) stopWithTx(
	tx *sqlx.Tx,
	jobID int64,
	duration int32,
	state schema.JobState,
	monitoringStatus int32,
) (err error) {
	var oldState string
	var oldMonitoringStatus int32
	var job schema.Job
	job.ID = &jobID
	err = sq.Select("job.job_id", "job.cluster", "job.start_time", "job.job_state", "job.monitoring_status").From("job").
		Where("job.id = ?", jobID).
		RunWith(tx).QueryRow().
		Scan(&job.JobID, &job.Cluster, &job.StartTime, &oldState, &oldMonitoringStatus)
	if err != nil {
		cclog.Warnf("Error fetching old state for job %d before stop: %v", jobID, err)
	}

	stmt := sq.Update("job").
		Set("job_state", state).
		Set("duration", duration).
		Set("monitoring_status", monitoringStatus).
		Where("job.id = ?", jobID)

	_, err = stmt.RunWith(tx).Exec()
	if err != nil {
		return fmt.Errorf("stopWithTx: update job: %w", err)
	}

	if job.JobID != 0 {
		eventRepo := GetJobEventRepository()
		oldStateStr := oldState
		newStateStr := string(state)
		oldMS := oldMonitoringStatus
		newMS := monitoringStatus
		err = eventRepo.RecordEventWithTx(tx, &job, EventTypeJobStopped, SourceRepository,
			&oldStateStr, &newStateStr, &oldMS, &newMS,
			map[string]interface{}{"duration": duration},
			fmt.Sprintf("Job stopped with state: %s", state))
		if err != nil {
			return fmt.Errorf("stopWithTx: record event: %w", err)
		}
	}

	return nil
}

// StartJobResult contains the result of an atomic start operation.
type StartJobResult struct {
	NewID     int64  // New database ID assigned to the job
	JobID     int64  // Cluster job ID
	Cluster   string // Cluster name
	StartTime int64  // Job start time
	User      string // Job user
	State     string // Initial job state
	IsDirect  bool   // Whether the job was written directly to job table (not cache)
}

// StopJobResult contains the result of an atomic stop operation.
type StopJobResult struct {
	NewID       int64  // New job ID if transferred from cache, same as input otherwise
	JobID       int64  // Cluster job ID
	Cluster     string // Cluster name
	StartTime   int64  // Job start time
	User        string // Job user
	State       string // Final job state
	Duration    int32  // Job duration
	IsArchiving bool   // Whether archiving should be triggered
}

// startWithTx inserts a job into job_cache within an existing transaction.
// Caller must hold r.Mutex. Does NOT commit the transaction.
// Returns the new job ID.
func (r *JobRepository) startWithTx(tx *sqlx.Tx, job *schema.Job) (int64, error) {
	res, err := tx.NamedExec(NamedJobCacheInsert, job)
	if err != nil {
		cclog.Warn("Error while NamedJobCacheInsert in tx")
		return 0, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		cclog.Warn("Error while getting last insert ID in tx")
		return 0, err
	}
	return id, nil
}

// startDirectWithTx inserts a job directly into the job table within an existing transaction.
// Caller must hold r.Mutex. Does NOT commit the transaction.
// Returns the new job ID.
func (r *JobRepository) startDirectWithTx(tx *sqlx.Tx, job *schema.Job) (int64, error) {
	res, err := tx.NamedExec(NamedJobInsert, job)
	if err != nil {
		cclog.Warn("Error while NamedJobInsert (direct) in tx")
		return 0, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		cclog.Warn("Error while getting last insert ID (direct) in tx")
		return 0, err
	}
	return id, nil
}

// StartJobWithEvent atomically starts a job with duplicate checking and event recording.
// This method handles:
//   - Locking
//   - Transaction management
//   - Duplicate checking (jobId + cluster + startTime within 24h)
//   - Job insertion (into job_cache or job table)
//   - job_created event recording
//   - Source-specific event recording (e.g., rest_start, nats_start)
//
// Parameters:
//   - job: The job to start
//   - useDirect: If true, insert directly into job table (not cache)
//   - eventType: Type of the source-specific event (e.g., EventTypeRESTStart, EventTypeNATSStart)
//   - eventSource: Source of the event (e.g., SourceRESTAPI, SourceNATS)
//   - eventDetails: Additional details for the event
//   - eventMessage: Human-readable message for the event
//
// Returns the new job information, or an error if a duplicate is found or insertion fails.
func (r *JobRepository) StartJobWithEvent(
	job *schema.Job,
	useDirect bool,
	eventType string,
	eventSource string,
	eventDetails map[string]interface{},
	eventMessage string,
) (*StartJobResult, error) {
	// Prepare JSON fields
	var err error
	job.RawFootprint, err = json.Marshal(job.Footprint)
	if err != nil {
		return nil, fmt.Errorf("StartJobWithEvent: encoding footprint field failed: %w", err)
	}

	job.RawResources, err = json.Marshal(job.Resources)
	if err != nil {
		return nil, fmt.Errorf("StartJobWithEvent: encoding resources field failed: %w", err)
	}

	job.RawMetaData, err = json.Marshal(job.MetaData)
	if err != nil {
		return nil, fmt.Errorf("StartJobWithEvent: encoding metaData field failed: %w", err)
	}

	r.Mutex.Lock()
	defer r.Mutex.Unlock()

	tx, err := r.DB.Beginx()
	if err != nil {
		return nil, fmt.Errorf("StartJobWithEvent: begin transaction: %w", err)
	}
	defer tx.Rollback()

	// Check for duplicates: same jobId + cluster within 24 hours
	jobs, err := r.FindAll(&job.JobID, &job.Cluster, nil)
	if err != nil && err.Error() != "sql: no rows in result set" {
		return nil, fmt.Errorf("StartJobWithEvent: duplicate check failed: %w", err)
	}
	if err == nil {
		for _, existingJob := range jobs {
			if (job.StartTime - existingJob.StartTime) < secondsPerDay {
				return nil, fmt.Errorf("a job with that jobId, cluster and startTime already exists: dbid: %d, jobid: %d",
					*existingJob.ID, existingJob.JobID)
			}
		}
	}

	// Insert job into job_cache or job table
	var id int64
	if useDirect {
		id, err = r.startDirectWithTx(tx, job)
	} else {
		id, err = r.startWithTx(tx, job)
	}
	if err != nil {
		return nil, fmt.Errorf("StartJobWithEvent: insert job: %w", err)
	}

	job.ID = &id

	// Record job_created event
	eventRepo := GetJobEventRepository()
	newState := string(job.State)
	cacheFlag := !useDirect
	err = eventRepo.RecordEventWithTx(tx, job, EventTypeJobCreated, SourceRepository,
		nil, &newState, nil, &job.MonitoringStatus,
		map[string]interface{}{"cache": cacheFlag},
		fmt.Sprintf("Job created in %s", map[bool]string{true: "job_cache", false: "job table"}[cacheFlag]))
	if err != nil {
		return nil, fmt.Errorf("StartJobWithEvent: record job_created event: %w", err)
	}

	// Record source-specific event (rest_start or nats_start)
	err = eventRepo.RecordEventWithTx(tx, job, eventType, eventSource,
		nil, &newState, nil, &job.MonitoringStatus,
		eventDetails, eventMessage)
	if err != nil {
		return nil, fmt.Errorf("StartJobWithEvent: record %s event: %w", eventType, err)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("StartJobWithEvent: commit transaction: %w", err)
	}

	result := &StartJobResult{
		NewID:     id,
		JobID:     job.JobID,
		Cluster:   job.Cluster,
		StartTime: job.StartTime,
		User:      job.User,
		State:     string(job.State),
		IsDirect:  useDirect,
	}

	return result, nil
}

// StopJobWithEvent atomically stops a job with additional event recording.
// This method handles:
//   - Cache invalidation
//   - Locking
//   - Transaction management
//   - Transfer from cache (if needed)
//   - Job state update
//   - job_stopped event recording
//   - Additional source-specific event recording (e.g., rest_stop, nats_stop)
//
// Parameters:
//   - jobID: Database ID of the job
//   - isCached: Whether the job is still in job_cache
//   - duration: Job duration in seconds
//   - state: Final job state
//   - monitoringStatus: Final monitoring status
//   - eventType: Type of the source-specific event (e.g., EventTypeRESTStop, EventTypeNATSStop)
//   - eventSource: Source of the event (e.g., SourceRESTAPI, SourceNATS)
//   - eventDetails: Additional details for the event
//   - eventMessage: Human-readable message for the event
//
// Returns the updated job information for downstream processing (e.g., archiving).
func (r *JobRepository) StopJobWithEvent(
	jobID int64,
	isCached bool,
	duration int32,
	state schema.JobState,
	monitoringStatus int32,
	eventType string,
	eventSource string,
	eventDetails map[string]interface{},
	eventMessage string,
) (*StopJobResult, error) {
	// Invalidate cache entries as job state is changing
	r.cache.Del(fmt.Sprintf("metadata:%d", jobID))
	r.cache.Del(fmt.Sprintf("energyFootprint:%d", jobID))

	r.Mutex.Lock()
	defer r.Mutex.Unlock()

	tx, err := r.DB.Beginx()
	if err != nil {
		return nil, fmt.Errorf("StopJobWithEvent: begin transaction: %w", err)
	}
	defer tx.Rollback()

	currentID := jobID

	// If the job is still in job_cache, transfer it to the job table first
	if isCached {
		newID, err := r.transferCachedJobToMainWithTx(tx, jobID)
		if err != nil {
			return nil, fmt.Errorf("StopJobWithEvent: transfer cached job: %w", err)
		}
		cclog.Infof("transferred cached job to main table: old id %d -> new id %d", jobID, newID)
		currentID = newID
	}

	// Update job state and record job_stopped event
	if err := r.stopWithTx(tx, currentID, duration, state, monitoringStatus); err != nil {
		return nil, fmt.Errorf("StopJobWithEvent: stop job: %w", err)
	}

	// Get updated job info for result and for recording the additional event
	var result StopJobResult
	var job schema.Job
	job.ID = &currentID
	err = sq.Select("job.job_id", "job.cluster", "job.start_time", "job.hpc_user", "job.job_state").From("job").
		Where("job.id = ?", currentID).
		RunWith(tx).QueryRow().
		Scan(&result.JobID, &result.Cluster, &result.StartTime, &result.User, &result.State)
	if err != nil {
		return nil, fmt.Errorf("StopJobWithEvent: fetch job info: %w", err)
	}

	// Record the source-specific event (e.g., rest_stop, nats_stop)
	job.JobID = result.JobID
	job.Cluster = result.Cluster
	job.StartTime = result.StartTime
	job.MonitoringStatus = monitoringStatus

	eventRepo := GetJobEventRepository()
	oldState := string(schema.JobStateRunning)
	newState := string(state)
	err = eventRepo.RecordEventWithTx(tx, &job, eventType, eventSource,
		&oldState, &newState, nil, &monitoringStatus,
		eventDetails, eventMessage)
	if err != nil {
		return nil, fmt.Errorf("StopJobWithEvent: record event: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("StopJobWithEvent: commit transaction: %w", err)
	}

	result.NewID = currentID
	result.Duration = duration
	result.IsArchiving = monitoringStatus != schema.MonitoringStatusDisabled

	return &result, nil
}

// Stop updates the job with the database id jobId using the provided arguments.
// This method handles locking and transaction internally.
func (r *JobRepository) Stop(
	jobID int64,
	duration int32,
	state schema.JobState,
	monitoringStatus int32,
) (err error) {
	// Invalidate cache entries as job state is changing
	r.cache.Del(fmt.Sprintf("metadata:%d", jobID))
	r.cache.Del(fmt.Sprintf("energyFootprint:%d", jobID))

	r.Mutex.Lock()
	defer r.Mutex.Unlock()

	tx, err := r.DB.Beginx()
	if err != nil {
		return fmt.Errorf("Stop: begin transaction: %w", err)
	}
	defer tx.Rollback()

	if err := r.stopWithTx(tx, jobID, duration, state, monitoringStatus); err != nil {
		return err
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("Stop: commit transaction: %w", err)
	}

	return nil
}
