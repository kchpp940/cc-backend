// Copyright (C) NHR@FAU, University Erlangen-Nuremberg.
// All rights reserved. This file is part of cc-backend.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package repository

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	cclog "github.com/ClusterCockpit/cc-lib/v2/ccLogger"
	"github.com/ClusterCockpit/cc-lib/v2/schema"
	sq "github.com/Masterminds/squirrel"
)

const secondsPerDay = 86400

var (
	ErrJobNotFound     = errors.New("job not found")
	ErrJobNotRunning   = errors.New("job is not in running state")
	ErrInvalidState    = errors.New("invalid job state transition")
	ErrAlreadyStopped  = errors.New("job has already been stopped")
	ErrInvalidStopTime = errors.New("stopTime must be >= startTime")
	ErrMonitoringFinal = errors.New("monitoring status is in final state, cannot be changed")
	ErrDuplicateJob    = errors.New("job with same jobId, cluster and startTime already exists")
)

var validTerminalJobStates = map[schema.JobState]bool{
	schema.JobStateCompleted:   true,
	schema.JobStateFailed:      true,
	schema.JobStateTimeout:     true,
	schema.JobStateCancelled:   true,
	schema.JobStateDeadline:    true,
	schema.JobStateNodeFail:    true,
	schema.JobStateBootFail:    true,
	schema.JobStatePreempted:   true,
	schema.JobStateOutOfMemory: true,
}

var validMonitoringTransitions = map[int32]map[int32]bool{
	schema.MonitoringStatusRunningOrArchiving: {
		schema.MonitoringStatusArchivingSuccessful: true,
		schema.MonitoringStatusArchivingFailed:     true,
		schema.MonitoringStatusDisabled:            true,
	},
}

func IsValidJobStateTransition(from, to schema.JobState) bool {
	if from == to {
		return false
	}

	if validTerminalJobStates[from] {
		return false
	}

	if from == schema.JobStateRunning {
		return validTerminalJobStates[to]
	}

	if from == schema.JobStatePending || from == schema.JobStateSuspended {
		return validTerminalJobStates[to] || to == schema.JobStateRunning
	}

	return false
}

func IsValidMonitoringTransition(from, to int32) bool {
	if from == to {
		return false
	}

	allowed, ok := validMonitoringTransitions[from]
	if !ok {
		return false
	}
	return allowed[to]
}

func IsTerminalJobState(state schema.JobState) bool {
	return validTerminalJobStates[state]
}

func IsTerminalMonitoringStatus(status int32) bool {
	_, ok := validMonitoringTransitions[status]
	return !ok
}

type StopJobResult struct {
	Job           *schema.Job
	IsCached      bool
	NewID         int64
	NeedsArchiving bool
}

func (r *JobRepository) TransitionJobState(jobID *schema.Job, targetState schema.JobState, stopTime int64) (*StopJobResult, error) {
	r.Mutex.Lock()
	defer r.Mutex.Unlock()

	if jobID == nil || jobID.ID == nil {
		return nil, fmt.Errorf("%w: job or job ID is nil", ErrJobNotFound)
	}

	if !targetState.Valid() {
		return nil, fmt.Errorf("%w: invalid target state: %s", ErrInvalidState, targetState)
	}

	if stopTime < jobID.StartTime {
		return nil, fmt.Errorf("%w: stopTime %d must be >= startTime %d", ErrInvalidStopTime, stopTime, jobID.StartTime)
	}

	isCached := false
	job, err := r.FindCached(&jobID.JobID, &jobID.Cluster, &jobID.StartTime)
	if err != nil && err != sql.ErrNoRows {
		return nil, fmt.Errorf("finding cached job failed: %w", err)
	}

	if err == sql.ErrNoRows {
		job, err = r.Find(&jobID.JobID, &jobID.Cluster, &jobID.StartTime)
		if err != nil {
			if err == sql.ErrNoRows {
				return nil, fmt.Errorf("%w: jobId=%d, cluster=%s, startTime=%d", ErrJobNotFound, jobID.JobID, jobID.Cluster, jobID.StartTime)
			}
			return nil, fmt.Errorf("finding job failed: %w", err)
		}
	} else {
		isCached = true
	}

	if !IsValidJobStateTransition(job.State, targetState) {
		if validTerminalJobStates[job.State] {
			return nil, fmt.Errorf("%w: current state is %s", ErrAlreadyStopped, job.State)
		}
		return nil, fmt.Errorf("%w: cannot transition from %s to %s", ErrInvalidState, job.State, targetState)
	}

	duration := int32(stopTime - job.StartTime)
	needsArchiving := job.MonitoringStatus != schema.MonitoringStatusDisabled

	var resultJob *schema.Job
	var newID int64

	if isCached {
		rowsAffected, newMainID, err := r.transitionCachedJob(*job.ID, duration, targetState, job.MonitoringStatus, job.State)
		if err != nil {
			return nil, err
		}
		if rowsAffected == 0 {
			return nil, fmt.Errorf("%w: cached job %d was already transitioned by a concurrent request", ErrAlreadyStopped, *job.ID)
		}

		cclog.Infof("transferred cached job to main table and transitioned state: old id %d -> new id %d (jobId=%d)", *job.ID, newMainID, job.JobID)

		resultJob, err = r.FindByIDDirect(newMainID)
		if err != nil {
			return nil, fmt.Errorf("reading transferred job from main table failed: %w", err)
		}
		newID = newMainID
	} else {
		rowsAffected, err := r.transitionJobInDB(*job.ID, duration, targetState, job.MonitoringStatus, job.State)
		if err != nil {
			return nil, fmt.Errorf("updating job state failed: %w", err)
		}
		if rowsAffected == 0 {
			return nil, fmt.Errorf("%w: job %d was already transitioned by a concurrent request", ErrAlreadyStopped, *job.ID)
		}

		resultJob, err = r.FindByIDDirect(*job.ID)
		if err != nil {
			return nil, fmt.Errorf("reading updated job from main table failed: %w", err)
		}
		newID = *job.ID
	}

	result := &StopJobResult{
		Job:            resultJob,
		IsCached:       isCached,
		NewID:          newID,
		NeedsArchiving: needsArchiving,
	}
	return result, nil
}

func (r *JobRepository) transitionJobInDB(jobID int64, duration int32, state schema.JobState, monitoringStatus int32, expectedState schema.JobState) (int64, error) {
	r.cache.Del(fmt.Sprintf("metadata:%d", jobID))
	r.cache.Del(fmt.Sprintf("energyFootprint:%d", jobID))

	stmt := sq.Update("job").
		Set("job_state", state).
		Set("duration", duration).
		Set("monitoring_status", monitoringStatus).
		Where(sq.Eq{"job.id": jobID, "job.job_state": expectedState})

	result, err := stmt.RunWith(r.stmtCache).Exec()
	if err != nil {
		return 0, fmt.Errorf("executing update failed: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("getting rows affected failed: %w", err)
	}

	return rowsAffected, nil
}

func (r *JobRepository) transitionCachedJob(cacheID int64, duration int32, state schema.JobState, monitoringStatus int32, expectedState schema.JobState) (int64, int64, error) {
	tx, err := r.DB.Beginx()
	if err != nil {
		return 0, 0, fmt.Errorf("transitionCachedJob: begin transaction: %w", err)
	}
	defer tx.Rollback()

	res, err := tx.Exec(
		"INSERT INTO job (job_id, cluster, subcluster, start_time, hpc_user, project, cluster_partition, array_job_id, num_nodes, num_hwthreads, num_acc, shared, monitoring_status, smt, job_state, duration, walltime, footprint, energy, energy_footprint, resources, meta_data) SELECT job_id, cluster, subcluster, start_time, hpc_user, project, cluster_partition, array_job_id, num_nodes, num_hwthreads, num_acc, shared, monitoring_status, smt, job_state, duration, walltime, footprint, energy, energy_footprint, resources, meta_data FROM job_cache WHERE id = ?",
		cacheID,
	)
	if err != nil {
		return 0, 0, fmt.Errorf("transitionCachedJob: inserting cached job %d into main table failed: %w", cacheID, err)
	}

	newID, err := res.LastInsertId()
	if err != nil {
		return 0, 0, fmt.Errorf("transitionCachedJob: getting new job ID after transfer failed: %w", err)
	}

	if newID == 0 {
		return 0, 0, fmt.Errorf("transitionCachedJob: cached job %d no longer exists (already transferred?): %w", cacheID, ErrAlreadyStopped)
	}

	res, err = tx.Exec(
		"UPDATE job SET job_state = ?, duration = ?, monitoring_status = ? WHERE id = ? AND job_state = ?",
		state, duration, monitoringStatus, newID, expectedState,
	)
	if err != nil {
		return 0, 0, fmt.Errorf("transitionCachedJob: updating transferred job state failed: %w", err)
	}

	rowsAffected, err := res.RowsAffected()
	if err != nil {
		return 0, 0, fmt.Errorf("transitionCachedJob: getting rows affected failed: %w", err)
	}

	if rowsAffected == 0 {
		return 0, 0, fmt.Errorf("transitionCachedJob: transferred job %d was not in expected state %s: %w", newID, expectedState, ErrAlreadyStopped)
	}

	_, err = tx.Exec("DELETE FROM job_cache WHERE id = ?", cacheID)
	if err != nil {
		return 0, 0, fmt.Errorf("transitionCachedJob: deleting cached job %d after transfer failed: %w", cacheID, err)
	}

	if err := tx.Commit(); err != nil {
		return 0, 0, fmt.Errorf("transitionCachedJob: commit: %w", err)
	}

	r.cache.Del(fmt.Sprintf("metadata:%d", cacheID))
	r.cache.Del(fmt.Sprintf("energyFootprint:%d", cacheID))

	return rowsAffected, newID, nil
}

func (r *JobRepository) UpdateMonitoringStatusAtomic(jobID int64, currentStatus, newStatus int32) error {
	r.Mutex.Lock()
	defer r.Mutex.Unlock()

	if !IsValidMonitoringTransition(currentStatus, newStatus) {
		if IsTerminalMonitoringStatus(currentStatus) {
			return fmt.Errorf("%w: current status is %d", ErrMonitoringFinal, currentStatus)
		}
		return fmt.Errorf("%w: cannot transition monitoring status from %d to %d", ErrInvalidState, currentStatus, newStatus)
	}

	r.cache.Del(fmt.Sprintf("metadata:%d", jobID))
	r.cache.Del(fmt.Sprintf("energyFootprint:%d", jobID))

	stmt := sq.Update("job").
		Set("monitoring_status", newStatus).
		Where(sq.Eq{"job.id": jobID, "job.monitoring_status": currentStatus})

	result, err := stmt.RunWith(r.stmtCache).Exec()
	if err != nil {
		return fmt.Errorf("executing update failed: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("getting rows affected failed: %w", err)
	}

	if rowsAffected == 0 {
		return fmt.Errorf("%w: job %d not in expected monitoring status %d", ErrJobNotRunning, jobID, currentStatus)
	}

	return nil
}

func (r *JobRepository) StartJobAtomic(job *schema.Job) (int64, error) {
	r.Mutex.Lock()
	defer r.Mutex.Unlock()

	jobs, err := r.FindAll(&job.JobID, &job.Cluster, nil)
	if err != nil && err != sql.ErrNoRows {
		return -1, fmt.Errorf("checking for duplicate failed: %w", err)
	}
	if err == nil {
		for _, existingJob := range jobs {
			if (job.StartTime - existingJob.StartTime) < secondsPerDay {
				return -1, fmt.Errorf("%w: jobId=%d, cluster=%s, startTime=%d, dbid=%d",
					ErrDuplicateJob, job.JobID, job.Cluster, job.StartTime, *existingJob.ID)
			}
		}
	}

	var id int64
	if len(job.Tags) > 0 {
		id, err = r.startDirectLocked(job)
	} else {
		id, err = r.startLocked(job)
	}
	if err != nil {
		return -1, fmt.Errorf("insert into database failed: %w", err)
	}

	return id, nil
}

func (r *JobRepository) startLocked(job *schema.Job) (id int64, err error) {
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

	return r.insertJobLocked(job)
}

func (r *JobRepository) startDirectLocked(job *schema.Job) (id int64, err error) {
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

	return r.insertJobDirectLocked(job)
}

func (r *JobRepository) insertJobLocked(job *schema.Job) (int64, error) {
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

func (r *JobRepository) insertJobDirectLocked(job *schema.Job) (int64, error) {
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
