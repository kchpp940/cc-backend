// Copyright (C) NHR@FAU, University Erlangen-Nuremberg.
// All rights reserved. This file is part of cc-backend.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.
package repository

import (
	"database/sql"
	"encoding/json"
	"sync"
	"testing"

	"github.com/ClusterCockpit/cc-lib/v2/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIsValidJobStateTransition(t *testing.T) {
	testCases := []struct {
		name     string
		from     schema.JobState
		to       schema.JobState
		expected bool
	}{
		{"running to completed", schema.JobStateRunning, schema.JobStateCompleted, true},
		{"running to failed", schema.JobStateRunning, schema.JobStateFailed, true},
		{"running to cancelled", schema.JobStateRunning, schema.JobStateCancelled, true},
		{"running to timeout", schema.JobStateRunning, schema.JobStateTimeout, true},
		{"running to running", schema.JobStateRunning, schema.JobStateRunning, false},
		{"completed to running", schema.JobStateCompleted, schema.JobStateRunning, false},
		{"completed to failed", schema.JobStateCompleted, schema.JobStateFailed, false},
		{"pending to running", schema.JobStatePending, schema.JobStateRunning, true},
		{"pending to completed", schema.JobStatePending, schema.JobStateCompleted, true},
		{"suspended to running", schema.JobStateSuspended, schema.JobStateRunning, true},
		{"suspended to failed", schema.JobStateSuspended, schema.JobStateFailed, true},
		{"failed to running", schema.JobStateFailed, schema.JobStateRunning, false},
		{"boot_fail to completed", schema.JobStateBootFail, schema.JobStateCompleted, false},
		{"node_fail to running", schema.JobStateNodeFail, schema.JobStateRunning, false},
		{"preempted to running", schema.JobStatePreempted, schema.JobStateRunning, false},
		{"out_of_memory to running", schema.JobStateOutOfMemory, schema.JobStateRunning, false},
		{"deadline to running", schema.JobStateDeadline, schema.JobStateRunning, false},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			result := IsValidJobStateTransition(tc.from, tc.to)
			assert.Equal(t, tc.expected, result, "transition %s -> %s", tc.from, tc.to)
		})
	}
}

func TestIsValidMonitoringTransition(t *testing.T) {
	testCases := []struct {
		name     string
		from     int32
		to       int32
		expected bool
	}{
		{"running to successful", schema.MonitoringStatusRunningOrArchiving, schema.MonitoringStatusArchivingSuccessful, true},
		{"running to failed", schema.MonitoringStatusRunningOrArchiving, schema.MonitoringStatusArchivingFailed, true},
		{"running to disabled", schema.MonitoringStatusRunningOrArchiving, schema.MonitoringStatusDisabled, true},
		{"running to running", schema.MonitoringStatusRunningOrArchiving, schema.MonitoringStatusRunningOrArchiving, false},
		{"successful to running", schema.MonitoringStatusArchivingSuccessful, schema.MonitoringStatusRunningOrArchiving, false},
		{"successful to failed", schema.MonitoringStatusArchivingSuccessful, schema.MonitoringStatusArchivingFailed, false},
		{"failed to running", schema.MonitoringStatusArchivingFailed, schema.MonitoringStatusRunningOrArchiving, false},
		{"disabled to running", schema.MonitoringStatusDisabled, schema.MonitoringStatusRunningOrArchiving, false},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			result := IsValidMonitoringTransition(tc.from, tc.to)
			assert.Equal(t, tc.expected, result, "transition %d -> %d", tc.from, tc.to)
		})
	}
}

func TestIsTerminalJobState(t *testing.T) {
	testCases := []struct {
		state    schema.JobState
		expected bool
	}{
		{schema.JobStateRunning, false},
		{schema.JobStatePending, false},
		{schema.JobStateSuspended, false},
		{schema.JobStateCompleted, true},
		{schema.JobStateFailed, true},
		{schema.JobStateCancelled, true},
		{schema.JobStateTimeout, true},
		{schema.JobStateDeadline, true},
		{schema.JobStateNodeFail, true},
		{schema.JobStateBootFail, true},
		{schema.JobStatePreempted, true},
		{schema.JobStateOutOfMemory, true},
	}

	for _, tc := range testCases {
		t.Run(string(tc.state), func(t *testing.T) {
			result := IsTerminalJobState(tc.state)
			assert.Equal(t, tc.expected, result)
		})
	}
}

func TestIsTerminalMonitoringStatus(t *testing.T) {
	testCases := []struct {
		status   int32
		expected bool
	}{
		{schema.MonitoringStatusRunningOrArchiving, false},
		{schema.MonitoringStatusDisabled, true},
		{schema.MonitoringStatusArchivingFailed, true},
		{schema.MonitoringStatusArchivingSuccessful, true},
	}

	for _, tc := range testCases {
		t.Run(string(rune(tc.status)), func(t *testing.T) {
			result := IsTerminalMonitoringStatus(tc.status)
			assert.Equal(t, tc.expected, result)
		})
	}
}

func TestTransitionJobState(t *testing.T) {
	r := setup(t)

	t.Run("successful transition from running to completed", func(t *testing.T) {
		job := createTestJob(999100, "testcluster")
		job.RawResources, _ = encodeJSON(job.Resources)
		job.RawFootprint, _ = encodeJSON(job.Footprint)
		job.RawMetaData, _ = encodeJSON(job.MetaData)

		id, err := r.InsertJobDirect(job)
		require.NoError(t, err)
		job.ID = &id

		stopTime := job.StartTime + 3600
		result, err := r.TransitionJobState(job, schema.JobStateCompleted, stopTime)
		require.NoError(t, err)
		assert.NotNil(t, result)
		assert.Equal(t, id, result.NewID)
		assert.Equal(t, schema.JobStateCompleted, result.Job.State)
		assert.Equal(t, int32(3600), result.Job.Duration)
		assert.True(t, result.NeedsArchiving, "job with RunningOrArchiving status should need archiving")

		updatedJob, err := r.FindByIDDirect(id)
		require.NoError(t, err)
		assert.Equal(t, schema.JobStateCompleted, updatedJob.State)
		assert.Equal(t, int32(3600), updatedJob.Duration)
		assert.Equal(t, schema.MonitoringStatusRunningOrArchiving, updatedJob.MonitoringStatus, "monitoring_status should remain RunningOrArchiving until archiver completes")
	})

	t.Run("successful transition from running to failed", func(t *testing.T) {
		job := createTestJob(999101, "testcluster")
		job.RawResources, _ = encodeJSON(job.Resources)
		job.RawFootprint, _ = encodeJSON(job.Footprint)
		job.RawMetaData, _ = encodeJSON(job.MetaData)

		id, err := r.InsertJobDirect(job)
		require.NoError(t, err)
		job.ID = &id

		stopTime := job.StartTime + 1800
		result, err := r.TransitionJobState(job, schema.JobStateFailed, stopTime)
		require.NoError(t, err)
		assert.Equal(t, schema.JobStateFailed, result.Job.State)
		assert.Equal(t, int32(1800), result.Job.Duration)
		assert.True(t, result.NeedsArchiving)
	})

	t.Run("transition with Disabled monitoring does not need archiving", func(t *testing.T) {
		job := createTestJob(999106, "testcluster")
		job.MonitoringStatus = schema.MonitoringStatusDisabled
		job.RawResources, _ = encodeJSON(job.Resources)
		job.RawFootprint, _ = encodeJSON(job.Footprint)
		job.RawMetaData, _ = encodeJSON(job.MetaData)

		id, err := r.InsertJobDirect(job)
		require.NoError(t, err)
		job.ID = &id

		stopTime := job.StartTime + 3600
		result, err := r.TransitionJobState(job, schema.JobStateCompleted, stopTime)
		require.NoError(t, err)
		assert.False(t, result.NeedsArchiving, "job with Disabled monitoring should not need archiving")

		updatedJob, err := r.FindByIDDirect(id)
		require.NoError(t, err)
		assert.Equal(t, schema.MonitoringStatusDisabled, updatedJob.MonitoringStatus)
	})

	t.Run("transition from non-running state fails", func(t *testing.T) {
		job := createTestJob(999102, "testcluster")
		job.State = schema.JobStateCompleted
		job.Duration = 3600
		job.RawResources, _ = encodeJSON(job.Resources)
		job.RawFootprint, _ = encodeJSON(job.Footprint)
		job.RawMetaData, _ = encodeJSON(job.MetaData)

		id, err := r.InsertJobDirect(job)
		require.NoError(t, err)
		job.ID = &id

		stopTime := job.StartTime + 7200
		_, err = r.TransitionJobState(job, schema.JobStateFailed, stopTime)
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrAlreadyStopped)
	})

	t.Run("stopTime before startTime fails", func(t *testing.T) {
		job := createTestJob(999103, "testcluster")
		job.RawResources, _ = encodeJSON(job.Resources)
		job.RawFootprint, _ = encodeJSON(job.Footprint)
		job.RawMetaData, _ = encodeJSON(job.MetaData)

		id, err := r.InsertJobDirect(job)
		require.NoError(t, err)
		job.ID = &id

		stopTime := job.StartTime - 100
		_, err = r.TransitionJobState(job, schema.JobStateCompleted, stopTime)
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrInvalidStopTime)
	})

	t.Run("invalid target state fails", func(t *testing.T) {
		job := createTestJob(999104, "testcluster")
		job.RawResources, _ = encodeJSON(job.Resources)
		job.RawFootprint, _ = encodeJSON(job.Footprint)
		job.RawMetaData, _ = encodeJSON(job.MetaData)

		id, err := r.InsertJobDirect(job)
		require.NoError(t, err)
		job.ID = &id

		stopTime := job.StartTime + 3600
		_, err = r.TransitionJobState(job, schema.JobStateRunning, stopTime)
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrInvalidState)
	})

	t.Run("concurrent transitions only one succeeds and triggers archiving", func(t *testing.T) {
		job := createTestJob(999105, "testcluster")
		job.RawResources, _ = encodeJSON(job.Resources)
		job.RawFootprint, _ = encodeJSON(job.Footprint)
		job.RawMetaData, _ = encodeJSON(job.MetaData)

		id, err := r.InsertJobDirect(job)
		require.NoError(t, err)
		job.ID = &id

		stopTime := job.StartTime + 3600

		var wg sync.WaitGroup
		type transitionResult struct {
			result *StopJobResult
			err    error
		}
		results := make([]transitionResult, 2)

		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				jobCopy := *job
				results[idx].result, results[idx].err = r.TransitionJobState(&jobCopy, schema.JobStateCompleted, stopTime)
			}(i)
		}
		wg.Wait()

		successCount := 0
		needsArchivingCount := 0
		errorCount := 0
		for _, r := range results {
			if r.err == nil {
				successCount++
				if r.result.NeedsArchiving {
					needsArchivingCount++
				}
			} else {
				errorCount++
				assert.ErrorIs(t, r.err, ErrAlreadyStopped, "concurrent stop should return ErrAlreadyStopped")
			}
		}

		assert.Equal(t, 1, successCount, "only one transition should succeed")
		assert.Equal(t, 1, needsArchivingCount, "only the successful transition should need archiving")
		assert.Equal(t, 1, errorCount, "one transition should fail with ErrAlreadyStopped")
	})

	t.Run("duplicate stop after successful stop returns ErrAlreadyStopped", func(t *testing.T) {
		job := createTestJob(999107, "testcluster")
		job.RawResources, _ = encodeJSON(job.Resources)
		job.RawFootprint, _ = encodeJSON(job.Footprint)
		job.RawMetaData, _ = encodeJSON(job.MetaData)

		id, err := r.InsertJobDirect(job)
		require.NoError(t, err)
		job.ID = &id

		stopTime := job.StartTime + 3600
		result1, err := r.TransitionJobState(job, schema.JobStateCompleted, stopTime)
		require.NoError(t, err)
		assert.True(t, result1.NeedsArchiving, "first stop should need archiving")

		result1.Job.ID = &id
		_, err = r.TransitionJobState(result1.Job, schema.JobStateFailed, stopTime+100)
		require.Error(t, err, "second stop should fail")
		assert.ErrorIs(t, err, ErrAlreadyStopped)
	})

	t.Run("archiving enqueue failure rolls back monitoring status to ArchivingFailed", func(t *testing.T) {
		job := createTestJob(999108, "testcluster")
		job.RawResources, _ = encodeJSON(job.Resources)
		job.RawFootprint, _ = encodeJSON(job.Footprint)
		job.RawMetaData, _ = encodeJSON(job.MetaData)

		id, err := r.InsertJobDirect(job)
		require.NoError(t, err)
		job.ID = &id

		stopTime := job.StartTime + 3600
		result, err := r.TransitionJobState(job, schema.JobStateCompleted, stopTime)
		require.NoError(t, err)
		assert.True(t, result.NeedsArchiving, "job should need archiving")

		updatedJob, err := r.FindByIDDirect(id)
		require.NoError(t, err)
		assert.Equal(t, schema.MonitoringStatusRunningOrArchiving, updatedJob.MonitoringStatus, "after stop, monitoring_status should be RunningOrArchiving")

		err = r.UpdateMonitoringStatusAtomic(id, schema.MonitoringStatusRunningOrArchiving, schema.MonitoringStatusArchivingFailed)
		require.NoError(t, err, "rolling back monitoring status to ArchivingFailed should succeed")

		updatedJob, err = r.FindByIDDirect(id)
		require.NoError(t, err)
		assert.Equal(t, schema.MonitoringStatusArchivingFailed, updatedJob.MonitoringStatus, "monitoring status should be ArchivingFailed after rollback")
	})
}

func TestStartJobAtomic(t *testing.T) {
	r := setup(t)

	t.Run("successful job start", func(t *testing.T) {
		job := createTestJob(999200, "testcluster")
		job.State = schema.JobStateRunning

		id, err := r.StartJobAtomic(job)
		require.NoError(t, err)
		assert.Greater(t, id, int64(0))
	})

	t.Run("duplicate job start fails", func(t *testing.T) {
		job := createTestJob(999201, "testcluster")
		job.State = schema.JobStateRunning

		id1, err := r.StartJobAtomic(job)
		require.NoError(t, err)
		assert.Greater(t, id1, int64(0))

		job2 := createTestJob(999201, "testcluster")
		job2.State = schema.JobStateRunning
		job2.StartTime = job.StartTime + 3600

		_, err = r.StartJobAtomic(job2)
		require.NoError(t, err)

		job3 := createTestJob(999201, "testcluster")
		job3.State = schema.JobStateRunning

		_, err = r.StartJobAtomic(job3)
		require.Error(t, err)
	})

	t.Run("concurrent duplicate job starts only one succeeds", func(t *testing.T) {
		var wg sync.WaitGroup
		results := make([]struct {
			id  int64
			err error
		}, 3)

		for i := 0; i < 3; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				job := createTestJob(999202, "testcluster")
				job.State = schema.JobStateRunning
				results[idx].id, results[idx].err = r.StartJobAtomic(job)
			}(i)
		}
		wg.Wait()

		successCount := 0
		for _, r := range results {
			if r.err == nil {
				successCount++
			}
		}
		assert.Equal(t, 1, successCount, "only one concurrent start should succeed")
	})
}

func TestUpdateMonitoringStatusAtomic(t *testing.T) {
	r := setup(t)

	t.Run("successful update from running to successful", func(t *testing.T) {
		job := createTestJob(999300, "testcluster")
		job.MonitoringStatus = schema.MonitoringStatusRunningOrArchiving
		job.RawResources, _ = encodeJSON(job.Resources)
		job.RawFootprint, _ = encodeJSON(job.Footprint)
		job.RawMetaData, _ = encodeJSON(job.MetaData)

		id, err := r.InsertJobDirect(job)
		require.NoError(t, err)

		err = r.UpdateMonitoringStatusAtomic(id, schema.MonitoringStatusRunningOrArchiving, schema.MonitoringStatusArchivingSuccessful)
		require.NoError(t, err)

		updatedJob, err := r.FindByIDDirect(id)
		require.NoError(t, err)
		assert.Equal(t, schema.MonitoringStatusArchivingSuccessful, updatedJob.MonitoringStatus)
	})

	t.Run("update fails if current status doesn't match", func(t *testing.T) {
		job := createTestJob(999301, "testcluster")
		job.MonitoringStatus = schema.MonitoringStatusDisabled
		job.RawResources, _ = encodeJSON(job.Resources)
		job.RawFootprint, _ = encodeJSON(job.Footprint)
		job.RawMetaData, _ = encodeJSON(job.MetaData)

		id, err := r.InsertJobDirect(job)
		require.NoError(t, err)

		err = r.UpdateMonitoringStatusAtomic(id, schema.MonitoringStatusRunningOrArchiving, schema.MonitoringStatusArchivingSuccessful)
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrJobNotRunning)
	})

	t.Run("update to invalid status fails", func(t *testing.T) {
		job := createTestJob(999302, "testcluster")
		job.MonitoringStatus = schema.MonitoringStatusArchivingSuccessful
		job.RawResources, _ = encodeJSON(job.Resources)
		job.RawFootprint, _ = encodeJSON(job.Footprint)
		job.RawMetaData, _ = encodeJSON(job.MetaData)

		id, err := r.InsertJobDirect(job)
		require.NoError(t, err)

		err = r.UpdateMonitoringStatusAtomic(id, schema.MonitoringStatusArchivingSuccessful, schema.MonitoringStatusRunningOrArchiving)
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrMonitoringFinal)
	})
}

func TestTransitionCachedJob(t *testing.T) {
	r := setup(t)

	t.Run("transition cached job transfers to main table atomically", func(t *testing.T) {
		job := createTestJob(999400, "testcluster")
		job.RawResources, _ = encodeJSON(job.Resources)
		job.RawFootprint, _ = encodeJSON(job.Footprint)
		job.RawMetaData, _ = encodeJSON(job.MetaData)

		cacheID, err := r.InsertJob(job)
		require.NoError(t, err)
		job.ID = &cacheID

		stopTime := job.StartTime + 3600
		result, err := r.TransitionJobState(job, schema.JobStateCompleted, stopTime)
		require.NoError(t, err)
		assert.True(t, result.IsCached)
		assert.True(t, result.NeedsArchiving, "cached job with RunningOrArchiving should need archiving")
		assert.NotEqual(t, cacheID, result.NewID, "should have new ID in main table")
		assert.Equal(t, result.NewID, *result.Job.ID, "result.Job.ID must match result.NewID (main table ID)")
		assert.NotEqual(t, cacheID, *result.Job.ID, "result.Job must not have the old cache ID")
		assert.Equal(t, schema.JobStateCompleted, result.Job.State, "result.Job must have terminal state")
		assert.Equal(t, int32(3600), result.Job.Duration, "result.Job must have correct duration")

		_, err = r.FindCached(&job.JobID, &job.Cluster, &job.StartTime)
		assert.ErrorIs(t, err, sql.ErrNoRows, "job should no longer be in cache")

		updatedJob, err := r.FindByIDDirect(result.NewID)
		require.NoError(t, err)
		assert.Equal(t, schema.JobStateCompleted, updatedJob.State)
		assert.Equal(t, schema.MonitoringStatusRunningOrArchiving, updatedJob.MonitoringStatus, "monitoring_status should be preserved for archiver")
		assert.Equal(t, *result.Job.ID, *updatedJob.ID, "result.Job must match the main table record")
	})

	t.Run("transition cached job with Disabled monitoring does not need archiving", func(t *testing.T) {
		job := createTestJob(999401, "testcluster")
		job.MonitoringStatus = schema.MonitoringStatusDisabled
		job.RawResources, _ = encodeJSON(job.Resources)
		job.RawFootprint, _ = encodeJSON(job.Footprint)
		job.RawMetaData, _ = encodeJSON(job.MetaData)

		cacheID, err := r.InsertJob(job)
		require.NoError(t, err)
		job.ID = &cacheID

		stopTime := job.StartTime + 3600
		result, err := r.TransitionJobState(job, schema.JobStateCompleted, stopTime)
		require.NoError(t, err)
		assert.True(t, result.IsCached)
		assert.False(t, result.NeedsArchiving, "cached job with Disabled monitoring should not need archiving")
		assert.Equal(t, result.NewID, *result.Job.ID, "result.Job.ID must match result.NewID")
		assert.NotEqual(t, cacheID, *result.Job.ID, "result.Job must not have the old cache ID")

		updatedJob, err := r.FindByIDDirect(result.NewID)
		require.NoError(t, err)
		assert.Equal(t, schema.MonitoringStatusDisabled, updatedJob.MonitoringStatus)
	})
}

func encodeJSON(v interface{}) ([]byte, error) {
	return json.Marshal(v)
}
