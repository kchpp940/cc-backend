// Copyright (C) NHR@FAU, University Erlangen-Nuremberg.
// All rights reserved. This file is part of cc-backend.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package repository

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/ClusterCockpit/cc-backend/internal/graph/model"
	cclog "github.com/ClusterCockpit/cc-lib/v2/ccLogger"
	"github.com/ClusterCockpit/cc-lib/v2/schema"
	sq "github.com/Masterminds/squirrel"
)

const StartTimeTolerance int64 = 86400

var (
	ErrNoRunningJob      = fmt.Errorf("no running job found")
	ErrAmbiguousJobMatch = fmt.Errorf("multiple running jobs match; startTime required to disambiguate")
)

// Find executes a SQL query to find a specific batch job.
// The job is queried using the batch job id, the cluster name,
// and the start time of the job in UNIX epoch time seconds.
// It returns a pointer to a schema.Job data structure and an error variable.
// To check if no job was found test err == sql.ErrNoRows
func (r *JobRepository) Find(
	jobID *int64,
	cluster *string,
	startTime *int64,
) (*schema.Job, error) {
	if jobID == nil {
		return nil, fmt.Errorf("jobID cannot be nil")
	}

	start := time.Now()
	q := sq.Select(jobColumns...).From("job").
		Where("job.job_id = ?", *jobID)

	if cluster != nil {
		q = q.Where("job.cluster = ?", *cluster)
	}
	if startTime != nil {
		q = q.Where("job.start_time = ?", *startTime)
	}

	q = q.OrderBy("job.id DESC").Limit(1) // always use newest matching job by db id if more than one match

	cclog.Debugf("Timer Find %s", time.Since(start))
	return scanJob(q.RunWith(r.stmtCache).QueryRow())
}

// FindCached executes a SQL query to find a specific batch job from the job_cache table.
// The job is queried using the batch job id, and optionally filtered by cluster name
// and start time (UNIX epoch time seconds). This method uses cached job data which
// may be stale but provides faster access than Find().
// It returns a pointer to a schema.Job data structure and an error variable.
// To check if no job was found test err == sql.ErrNoRows
func (r *JobRepository) FindCached(
	jobID *int64,
	cluster *string,
	startTime *int64,
) (*schema.Job, error) {
	if jobID == nil {
		return nil, fmt.Errorf("jobID cannot be nil")
	}

	q := sq.Select(jobCacheColumns...).From("job_cache").
		Where("job_cache.job_id = ?", *jobID)

	if cluster != nil {
		q = q.Where("job_cache.cluster = ?", *cluster)
	}
	if startTime != nil {
		q = q.Where("job_cache.start_time = ?", *startTime)
	}

	q = q.OrderBy("job_cache.id DESC").Limit(1) // always use newest matching job by db id if more than one match

	return scanJob(q.RunWith(r.stmtCache).QueryRow())
}

// FindAll executes a SQL query to find all batch jobs matching the given criteria.
// Jobs are queried using the batch job id, and optionally filtered by cluster name
// and start time (UNIX epoch time seconds).
// It returns a slice of pointers to schema.Job data structures and an error variable.
// An empty slice is returned if no matching jobs are found.
func (r *JobRepository) FindAll(
	jobID *int64,
	cluster *string,
	startTime *int64,
) ([]*schema.Job, error) {
	if jobID == nil {
		return nil, fmt.Errorf("jobID cannot be nil")
	}

	start := time.Now()
	q := sq.Select(jobColumns...).From("job").
		Where("job.job_id = ?", *jobID)

	if cluster != nil {
		q = q.Where("job.cluster = ?", *cluster)
	}
	if startTime != nil {
		q = q.Where("job.start_time = ?", *startTime)
	}

	rows, err := q.RunWith(r.stmtCache).Query()
	if err != nil {
		cclog.Errorf("Error while running FindAll query for jobID=%d: %v", *jobID, err)
		return nil, fmt.Errorf("failed to execute FindAll query: %w", err)
	}
	defer rows.Close()

	jobs := make([]*schema.Job, 0, 10)
	for rows.Next() {
		job, err := scanJob(rows)
		if err != nil {
			cclog.Warnf("Error while scanning rows in FindAll: %v", err)
			return nil, fmt.Errorf("failed to scan job row: %w", err)
		}
		jobs = append(jobs, job)
	}
	cclog.Debugf("Timer FindAll %s", time.Since(start))
	return jobs, nil
}

// FindByTimeWindow finds a job in the main job table by jobId and cluster,
// matching startTime within a bidirectional tolerance window.
// This handles cases where the batch system re-reports a job with a slightly
// different startTime. It returns the closest matching job by startTime
// or sql.ErrNoRows if no match is found.
func (r *JobRepository) FindByTimeWindow(
	jobID *int64,
	cluster *string,
	startTime *int64,
) (*schema.Job, error) {
	if jobID == nil {
		return nil, fmt.Errorf("jobID cannot be nil")
	}

	q := sq.Select(jobColumns...).From("job").
		Where("job.job_id = ?", *jobID)

	if cluster != nil {
		q = q.Where("job.cluster = ?", *cluster)
	}
	if startTime != nil {
		q = q.Where("ABS(job.start_time - ?) < ?", *startTime, StartTimeTolerance)
		q = q.OrderBy("ABS(job.start_time - " + fmt.Sprintf("%d", *startTime) + ") ASC")
	} else {
		q = q.OrderBy("job.id DESC")
	}

	q = q.Limit(1)

	return scanJob(q.RunWith(r.stmtCache).QueryRow())
}

// FindCachedByTimeWindow finds a job in the job_cache table by jobId and cluster,
// matching startTime within a bidirectional tolerance window.
// It returns the closest matching cached job by startTime
// or sql.ErrNoRows if no match is found.
func (r *JobRepository) FindCachedByTimeWindow(
	jobID *int64,
	cluster *string,
	startTime *int64,
) (*schema.Job, error) {
	if jobID == nil {
		return nil, fmt.Errorf("jobID cannot be nil")
	}

	q := sq.Select(jobCacheColumns...).From("job_cache").
		Where("job_cache.job_id = ?", *jobID)

	if cluster != nil {
		q = q.Where("job_cache.cluster = ?", *cluster)
	}
	if startTime != nil {
		q = q.Where("ABS(job_cache.start_time - ?) < ?", *startTime, StartTimeTolerance)
		q = q.OrderBy("ABS(job_cache.start_time - " + fmt.Sprintf("%d", *startTime) + ") ASC")
	} else {
		q = q.OrderBy("job_cache.id DESC")
	}

	q = q.Limit(1)

	return scanJob(q.RunWith(r.stmtCache).QueryRow())
}

// FindAllByTimeWindow finds all jobs in the main job table by jobId and cluster,
// matching startTime within a bidirectional tolerance window.
// An empty slice is returned if no matching jobs are found.
func (r *JobRepository) FindAllByTimeWindow(
	jobID *int64,
	cluster *string,
	startTime *int64,
) ([]*schema.Job, error) {
	if jobID == nil {
		return nil, fmt.Errorf("jobID cannot be nil")
	}

	q := sq.Select(jobColumns...).From("job").
		Where("job.job_id = ?", *jobID)

	if cluster != nil {
		q = q.Where("job.cluster = ?", *cluster)
	}
	if startTime != nil {
		q = q.Where("ABS(job.start_time - ?) < ?", *startTime, StartTimeTolerance)
	}

	rows, err := q.RunWith(r.stmtCache).Query()
	if err != nil {
		cclog.Errorf("Error while running FindAllByTimeWindow query for jobID=%d: %v", *jobID, err)
		return nil, fmt.Errorf("failed to execute FindAllByTimeWindow query: %w", err)
	}
	defer rows.Close()

	jobs := make([]*schema.Job, 0, 10)
	for rows.Next() {
		job, err := scanJob(rows)
		if err != nil {
			cclog.Warnf("Error while scanning rows in FindAllByTimeWindow: %v", err)
			return nil, fmt.Errorf("failed to scan job row: %w", err)
		}
		jobs = append(jobs, job)
	}
	return jobs, nil
}

// FindAllCachedByTimeWindow finds all jobs in the job_cache table by jobId and cluster,
// matching startTime within a bidirectional tolerance window.
// An empty slice is returned if no matching jobs are found.
func (r *JobRepository) FindAllCachedByTimeWindow(
	jobID *int64,
	cluster *string,
	startTime *int64,
) ([]*schema.Job, error) {
	if jobID == nil {
		return nil, fmt.Errorf("jobID cannot be nil")
	}

	q := sq.Select(jobCacheColumns...).From("job_cache").
		Where("job_cache.job_id = ?", *jobID)

	if cluster != nil {
		q = q.Where("job_cache.cluster = ?", *cluster)
	}
	if startTime != nil {
		q = q.Where("ABS(job_cache.start_time - ?) < ?", *startTime, StartTimeTolerance)
	}

	rows, err := q.RunWith(r.stmtCache).Query()
	if err != nil {
		cclog.Errorf("Error while running FindAllCachedByTimeWindow query for jobID=%d: %v", *jobID, err)
		return nil, fmt.Errorf("failed to execute FindAllCachedByTimeWindow query: %w", err)
	}
	defer rows.Close()

	jobs := make([]*schema.Job, 0, 10)
	for rows.Next() {
		job, err := scanJob(rows)
		if err != nil {
			cclog.Warnf("Error while scanning rows in FindAllCachedByTimeWindow: %v", err)
			return nil, fmt.Errorf("failed to scan job row: %w", err)
		}
		jobs = append(jobs, job)
	}
	return jobs, nil
}

// UniqueRunningJobResult holds the result of FindUniqueRunningJob.
type UniqueRunningJobResult struct {
	Job      *schema.Job
	IsCached bool
}

// FindUniqueRunningJob finds the single running job matching jobId+cluster
// across both job_cache and job tables. It returns an error if there are
// zero or multiple running candidates, so callers must provide startTime
// to disambiguate.
func (r *JobRepository) FindUniqueRunningJob(
	jobID *int64,
	cluster *string,
) (*UniqueRunningJobResult, error) {
	if jobID == nil {
		return nil, fmt.Errorf("jobID cannot be nil")
	}

	var allRunning []*schema.Job
	var cachedSet map[int64]struct{}

	cachedCandidates, err := r.FindAllCachedByTimeWindow(jobID, cluster, nil)
	if err != nil {
		return nil, fmt.Errorf("checking cached jobs failed: %w", err)
	}
	for _, j := range cachedCandidates {
		if j.State == schema.JobStateRunning {
			allRunning = append(allRunning, j)
			if j.ID != nil {
				if cachedSet == nil {
					cachedSet = make(map[int64]struct{})
				}
				cachedSet[*j.ID] = struct{}{}
			}
		}
	}

	mainCandidates, err := r.FindAllByTimeWindow(jobID, cluster, nil)
	if err != nil {
		return nil, fmt.Errorf("checking jobs failed: %w", err)
	}
	for _, j := range mainCandidates {
		if j.State == schema.JobStateRunning {
			allRunning = append(allRunning, j)
		}
	}

	if len(allRunning) > 1 {
		return nil, fmt.Errorf("%w: jobId=%d", ErrAmbiguousJobMatch, *jobID)
	}
	if len(allRunning) == 1 {
		isCached := false
		if allRunning[0].ID != nil {
			if _, ok := cachedSet[*allRunning[0].ID]; ok {
				isCached = true
			}
		}
		return &UniqueRunningJobResult{Job: allRunning[0], IsCached: isCached}, nil
	}

	return nil, fmt.Errorf("%w: jobId=%d", ErrNoRunningJob, *jobID)
}

// GetJobList returns job IDs for non-running jobs.
// This is useful to process large job counts and intended to be used
// together with FindById to process jobs one by one.
// Use limit and offset for pagination. Use limit=0 to get all results (not recommended for large datasets).
func (r *JobRepository) GetJobList(limit int, offset int) ([]int64, error) {
	query := sq.Select("id").From("job").
		Where("job.job_state != 'running'")

	// Add pagination if limit is specified
	if limit > 0 {
		query = query.Limit(uint64(limit)).Offset(uint64(offset))
	}

	rows, err := query.RunWith(r.stmtCache).Query()
	if err != nil {
		cclog.Errorf("Error while running GetJobList query (limit=%d, offset=%d): %v", limit, offset, err)
		return nil, fmt.Errorf("failed to execute GetJobList query: %w", err)
	}
	defer rows.Close()

	jl := make([]int64, 0, 1000)
	for rows.Next() {
		var id int64
		err := rows.Scan(&id)
		if err != nil {
			cclog.Warnf("Error while scanning rows in GetJobList: %v", err)
			return nil, fmt.Errorf("failed to scan job ID: %w", err)
		}
		jl = append(jl, id)
	}

	cclog.Debugf("JobRepository.GetJobList(): Return job count %d", len(jl))
	return jl, nil
}

// FindByID executes a SQL query to find a specific batch job.
// The job is queried using the database id.
// It returns a pointer to a schema.Job data structure and an error variable.
// To check if no job was found test err == sql.ErrNoRows
func (r *JobRepository) FindByID(ctx context.Context, jobID int64) (*schema.Job, error) {
	q := sq.Select(jobColumns...).
		From("job").Where("job.id = ?", jobID)

	q, qerr := SecurityCheck(ctx, q)
	if qerr != nil {
		return nil, qerr
	}

	return scanJob(q.RunWith(r.stmtCache).QueryRowContext(ctx))
}

// FindByIDWithUser executes a SQL query to find a specific batch job.
// The job is queried using the database id. The user is passed directly,
// instead as part of the context.
// It returns a pointer to a schema.Job data structure and an error variable.
// To check if no job was found test err == sql.ErrNoRows
func (r *JobRepository) FindByIDWithUser(user *schema.User, jobID int64) (*schema.Job, error) {
	q := sq.Select(jobColumns...).
		From("job").Where("job.id = ?", jobID)

	q, qerr := SecurityCheckWithUser(user, q)
	if qerr != nil {
		return nil, qerr
	}

	return scanJob(q.RunWith(r.stmtCache).QueryRow())
}

// FindByIDDirect executes a SQL query to find a specific batch job.
// The job is queried using the database id.
// It returns a pointer to a schema.Job data structure and an error variable.
// To check if no job was found test err == sql.ErrNoRows
func (r *JobRepository) FindByIDDirect(jobID int64) (*schema.Job, error) {
	q := sq.Select(jobColumns...).
		From("job").Where("job.id = ?", jobID)
	return scanJob(q.RunWith(r.stmtCache).QueryRow())
}

// FindByJobID executes a SQL query to find a specific batch job.
// The job is queried using the slurm id and the clustername.
// It returns a pointer to a schema.Job data structure and an error variable.
// To check if no job was found test err == sql.ErrNoRows
func (r *JobRepository) FindByJobID(ctx context.Context, jobID int64, startTime int64, cluster string) (*schema.Job, error) {
	q := sq.Select(jobColumns...).
		From("job").
		Where("job.job_id = ?", jobID).
		Where("job.cluster = ?", cluster).
		Where("job.start_time = ?", startTime)

	q, qerr := SecurityCheck(ctx, q)
	if qerr != nil {
		return nil, qerr
	}

	return scanJob(q.RunWith(r.stmtCache).QueryRowContext(ctx))
}

// IsJobOwner checks if the specified user owns the batch job identified by jobID,
// startTime, and cluster. Returns true if the user is the owner, false otherwise.
// This method does not return errors; it returns false for both non-existent jobs
// and jobs owned by other users.
func (r *JobRepository) IsJobOwner(jobID int64, startTime int64, user string, cluster string) bool {
	q := sq.Select("id").
		From("job").
		Where("job.job_id = ?", jobID).
		Where("job.hpc_user = ?", user).
		Where("job.cluster = ?", cluster).
		Where("job.start_time = ?", startTime)

	_, err := scanJob(q.RunWith(r.stmtCache).QueryRow())
	if err != nil && err != sql.ErrNoRows {
		cclog.Warnf("IsJobOwner: unexpected error for jobID=%d, user=%s, cluster=%s: %v", jobID, user, cluster, err)
	}
	return err != sql.ErrNoRows
}

func (r *JobRepository) FindConcurrentJobs(
	ctx context.Context,
	job *schema.Job,
) (*model.JobLinkResultList, error) {
	if job == nil {
		return nil, nil
	}

	query, qerr := SecurityCheck(ctx, sq.Select("job.id", "job.job_id", "job.start_time").From("job"))
	if qerr != nil {
		return nil, qerr
	}

	query = query.Where("cluster = ?", job.Cluster)

	if len(job.Resources) == 0 {
		return nil, fmt.Errorf("job has no resources defined")
	}

	var startTime int64
	var stopTime int64

	startTime = job.StartTime
	hostname := job.Resources[0].Hostname

	if job.State == schema.JobStateRunning {
		stopTime = time.Now().Unix()
	} else {
		stopTime = startTime + int64(job.Duration)
	}

	// Time buffer constant for finding overlapping jobs
	// overlapBufferEnd: 200s buffer at job end to account for scheduling/cleanup overlap
	const overlapBufferEnd = 200

	stopTimeTail := stopTime - overlapBufferEnd
	startTimeFront := startTime + overlapBufferEnd

	queryRunning := query.Where("job.job_state = ?", "running").
		Where("job.start_time <= ?", stopTimeTail)
	// Get At Least One Exact Hostname Match from JSON Resources Array in Database
	queryRunning = queryRunning.Where("EXISTS (SELECT 1 FROM json_each(job.resources) WHERE json_extract(value, '$.hostname') = ?)", hostname)

	query = query.Where("job.job_state != ?", "running").
		Where("job.start_time < ?", stopTimeTail).
		Where("(job.start_time + job.duration) > ?", startTimeFront)
	// Get At Least One Exact Hostname Match from JSON Resources Array in Database
	query = query.Where("EXISTS (SELECT 1 FROM json_each(job.resources) WHERE json_extract(value, '$.hostname') = ?)", hostname)

	rows, err := query.RunWith(r.stmtCache).Query()
	if err != nil {
		cclog.Errorf("Error while running concurrent jobs query: %v", err)
		return nil, fmt.Errorf("failed to execute concurrent jobs query: %w", err)
	}
	defer rows.Close()

	items := make([]*model.JobLink, 0, 10)
	queryString := fmt.Sprintf("cluster=%s", job.Cluster)

	for rows.Next() {
		var id, jobID, startTime sql.NullInt64

		if err = rows.Scan(&id, &jobID, &startTime); err != nil {
			cclog.Warnf("Error while scanning concurrent job rows: %v", err)
			return nil, fmt.Errorf("failed to scan concurrent job row: %w", err)
		}

		if id.Valid {
			queryString += fmt.Sprintf("&jobId=%d", int(jobID.Int64))
			items = append(items,
				&model.JobLink{
					ID:    fmt.Sprint(id.Int64),
					JobID: int(jobID.Int64),
				})
		}
	}

	rows, err = queryRunning.RunWith(r.stmtCache).Query()
	if err != nil {
		cclog.Errorf("Error while running concurrent running jobs query: %v", err)
		return nil, fmt.Errorf("failed to execute concurrent running jobs query: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var id, jobID, startTime sql.NullInt64

		if err := rows.Scan(&id, &jobID, &startTime); err != nil {
			cclog.Warnf("Error while scanning running concurrent job rows: %v", err)
			return nil, fmt.Errorf("failed to scan running concurrent job row: %w", err)
		}

		if id.Valid {
			queryString += fmt.Sprintf("&jobId=%d", int(jobID.Int64))
			items = append(items,
				&model.JobLink{
					ID:    fmt.Sprint(id.Int64),
					JobID: int(jobID.Int64),
				})
		}
	}

	cnt := len(items)

	return &model.JobLinkResultList{
		ListQuery: &queryString,
		Items:     items,
		Count:     &cnt,
	}, nil
}
