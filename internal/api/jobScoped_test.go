// Copyright (C) NHR@FAU, University Erlangen-Nuremberg.
// All rights reserved. This file is part of cc-backend.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.
package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/ClusterCockpit/cc-backend/internal/api"
	"github.com/ClusterCockpit/cc-backend/internal/archiver"
	"github.com/ClusterCockpit/cc-backend/internal/auth"
	"github.com/ClusterCockpit/cc-backend/internal/config"
	"github.com/ClusterCockpit/cc-backend/internal/graph"
	"github.com/ClusterCockpit/cc-backend/internal/repository"
	"github.com/ClusterCockpit/cc-backend/pkg/archive"
	"github.com/ClusterCockpit/cc-backend/pkg/metricstore"
	ccconf "github.com/ClusterCockpit/cc-lib/v2/ccConfig"
	cclog "github.com/ClusterCockpit/cc-lib/v2/ccLogger"
	"github.com/ClusterCockpit/cc-lib/v2/schema"
	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	_ "github.com/mattn/go-sqlite3"
)

func setupScopedTest(t *testing.T) (*api.RestAPI, chi.Router) {
	t.Helper()
	repository.ResetConnection()

	const testconfig = `{
	"main": {
	   "addr": "0.0.0.0:8080",
	   "validate": false,
     "api-allowed-ips": ["*"]
  },
  "metric-store": {
    "checkpoints": { "interval": "12h" },
    "retention-in-memory": "48h",
    "memory-cap": 100
  },
	"archive": {
		 "kind": "file",
		 "path": "./var/job-archive"
	},
	"auth": {
     "jwts": { "max-age": "2m" }
  }
}`
	const testclusterJSON = `{
        "name": "testcluster",
		"subClusters": [{
				"name": "sc1",
				"nodes": "host123,host124,host125",
				"processorType": "Intel Core i7-4770",
				"socketsPerNode": 1,
				"coresPerSocket": 4,
				"threadsPerCore": 2,
                "flopRateScalar": { "unit": { "prefix": "G", "base": "F/s" }, "value": 14 },
                "flopRateSimd": { "unit": { "prefix": "G", "base": "F/s" }, "value": 112 },
                "memoryBandwidth": { "unit": { "prefix": "G", "base": "B/s" }, "value": 24 },
                "numberOfNodes": 70,
				"topology": {
					"node": [0, 1, 2, 3, 4, 5, 6, 7],
					"socket": [[0, 1, 2, 3, 4, 5, 6, 7]],
					"memoryDomain": [[0, 1, 2, 3, 4, 5, 6, 7]],
					"die": [[0, 1, 2, 3, 4, 5, 6, 7]],
					"core": [[0], [1], [2], [3], [4], [5], [6], [7]]
				}
			}
		],
		"metricConfig": [{
				"name": "load_one",
			    "unit": { "base": "" },
				"scope": "node",
				"timestep": 60,
                "aggregation": "avg",
				"peak": 8,
				"normal": 0,
				"caution": 0,
				"alert": 0
			}
		]
	}`

	cclog.Init("info", true)
	tmpdir := t.TempDir()
	jobarchive := tmpdir + "/job-archive"
	if err := os.MkdirAll(jobarchive, 0o777); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(jobarchive+"/version.txt", []byte("3"), 0o666); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(jobarchive+"/testcluster", 0o777); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(jobarchive+"/testcluster/cluster.json", []byte(testclusterJSON), 0o666); err != nil {
		t.Fatal(err)
	}

	dbfilepath := tmpdir + "/test.db"
	if err := repository.MigrateDB(dbfilepath); err != nil {
		t.Fatal(err)
	}

	cfgFilePath := tmpdir + "/config.json"
	if err := os.WriteFile(cfgFilePath, []byte(testconfig), 0o666); err != nil {
		t.Fatal(err)
	}

	ccconf.Init(cfgFilePath)
	metricstore.MetricStoreHandle = &metricstore.InternalMetricStore{}

	if cfg := ccconf.GetPackageConfig("main"); cfg != nil {
		config.Init(cfg)
	}
	archiveCfg := "{\"kind\": \"file\",\"path\": \"" + jobarchive + "\"}"
	repository.Connect(dbfilepath)
	if err := archive.Init(json.RawMessage(archiveCfg)); err != nil {
		t.Fatal(err)
	}
	archiver.Start(repository.GetJobRepository(), context.Background())
	if cfg := ccconf.GetPackageConfig("auth"); cfg != nil {
		auth.Init(&cfg)
	} else {
		auth.Init(nil)
	}
	graph.Init()

	restapi := api.New()

	managerAlpha := &schema.User{
		Username:   "mgr_alpha",
		Projects:   []string{"proj_alpha"},
		Roles:      []string{"manager"},
		AuthSource: schema.AuthViaLocalPassword,
	}
	managerBeta := &schema.User{
		Username:   "mgr_beta",
		Projects:   []string{"proj_beta"},
		Roles:      []string{"manager"},
		AuthSource: schema.AuthViaLocalPassword,
	}
	adminUser := &schema.User{
		Username:   "admin1",
		Projects:   []string{},
		Roles:      []string{"admin"},
		AuthSource: schema.AuthViaLocalPassword,
	}

	ur := repository.GetUserRepository()
	require.NoError(t, ur.AddUser(managerAlpha))
	require.NoError(t, ur.AddUser(managerBeta))
	require.NoError(t, ur.AddUser(adminUser))

	t.Cleanup(func() {
		if err := archiver.Shutdown(5 * time.Second); err != nil {
			cclog.Warnf("Archiver shutdown timeout: %v", err)
		}
	})

	r := chi.NewRouter()
	restapi.MountProjectScopeAPIRoutes(r)
	restapi.MountProjectTokenManagementRoutes(r)

	return restapi, r
}

func seedScopedJob(t *testing.T, restapi *api.RestAPI, project string, jobID int64, startTime int64) {
	t.Helper()
	r := chi.NewRouter()
	restapi.MountAPIRoutes(r)

	user := &schema.User{
		Username:   "mgr_" + project,
		Projects:   []string{project},
		Roles:      []string{"manager"},
		AuthSource: schema.AuthViaLocalPassword,
	}

	body := fmt.Sprintf(`{
		"jobId":            %d,
		"user":             "testuser",
		"project":          "%s",
		"cluster":          "testcluster",
		"partition":        "default",
		"walltime":         3600,
		"numNodes":         1,
		"numHwthreads":     8,
		"numAcc":           0,
		"shared":           "none",
		"monitoringStatus": 1,
		"smt":              1,
		"resources": [{"hostname": "host123", "hwthreads": [0,1,2,3,4,5,6,7]}],
		"startTime":        %d
	}`, jobID, project, startTime)

	req := httptest.NewRequest(http.MethodPost, "/jobs/start_job/", bytes.NewBufferString(body))
	rec := httptest.NewRecorder()
	ctx := context.WithValue(req.Context(), repository.ContextUserKey, user)
	r.ServeHTTP(rec, req.WithContext(ctx))
	require.Equal(t, http.StatusCreated, rec.Result().StatusCode)

	time.Sleep(200 * time.Millisecond)
	restapi.JobRepository.SyncJobs()
	time.Sleep(100 * time.Millisecond)
}

func contextWithUserAndToken(user *schema.User, token *repository.ProjectAPIToken) context.Context {
	ctx := context.Background()
	ctx = context.WithValue(ctx, repository.ContextUserKey, user)
	if token != nil {
		ctx = context.WithValue(ctx, repository.ContextProjectTokenKey, token)
	}
	return ctx
}

func TestProjectTokenGetJobsScoped_ProjectOverride(t *testing.T) {
	restapi, r := setupScopedTest(t)
	seedScopedJob(t, restapi, "proj_alpha", 1001, 1700000000)

	roToken := &repository.ProjectAPIToken{
		ID:      1,
		Project: "proj_alpha",
		Scope:   repository.TokenScopeRO,
	}

	user := &schema.User{Username: "mgr_alpha", Projects: []string{"proj_alpha"}, Roles: []string{"manager"}}

	t.Run("ro token can query its own project", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/jobs/?project=proj_alpha", nil)
		rec := httptest.NewRecorder()
		ctx := contextWithUserAndToken(user, roToken)
		r.ServeHTTP(rec, req.WithContext(ctx))
		assert.Equal(t, http.StatusOK, rec.Result().StatusCode)
	})

	t.Run("ro token forces project even when query param differs", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/jobs/?project=proj_beta", nil)
		rec := httptest.NewRecorder()
		ctx := contextWithUserAndToken(user, roToken)
		r.ServeHTTP(rec, req.WithContext(ctx))
		resp := rec.Result()
		assert.Equal(t, http.StatusOK, resp.StatusCode)

		var result api.GetJobsAPIResponse
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
		for _, job := range result.Jobs {
			assert.Equal(t, "proj_alpha", job.Project, "token should force proj_alpha regardless of query param")
		}
	})

	t.Run("session user without project gets 400 on missing project", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/jobs/", nil)
		rec := httptest.NewRecorder()
		ctx := contextWithUserAndToken(user, nil)
		r.ServeHTTP(rec, req.WithContext(ctx))
		assert.Equal(t, http.StatusBadRequest, rec.Result().StatusCode)
	})

	t.Run("session user with wrong project gets 403", func(t *testing.T) {
		mgrBeta := &schema.User{Username: "mgr_beta", Projects: []string{"proj_beta"}, Roles: []string{"manager"}}
		req := httptest.NewRequest(http.MethodGet, "/jobs/?project=proj_alpha", nil)
		rec := httptest.NewRecorder()
		ctx := contextWithUserAndToken(mgrBeta, nil)
		r.ServeHTTP(rec, req.WithContext(ctx))
		assert.Equal(t, http.StatusForbidden, rec.Result().StatusCode)
	})
}

func TestProjectTokenGetJobByIDScoped_CrossProjectDenied(t *testing.T) {
	restapi, r := setupScopedTest(t)
	seedScopedJob(t, restapi, "proj_alpha", 2001, 1700001000)

	roToken := &repository.ProjectAPIToken{
		ID:      1,
		Project: "proj_alpha",
		Scope:   repository.TokenScopeRO,
	}

	crossToken := &repository.ProjectAPIToken{
		ID:      2,
		Project: "proj_beta",
		Scope:   repository.TokenScopeRO,
	}

	user := &schema.User{Username: "mgr_alpha", Projects: []string{"proj_alpha"}, Roles: []string{"manager"}}

	jobs, err := restapi.JobRepository.FindAll(int64Ptr(2001), strPtr("testcluster"), nil)
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	jobID := *jobs[0].ID

	t.Run("ro token can read own project job", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/jobs/"+fmt.Sprint(jobID), nil)
		rec := httptest.NewRecorder()
		ctx := contextWithUserAndToken(user, roToken)
		r.ServeHTTP(rec, req.WithContext(ctx))
		assert.Equal(t, http.StatusOK, rec.Result().StatusCode)
	})

	t.Run("ro token cannot read cross-project job", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/jobs/"+fmt.Sprint(jobID), nil)
		rec := httptest.NewRecorder()
		ctx := contextWithUserAndToken(user, crossToken)
		r.ServeHTTP(rec, req.WithContext(ctx))
		assert.Equal(t, http.StatusForbidden, rec.Result().StatusCode)
	})
}

func TestProjectTokenWriteScoped_ROTokenDenied(t *testing.T) {
	restapi, r := setupScopedTest(t)
	seedScopedJob(t, restapi, "proj_alpha", 3001, 1700002000)

	roToken := &repository.ProjectAPIToken{
		ID:      1,
		Project: "proj_alpha",
		Scope:   repository.TokenScopeRO,
	}

	user := &schema.User{Username: "mgr_alpha", Projects: []string{"proj_alpha"}, Roles: []string{"manager"}}

	jobs, err := restapi.JobRepository.FindAll(int64Ptr(3001), strPtr("testcluster"), nil)
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	jobID := *jobs[0].ID

	t.Run("ro token denied for tagJob", func(t *testing.T) {
		body := `[{"type":"test","name":"tag1","scope":"global"}]`
		req := httptest.NewRequest(http.MethodPost, "/jobs/tag_job/"+fmt.Sprint(jobID), bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		ctx := contextWithUserAndToken(user, roToken)
		r.ServeHTTP(rec, req.WithContext(ctx))
		assert.Equal(t, http.StatusForbidden, rec.Result().StatusCode)
	})

	t.Run("ro token denied for editMeta", func(t *testing.T) {
		body := `{"key":"testkey","value":"testval"}`
		req := httptest.NewRequest(http.MethodPatch, "/jobs/edit_meta/"+fmt.Sprint(jobID), bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		ctx := contextWithUserAndToken(user, roToken)
		r.ServeHTTP(rec, req.WithContext(ctx))
		assert.Equal(t, http.StatusForbidden, rec.Result().StatusCode)
	})

	t.Run("ro token denied for deleteJobByID", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodDelete, "/jobs/delete_job/"+fmt.Sprint(jobID), nil)
		rec := httptest.NewRecorder()
		ctx := contextWithUserAndToken(user, roToken)
		r.ServeHTTP(rec, req.WithContext(ctx))
		assert.Equal(t, http.StatusForbidden, rec.Result().StatusCode)
	})

	t.Run("ro token denied for removeTagJob", func(t *testing.T) {
		body := `[{"type":"test","name":"tag1","scope":"global"}]`
		req := httptest.NewRequest(http.MethodDelete, "/jobs/tag_job/"+fmt.Sprint(jobID), bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		ctx := contextWithUserAndToken(user, roToken)
		r.ServeHTTP(rec, req.WithContext(ctx))
		assert.Equal(t, http.StatusForbidden, rec.Result().StatusCode)
	})
}

func TestProjectTokenStartJobScoped_ProjectOverride(t *testing.T) {
	restapi, r := setupScopedTest(t)

	rwToken := &repository.ProjectAPIToken{
		ID:      1,
		Project: "proj_alpha",
		Scope:   repository.TokenScopeRW,
	}

	roToken := &repository.ProjectAPIToken{
		ID:      2,
		Project: "proj_alpha",
		Scope:   repository.TokenScopeRO,
	}

	user := &schema.User{Username: "mgr_alpha", Projects: []string{"proj_alpha"}, Roles: []string{"manager"}}

	t.Run("ro token denied for startJob", func(t *testing.T) {
		body := `{
			"jobId":            4002,
			"user":             "testuser",
			"project":          "proj_alpha",
			"cluster":          "testcluster",
			"partition":        "default",
			"walltime":         3600,
			"numNodes":         1,
			"numHwthreads":     8,
			"numAcc":           0,
			"shared":           "none",
			"monitoringStatus": 1,
			"smt":              1,
			"resources": [{"hostname": "host123", "hwthreads": [0,1,2,3,4,5,6,7]}],
			"startTime":        1700003002
		}`
		req := httptest.NewRequest(http.MethodPost, "/jobs/start_job/", bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		ctx := contextWithUserAndToken(user, roToken)
		r.ServeHTTP(rec, req.WithContext(ctx))
		assert.Equal(t, http.StatusForbidden, rec.Result().StatusCode)
	})

	t.Run("rw token overrides body project to token project", func(t *testing.T) {
		body := `{
			"jobId":            4001,
			"user":             "testuser",
			"project":          "proj_beta",
			"cluster":          "testcluster",
			"partition":        "default",
			"walltime":         3600,
			"numNodes":         1,
			"numHwthreads":     8,
			"numAcc":           0,
			"shared":           "none",
			"monitoringStatus": 1,
			"smt":              1,
			"resources": [{"hostname": "host123", "hwthreads": [0,1,2,3,4,5,6,7]}],
			"startTime":        1700003000
		}`
		req := httptest.NewRequest(http.MethodPost, "/jobs/start_job/", bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		ctx := contextWithUserAndToken(user, rwToken)
		r.ServeHTTP(rec, req.WithContext(ctx))
		assert.Equal(t, http.StatusCreated, rec.Result().StatusCode)

		time.Sleep(100 * time.Millisecond)
		restapi.JobRepository.SyncJobs()

		job, err := restapi.JobRepository.Find(int64Ptr(4001), strPtr("testcluster"), int64Ptr(1700003000))
		require.NoError(t, err)
		assert.Equal(t, "proj_alpha", job.Project, "body project 'proj_beta' should have been overridden to token project 'proj_alpha'")
	})
}

func TestProjectTokenDeleteJobBeforeScoped_TokenDenied(t *testing.T) {
	_, r := setupScopedTest(t)

	rwToken := &repository.ProjectAPIToken{
		ID:      1,
		Project: "proj_alpha",
		Scope:   repository.TokenScopeRW,
	}

	user := &schema.User{Username: "mgr_alpha", Projects: []string{"proj_alpha"}, Roles: []string{"manager"}}

	t.Run("project token cannot bulk delete", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodDelete, "/jobs/delete_job_before/1800000000", nil)
		rec := httptest.NewRecorder()
		ctx := contextWithUserAndToken(user, rwToken)
		r.ServeHTTP(rec, req.WithContext(ctx))
		assert.Equal(t, http.StatusForbidden, rec.Result().StatusCode)
	})
}

func TestProjectTokenStopJobScoped_ROAndCrossProject(t *testing.T) {
	restapi, r := setupScopedTest(t)

	mgrAlpha := &schema.User{Username: "mgr_alpha", Projects: []string{"proj_alpha"}, Roles: []string{"manager"}}

	apiR := chi.NewRouter()
	restapi.MountAPIRoutes(apiR)

	startBody := `{
		"jobId":            5001,
		"user":             "testuser",
		"project":          "proj_alpha",
		"cluster":          "testcluster",
		"partition":        "default",
		"walltime":         3600,
		"numNodes":         1,
		"numHwthreads":     8,
		"numAcc":           0,
		"shared":           "none",
		"monitoringStatus": 1,
		"smt":              1,
		"resources": [{"hostname": "host123", "hwthreads": [0,1,2,3,4,5,6,7]}],
		"startTime":        1700004000
	}`
	req := httptest.NewRequest(http.MethodPost, "/jobs/start_job/", bytes.NewBufferString(startBody))
	rec := httptest.NewRecorder()
	ctx := context.WithValue(req.Context(), repository.ContextUserKey, mgrAlpha)
	apiR.ServeHTTP(rec, req.WithContext(ctx))
	require.Equal(t, http.StatusCreated, rec.Result().StatusCode)

	time.Sleep(200 * time.Millisecond)
	restapi.JobRepository.SyncJobs()
	time.Sleep(100 * time.Millisecond)

	roToken := &repository.ProjectAPIToken{ID: 1, Project: "proj_alpha", Scope: repository.TokenScopeRO}
	crossToken := &repository.ProjectAPIToken{ID: 2, Project: "proj_beta", Scope: repository.TokenScopeRW}

	stopBody := `{"jobId":5001,"startTime":1700004000,"cluster":"testcluster","jobState":"completed","stopTime":1700005000}`

	t.Run("ro token denied for stopJob", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/jobs/stop_job/", bytes.NewBufferString(stopBody))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		ctx := contextWithUserAndToken(mgrAlpha, roToken)
		r.ServeHTTP(rec, req.WithContext(ctx))
		assert.Equal(t, http.StatusForbidden, rec.Result().StatusCode)
	})

	t.Run("cross-project rw token denied for stopJob", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/jobs/stop_job/", bytes.NewBufferString(stopBody))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		ctx := contextWithUserAndToken(mgrAlpha, crossToken)
		r.ServeHTTP(rec, req.WithContext(ctx))
		assert.Equal(t, http.StatusForbidden, rec.Result().StatusCode)
	})
}

func int64Ptr(v int64) *int64 { return &v }
func strPtr(v string) *string { return &v }
