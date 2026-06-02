// Copyright (C) NHR@FAU, University Erlangen-Nuremberg.
// All rights reserved. This file is part of cc-backend.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"

	"github.com/ClusterCockpit/cc-backend/internal/repository"
	cclog "github.com/ClusterCockpit/cc-lib/v2/ccLogger"
	"github.com/ClusterCockpit/cc-lib/v2/schema"
	"github.com/go-chi/chi/v5"
)

func handleScopeError(rw http.ResponseWriter, err error) {
	handleError(err, http.StatusForbidden, rw)
}

// resolveProjectAndAuthorize determines the effective project for injection-style
// endpoints (getJobs, startJob). When a project token is present, its project
// is forced regardless of the fallback. When no token, the fallback is used.
func resolveProjectAndAuthorize(rw http.ResponseWriter, r *http.Request, fallbackProject string, requireWrite bool) (string, bool) {
	token := repository.GetProjectTokenFromContext(r.Context())
	project := fallbackProject

	if token != nil {
		project = token.Project
		if fallbackProject != "" && fallbackProject != project {
			cclog.Warnf("project token override: token project=%s, requested project=%s", project, fallbackProject)
		}
	}

	if project == "" {
		handleError(fmt.Errorf("project is required"), http.StatusBadRequest, rw)
		return "", false
	}

	if err := repository.CheckProjectScope(r.Context(), project, requireWrite); err != nil {
		handleScopeError(rw, err)
		return "", false
	}

	return project, true
}

// authorizeJobProject checks that the caller is authorized to access a specific
// job's project. When a project token is present, the job's project must match
// the token's project exactly (no override). Session/JWT users are checked
// via CheckProjectScope.
func authorizeJobProject(rw http.ResponseWriter, r *http.Request, jobProject string, requireWrite bool) bool {
	token := repository.GetProjectTokenFromContext(r.Context())

	if token != nil {
		if token.Project != jobProject {
			cclog.Warnf("project token project=%s does not match job project=%s", token.Project, jobProject)
			handleScopeError(rw, fmt.Errorf("project token is for project '%s', but job belongs to project '%s'", token.Project, jobProject))
			return false
		}
		if requireWrite && !token.Scope.CanWrite() {
			handleScopeError(rw, fmt.Errorf("project token has read-only scope, but write access is required"))
			return false
		}
		return true
	}

	if err := repository.CheckProjectScope(r.Context(), jobProject, requireWrite); err != nil {
		handleScopeError(rw, err)
		return false
	}

	return true
}

// injectProjectInJSONBody reads the request body, forces the "project" field
// to the given value, re-encodes the body as JSON, and replaces r.Body.
// This ensures downstream handlers always receive the correct project
// regardless of what the caller submitted.
func injectProjectInJSONBody(rw http.ResponseWriter, r *http.Request, project string) bool {
	bodyBytes, err := io.ReadAll(r.Body)
	if err != nil {
		handleError(fmt.Errorf("reading request body failed: %w", err), http.StatusBadRequest, rw)
		return false
	}

	var data map[string]any
	if err := json.Unmarshal(bodyBytes, &data); err != nil {
		handleError(fmt.Errorf("parsing request body failed: %w", err), http.StatusBadRequest, rw)
		return false
	}

	if existing, ok := data["project"].(string); ok && existing != project {
		cclog.Warnf("project token body override: token project=%s, body project=%s", project, existing)
	}
	data["project"] = project

	newBody, err := json.Marshal(data)
	if err != nil {
		handleError(fmt.Errorf("re-encoding request body failed: %w", err), http.StatusInternalServerError, rw)
		return false
	}
	r.Body = io.NopCloser(bytes.NewReader(newBody))
	return true
}

// jobLookupFields extracts jobId, cluster, startTime from a JSON body.
type jobLookupFields struct {
	JobID     *int64  `json:"jobId"`
	Cluster   *string `json:"cluster"`
	StartTime *int64  `json:"startTime"`
}

// findJobByRequestBodyAndAuthorize reads the JSON body to extract job lookup
// fields (jobId, cluster, startTime), finds the job in the repository, checks
// project scope, and replays the body for the downstream handler.
// Returns the found job on success, or nil with rw already written on failure.
func (api *RestAPI) findJobByRequestBodyAndAuthorize(rw http.ResponseWriter, r *http.Request, requireWrite bool) (*schema.Job, bool) {
	bodyBytes, err := io.ReadAll(r.Body)
	if err != nil {
		handleError(fmt.Errorf("reading request body failed: %w", err), http.StatusBadRequest, rw)
		return nil, false
	}

	var peek jobLookupFields
	if err := json.Unmarshal(bodyBytes, &peek); err != nil {
		handleError(fmt.Errorf("parsing request body failed: %w", err), http.StatusBadRequest, rw)
		return nil, false
	}

	if peek.JobID == nil {
		handleError(fmt.Errorf("the field 'jobId' is required"), http.StatusBadRequest, rw)
		return nil, false
	}

	job, err := api.JobRepository.Find(peek.JobID, peek.Cluster, peek.StartTime)
	if err != nil {
		handleError(fmt.Errorf("finding job failed: %w", err), http.StatusNotFound, rw)
		return nil, false
	}

	if !authorizeJobProject(rw, r, job.Project, requireWrite) {
		return nil, false
	}

	r.Body = io.NopCloser(bytes.NewReader(bodyBytes))
	return job, true
}

func (api *RestAPI) getJobsScoped(rw http.ResponseWriter, r *http.Request) {
	project, ok := resolveProjectAndAuthorize(rw, r, r.URL.Query().Get("project"), false)
	if !ok {
		return
	}

	q := r.URL.Query()
	q.Set("project", project)
	r.URL.RawQuery = q.Encode()

	api.getJobs(rw, r)
}

func (api *RestAPI) getCompleteJobByIDScoped(rw http.ResponseWriter, r *http.Request) {
	job, ok := api.findJobAndCheckScope(rw, r, false)
	if !ok {
		return
	}
	cclog.Debugf("/projectapi/jobs/%s: scoped get job %d", chi.URLParam(r, "id"), job.JobID)
	api.getCompleteJobByID(rw, r)
}

func (api *RestAPI) getJobByIDScoped(rw http.ResponseWriter, r *http.Request) {
	job, ok := api.findJobAndCheckScope(rw, r, false)
	if !ok {
		return
	}
	cclog.Debugf("/projectapi/jobs/%s: scoped get job %d", chi.URLParam(r, "id"), job.JobID)
	api.getJobByID(rw, r)
}

func (api *RestAPI) getJobMetricsScoped(rw http.ResponseWriter, r *http.Request) {
	job, ok := api.findJobAndCheckScope(rw, r, false)
	if !ok {
		return
	}
	cclog.Debugf("/projectapi/jobs/metrics/%s: scoped get job metrics %d", chi.URLParam(r, "id"), job.JobID)
	api.getJobMetrics(rw, r)
}

func (api *RestAPI) startJobScoped(rw http.ResponseWriter, r *http.Request) {
	var peek struct {
		Project string `json:"project"`
	}
	bodyBytes, err := io.ReadAll(r.Body)
	if err != nil {
		handleError(fmt.Errorf("reading request body failed: %w", err), http.StatusBadRequest, rw)
		return
	}

	if err := json.Unmarshal(bodyBytes, &peek); err != nil {
		handleError(fmt.Errorf("parsing request body failed: %w", err), http.StatusBadRequest, rw)
		return
	}

	project, ok := resolveProjectAndAuthorize(rw, r, peek.Project, true)
	if !ok {
		return
	}

	r.Body = io.NopCloser(bytes.NewReader(bodyBytes))
	if !injectProjectInJSONBody(rw, r, project) {
		return
	}

	api.startJob(rw, r)
}

func (api *RestAPI) stopJobScoped(rw http.ResponseWriter, r *http.Request) {
	if _, ok := api.findJobByRequestBodyAndAuthorize(rw, r, true); !ok {
		return
	}
	api.stopJobByRequest(rw, r)
}

func (api *RestAPI) tagJobScoped(rw http.ResponseWriter, r *http.Request) {
	if _, ok := api.findJobAndCheckScope(rw, r, true); !ok {
		return
	}
	api.tagJob(rw, r)
}

func (api *RestAPI) removeTagJobScoped(rw http.ResponseWriter, r *http.Request) {
	if _, ok := api.findJobAndCheckScope(rw, r, true); !ok {
		return
	}
	api.removeTagJob(rw, r)
}

func (api *RestAPI) editMetaScoped(rw http.ResponseWriter, r *http.Request) {
	if _, ok := api.findJobAndCheckScope(rw, r, true); !ok {
		return
	}
	api.editMeta(rw, r)
}

func (api *RestAPI) editMetaByRequestScoped(rw http.ResponseWriter, r *http.Request) {
	if _, ok := api.findJobByRequestBodyAndAuthorize(rw, r, true); !ok {
		return
	}
	api.editMetaByRequest(rw, r)
}

func (api *RestAPI) deleteJobByIDScoped(rw http.ResponseWriter, r *http.Request) {
	if _, ok := api.findJobAndCheckScope(rw, r, true); !ok {
		return
	}
	api.deleteJobByID(rw, r)
}

func (api *RestAPI) deleteJobByRequestScoped(rw http.ResponseWriter, r *http.Request) {
	if _, ok := api.findJobByRequestBodyAndAuthorize(rw, r, true); !ok {
		return
	}
	api.deleteJobByRequest(rw, r)
}

func (api *RestAPI) deleteJobBeforeScoped(rw http.ResponseWriter, r *http.Request) {
	user := repository.GetUserFromContext(r.Context())
	token := repository.GetProjectTokenFromContext(r.Context())

	if token != nil {
		handleError(fmt.Errorf("project tokens cannot be used for bulk delete operations"), http.StatusForbidden, rw)
		return
	}
	if user == nil || !user.HasRole(schema.RoleAdmin) {
		handleError(fmt.Errorf("only admins can delete jobs before a timestamp"), http.StatusForbidden, rw)
		return
	}

	api.deleteJobBefore(rw, r)
}

func (api *RestAPI) findJobAndCheckScope(rw http.ResponseWriter, r *http.Request, requireWrite bool) (*schema.Job, bool) {
	idStr := chi.URLParam(r, "id")
	if idStr == "" {
		handleError(fmt.Errorf("job id is required"), http.StatusBadRequest, rw)
		return nil, false
	}

	id, err := strconv.ParseInt(idStr, 10, 64)
	if err != nil {
		handleError(fmt.Errorf("invalid job id: %w", err), http.StatusBadRequest, rw)
		return nil, false
	}

	job, err := api.JobRepository.FindByID(r.Context(), id)
	if err != nil {
		handleError(fmt.Errorf("finding job failed: %w", err), http.StatusNotFound, rw)
		return nil, false
	}

	if !authorizeJobProject(rw, r, job.Project, requireWrite) {
		return nil, false
	}

	return job, true
}
