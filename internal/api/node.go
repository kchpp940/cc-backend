// Copyright (C) NHR@FAU, University Erlangen-Nuremberg.
// All rights reserved. This file is part of cc-backend.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package api

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"strings"
	"time"

	"github.com/ClusterCockpit/cc-backend/internal/metricdispatch"
	"github.com/ClusterCockpit/cc-backend/internal/repository"
	"github.com/ClusterCockpit/cc-backend/pkg/archive"
	"github.com/ClusterCockpit/cc-backend/pkg/metricstore"
	cclog "github.com/ClusterCockpit/cc-lib/v2/ccLogger"
	"github.com/ClusterCockpit/cc-lib/v2/schema"
)

type UpdateNodeStatesRequest struct {
	Nodes   []schema.NodePayload `json:"nodes"`
	Cluster string               `json:"cluster" example:"fritz"`
}

type HealthCheckBackendError struct {
	SubCluster string `json:"subCluster"`
	Backend    string `json:"backend"`
	Error      string `json:"error"`
}

type HealthCheckSubClusterResult struct {
	SubCluster string                             `json:"subCluster"`
	Backend    string                             `json:"backend"`
	Nodes      map[string]metricstore.HealthCheckResult `json:"nodes"`
}

type HealthCheckResponse struct {
	Cluster string                           `json:"cluster"`
	Success []HealthCheckSubClusterResult    `json:"success"`
	Errors  []HealthCheckBackendError        `json:"errors,omitempty"`
}

type subClusterGroup struct {
	Name        string
	Nodes       []string
	MetricNames []string
	Backend     string
	Repo        metricdispatch.MetricDataRepository
}

type clusterResolution struct {
	Cluster  string
	Groups   []subClusterGroup
	Orphans  []string
}

func validateCluster(cluster string) error {
	if archive.GetCluster(cluster) == nil {
		return fmt.Errorf("unknown cluster: %s", cluster)
	}
	return nil
}

func resolveCluster(cluster string, hostnames []string) (*clusterResolution, error) {
	if err := validateCluster(cluster); err != nil {
		return nil, err
	}

	scMap := make(map[string][]string)
	var orphans []string

	for _, hostname := range hostnames {
		sc, err := archive.GetSubClusterByNode(cluster, hostname)
		if err != nil {
			orphans = append(orphans, hostname)
			continue
		}
		scMap[sc] = append(scMap[sc], hostname)
	}

	var groups []subClusterGroup
	for sc, nodes := range scMap {
		metricList := archive.GetMetricConfigSubCluster(cluster, sc)
		mn := metricListToNames(metricList)
		backend := getBackendIdentifier(cluster, sc)
		repo, err := metricdispatch.GetMetricDataRepo(cluster, sc)
		if err != nil {
			repo = nil
		}
		groups = append(groups, subClusterGroup{
			Name:        sc,
			Nodes:       nodes,
			MetricNames: mn,
			Backend:     backend,
			Repo:        repo,
		})
	}

	return &clusterResolution{
		Cluster: cluster,
		Groups:  groups,
		Orphans: orphans,
	}, nil
}

func (g *subClusterGroup) RunHealthCheck(cluster string, metrics []string) (map[string]metricstore.HealthCheckResult, error) {
	if g.Repo == nil {
		return nil, fmt.Errorf("no metric store configured for subcluster %s", g.Name)
	}
	scMetrics := metrics
	if len(metrics) == 0 {
		scMetrics = g.MetricNames
	}
	return g.Repo.HealthCheck(cluster, g.Nodes, scMetrics)
}

// metricListToNames converts a map of metric configurations to a list of metric names
func metricListToNames(metricList map[string]*schema.Metric) []string {
	names := make([]string, 0, len(metricList))
	for name := range metricList {
		names = append(names, name)
	}
	return names
}

// determineState resolves multiple states to a single state using priority order:
// allocated > reserved > idle > down > mixed.
// Exception: if both idle and down are present, down is returned.
func determineState(states []string) schema.SchedulerState {
	stateSet := make(map[string]bool, len(states))
	for _, s := range states {
		stateSet[strings.ToLower(s)] = true
	}

	switch {
	case stateSet["allocated"]:
		return schema.NodeStateAllocated
	case stateSet["reserved"]:
		return schema.NodeStateReserved
	case stateSet["idle"] && stateSet["down"]:
		return schema.NodeStateDown
	case stateSet["idle"]:
		return schema.NodeStateIdle
	case stateSet["down"]:
		return schema.NodeStateDown
	case stateSet["mixed"]:
		return schema.NodeStateMixed
	}

	return schema.NodeStateUnknown
}

// updateNodeStates godoc
// @summary     Deliver updated Slurm node states
// @tags Nodestates
// @description Returns a JSON-encoded list of users.
// @description Required query-parameter defines if all users or only users with additional special roles are returned.
// @produce     json
// @param       request body UpdateNodeStatesRequest true "Request body containing nodes and their states"
// @success     200     {object} api.DefaultAPIResponse "Success message"
// @failure     400     {object} api.ErrorResponse      "Bad Request"
// @failure     401     {object} api.ErrorResponse      "Unauthorized"
// @failure     403     {object} api.ErrorResponse      "Forbidden"
// @failure     500     {object} api.ErrorResponse      "Internal Server Error"
// @security    ApiKeyAuth
// @router      /api/nodestats/ [post]
func (api *RestAPI) updateNodeStates(rw http.ResponseWriter, r *http.Request) {
	// Parse request body
	req := UpdateNodeStatesRequest{}
	if err := decode(r.Body, &req); err != nil {
		handleError(fmt.Errorf("parsing request body failed: %w", err),
			http.StatusBadRequest, rw)
		return
	}

	if err := processNodeStateUpdate(&req); err != nil {
		handleError(err, http.StatusBadRequest, rw)
		return
	}

	rw.Header().Set("Content-Type", "application/json")
	rw.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(rw).Encode(DefaultAPIResponse{
		Message: fmt.Sprintf("Successfully updated %d node states for cluster %s", len(req.Nodes), req.Cluster),
	}); err != nil {
		cclog.Errorf("Failed to encode success response: %v", err)
	}
}

func processNodeStateUpdate(req *UpdateNodeStatesRequest) error {
	if len(req.Nodes) == 0 {
		return fmt.Errorf("node list is empty for cluster %s", req.Cluster)
	}

	hostnames := make([]string, 0, len(req.Nodes))
	for _, node := range req.Nodes {
		hostnames = append(hostnames, node.Hostname)
	}

	res, err := resolveCluster(req.Cluster, hostnames)
	if err != nil {
		return err
	}

	if len(res.Orphans) > 0 {
		return fmt.Errorf("subcluster lookup failed for nodes in cluster %s: %v", req.Cluster, res.Orphans)
	}

	for _, g := range res.Groups {
		if g.Repo == nil {
			return fmt.Errorf("no metric store for cluster %s subcluster %s", req.Cluster, g.Name)
		}
	}

	requestReceived := time.Now().Unix()
	repo := repository.GetNodeRepository()

	nodeStates := make(map[string]schema.SchedulerState, len(req.Nodes))
	for _, node := range req.Nodes {
		nodeStates[node.Hostname] = determineState(node.States)
	}

	healthResults := make(map[string]metricstore.HealthCheckResult)
	startMs := time.Now()

	for _, g := range res.Groups {
		if len(g.Nodes) == 0 {
			continue
		}
		results, err := g.RunHealthCheck(req.Cluster, nil)
		if err != nil {
			return fmt.Errorf("health check failed for subcluster %s in cluster %s: %w", g.Name, req.Cluster, err)
		}
		maps.Copy(healthResults, results)
	}

	cclog.Debugf("Timer updateNodeStates, MemStore HealthCheck: %s", time.Since(startMs))
	startDB := time.Now()

	updates := make([]repository.NodeStateUpdate, 0, len(req.Nodes))
	for _, node := range req.Nodes {
		state := nodeStates[node.Hostname]
		var healthState schema.MonitoringState
		var healthMetrics string
		if state == schema.NodeStateDown {
			healthState = schema.MonitoringStateFull
		} else {
			healthState = schema.MonitoringStateFailed
			if result, ok := healthResults[node.Hostname]; ok {
				healthState = result.State
				healthMetrics = result.HealthMetrics
			}
		}
		nodeState := schema.NodeStateDB{
			TimeStamp:       requestReceived,
			NodeState:       state,
			CpusAllocated:   node.CpusAllocated,
			MemoryAllocated: node.MemoryAllocated,
			GpusAllocated:   node.GpusAllocated,
			HealthState:     healthState,
			HealthMetrics:   healthMetrics,
			JobsRunning:     node.JobsRunning,
		}
		updates = append(updates, repository.NodeStateUpdate{
			Hostname:  node.Hostname,
			Cluster:   req.Cluster,
			NodeState: &nodeState,
		})
	}

	if err := repo.BatchUpdateNodeStates(updates); err != nil {
		return fmt.Errorf("batch update for cluster %s failed: %w", req.Cluster, err)
	}

	cclog.Debugf("Timer updateNodeStates, SQLite Inserts: %s", time.Since(startDB))
	return nil
}

func (api *RestAPI) healthCheck(rw http.ResponseWriter, r *http.Request) {
	req := metricstore.HealthCheckReq{}
	if err := decode(r.Body, &req); err != nil {
		handleError(fmt.Errorf("parsing request body failed: %w", err),
			http.StatusBadRequest, rw)
		return
	}

	resp, err := processHealthCheck(&req)
	if err != nil {
		handleError(err, http.StatusBadRequest, rw)
		return
	}

	rw.Header().Set("Content-Type", "application/json")
	if len(resp.Errors) > 0 {
		rw.WriteHeader(http.StatusServiceUnavailable)
	} else {
		rw.WriteHeader(http.StatusOK)
	}
	if err := json.NewEncoder(rw).Encode(resp); err != nil {
		cclog.Errorf("Failed to encode health check response: %v", err)
	}
}

func getBackendIdentifier(cluster, subcluster string) string {
	key := cluster + "-" + subcluster
	if _, ok := metricdispatch.HasMetricRepo(key); ok {
		return key
	}
	if _, ok := metricdispatch.HasMetricRepo(cluster); ok {
		return cluster
	}
	if _, ok := metricdispatch.HasMetricRepo("*"); ok {
		return "*"
	}
	return "internal"
}

func processHealthCheck(req *metricstore.HealthCheckReq) (*HealthCheckResponse, error) {
	resp := &HealthCheckResponse{
		Cluster: req.Cluster,
		Success: []HealthCheckSubClusterResult{},
		Errors:  []HealthCheckBackendError{},
	}

	if len(req.Nodes) == 0 {
		return nil, fmt.Errorf("node list is empty for cluster %s", req.Cluster)
	}

	res, err := resolveCluster(req.Cluster, req.Nodes)
	if err != nil {
		return nil, err
	}

	for _, hostname := range res.Orphans {
		resp.Errors = append(resp.Errors, HealthCheckBackendError{
			SubCluster: "",
			Backend:    "archive",
			Error:      fmt.Sprintf("subcluster lookup failed for node %s", hostname),
		})
	}

	for _, g := range res.Groups {
		if g.Repo == nil {
			resp.Errors = append(resp.Errors, HealthCheckBackendError{
				SubCluster: g.Name,
				Backend:    g.Backend,
				Error:      fmt.Sprintf("no metric store configured for subcluster %s", g.Name),
			})
			continue
		}

		results, err := g.RunHealthCheck(req.Cluster, req.MetricNames)
		if err != nil {
			resp.Errors = append(resp.Errors, HealthCheckBackendError{
				SubCluster: g.Name,
				Backend:    g.Backend,
				Error:      fmt.Sprintf("health check failed: %v", err),
			})
			continue
		}

		resp.Success = append(resp.Success, HealthCheckSubClusterResult{
			SubCluster: g.Name,
			Backend:    g.Backend,
			Nodes:      results,
		})
	}

	return resp, nil
}
