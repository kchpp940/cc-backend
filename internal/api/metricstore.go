// Copyright (C) NHR@FAU, University Erlangen-Nuremberg.
// All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package api

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/ClusterCockpit/cc-backend/internal/metricdispatch"
	"github.com/ClusterCockpit/cc-backend/pkg/metricstore"
	cclog "github.com/ClusterCockpit/cc-lib/v2/ccLogger"
	"github.com/ClusterCockpit/cc-lib/v2/schema"

	"github.com/ClusterCockpit/cc-line-protocol/v2/lineprotocol"
)

// handleFree godoc
// @summary
// @tags free
// @description This endpoint allows the users to free the Buffers from the
// metric store. This endpoint offers the users to remove then systematically
// and also allows then to prune the data under node, if they do not want to
// remove the whole node.
// @produce     json
// @param       to        query    string        false  "up to timestamp"
// @success     200            {string} string  "ok"
// @failure     400            {object} api.ErrorResponse       "Bad Request"
// @failure     401            {object} api.ErrorResponse       "Unauthorized"
// @failure     403            {object} api.ErrorResponse       "Forbidden"
// @failure     500            {object} api.ErrorResponse       "Internal Server Error"
// @security    ApiKeyAuth
// @router      /free/ [post]
func freeMetrics(rw http.ResponseWriter, r *http.Request) {
	rawTo := r.URL.Query().Get("to")
	if rawTo == "" {
		handleError(errors.New("'to' is a required query parameter"), http.StatusBadRequest, rw)
		return
	}

	to, err := strconv.ParseInt(rawTo, 10, 64)
	if err != nil {
		handleError(err, http.StatusInternalServerError, rw)
		return
	}

	bodyDec := json.NewDecoder(r.Body)
	var selectors [][]string
	err = bodyDec.Decode(&selectors)
	if err != nil {
		http.Error(rw, err.Error(), http.StatusBadRequest)
		return
	}

	ms := metricstore.GetMemoryStore()
	n := 0
	for _, sel := range selectors {
		bn, err := ms.Free(sel, to)
		if err != nil {
			handleError(err, http.StatusInternalServerError, rw)
			return
		}

		n += bn
	}

	rw.WriteHeader(http.StatusOK)
	fmt.Fprintf(rw, "buffers freed: %d\n", n)
}

// handleWrite godoc
// @summary Receive metrics in InfluxDB line-protocol
// @tags write
// @description Write data to the in-memory store in the InfluxDB line-protocol using [this format](https://github.com/ClusterCockpit/cc-specifications/blob/master/metrics/lineprotocol_alternative.md)

// @accept      plain
// @produce     json
// @param       cluster        query string false "If the lines in the body do not have a cluster tag, use this value instead."
// @success     200            {string} string  "ok"
// @failure     400            {object} api.ErrorResponse       "Bad Request"
// @failure     401            {object} api.ErrorResponse       "Unauthorized"
// @failure     403            {object} api.ErrorResponse       "Forbidden"
// @failure     500            {object} api.ErrorResponse       "Internal Server Error"
// @security    ApiKeyAuth
// @router      /write/ [post]
func writeMetrics(rw http.ResponseWriter, r *http.Request) {
	rw.Header().Add("Content-Type", "application/json")

	// Extract the "cluster" query parameter without allocating a url.Values map.
	cluster := queryParam(r.URL.RawQuery, "cluster")

	// Stream directly from the request body instead of copying it into a
	// temporary buffer via io.ReadAll. The line-protocol decoder supports
	// io.Reader natively, so this avoids the largest heap allocation.
	ms := metricstore.GetMemoryStore()
	dec := lineprotocol.NewDecoder(r.Body)
	if err := metricstore.DecodeLine(dec, ms, cluster); err != nil {
		cclog.Errorf("/api/write error: %s", err.Error())
		handleError(err, http.StatusBadRequest, rw)
		return
	}
	rw.WriteHeader(http.StatusOK)
}

// queryParam extracts a single query-parameter value from a raw query string
// without allocating a url.Values map. Returns "" if the key is not present.
func queryParam(raw, key string) string {
	for raw != "" {
		var kv string
		kv, raw, _ = strings.Cut(raw, "&")
		k, v, _ := strings.Cut(kv, "=")
		if k == key {
			return v
		}
	}
	return ""
}

// handleDebug godoc
// @summary Debug endpoint
// @tags debug
// @description This endpoint allows the users to print the content of
// nodes/clusters/metrics to review the state of the data.
// @produce     json
// @param       selector        query    string            false "Selector"
// @success     200            {string} string  "Debug dump"
// @failure     400            {object} api.ErrorResponse       "Bad Request"
// @failure     401            {object} api.ErrorResponse       "Unauthorized"
// @failure     403            {object} api.ErrorResponse       "Forbidden"
// @failure     500            {object} api.ErrorResponse       "Internal Server Error"
// @security    ApiKeyAuth
// @router      /debug/ [post]
func debugMetrics(rw http.ResponseWriter, r *http.Request) {
	raw := r.URL.Query().Get("selector")
	rw.Header().Add("Content-Type", "application/json")
	selector := []string{}
	if len(raw) != 0 {
		selector = strings.Split(raw, ":")
	}

	ms := metricstore.GetMemoryStore()
	if err := ms.DebugDump(bufio.NewWriter(rw), selector); err != nil {
		handleError(err, http.StatusBadRequest, rw)
		return
	}
}

type AggregatedNodeQueryRequest struct {
	Cluster    string   `json:"cluster"`
	Nodes      []string `json:"nodes"`
	Metrics    []string `json:"metrics"`
	Scopes     []string `json:"scopes,omitempty"`
	From       int64    `json:"from"`
	To         int64    `json:"to"`
	Resolution int      `json:"resolution,omitempty"`
}

type AggregatedNodeQueryResponse struct {
	Nodes          []string                                 `json:"nodes"`
	Data           map[string]schema.JobData                `json:"data"`
	Backends       []metricdispatch.SubClusterSuccessDetail `json:"backends,omitempty"`
	MissingNodes   []string                                 `json:"missingNodes,omitempty"`
	MissingMetrics []metricdispatch.MissingMetricDetail     `json:"missingMetrics,omitempty"`
	Errors         []metricdispatch.SubClusterErrorDetail   `json:"errors,omitempty"`
}

func aggregatedNodeQuery(rw http.ResponseWriter, r *http.Request) {
	rw.Header().Add("Content-Type", "application/json")

	var req AggregatedNodeQueryRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		handleError(fmt.Errorf("invalid request body: %w", err), http.StatusBadRequest, rw)
		return
	}

	if req.Cluster == "" {
		handleError(errors.New("'cluster' is required"), http.StatusBadRequest, rw)
		return
	}
	if len(req.Nodes) == 0 {
		handleError(errors.New("'nodes' is required and must not be empty"), http.StatusBadRequest, rw)
		return
	}
	if len(req.Metrics) == 0 {
		handleError(errors.New("'metrics' is required and must not be empty"), http.StatusBadRequest, rw)
		return
	}
	if req.From == 0 || req.To == 0 {
		handleError(errors.New("'from' and 'to' are required"), http.StatusBadRequest, rw)
		return
	}

	scopes := make([]schema.MetricScope, 0, len(req.Scopes))
	for _, s := range req.Scopes {
		switch schema.MetricScope(s) {
		case schema.MetricScopeNode, schema.MetricScopeSocket, schema.MetricScopeCore,
			schema.MetricScopeHWThread, schema.MetricScopeMemoryDomain, schema.MetricScopeAccelerator:
			scopes = append(scopes, schema.MetricScope(s))
		default:
			handleError(fmt.Errorf("invalid scope '%s': must be one of node, socket, core, hwthread, memorydomain, accelerator", s), http.StatusBadRequest, rw)
			return
		}
	}
	if len(scopes) == 0 {
		scopes = []schema.MetricScope{schema.MetricScopeNode}
	}

	data, uniqueNodes, aggErr := metricdispatch.LoadAggregatedNodeData(
		req.Cluster,
		req.Nodes,
		req.Metrics,
		scopes,
		req.Resolution,
		time.Unix(req.From, 0),
		time.Unix(req.To, 0),
		r.Context(),
	)

	resp := AggregatedNodeQueryResponse{
		Nodes: uniqueNodes,
		Data:  data,
	}
	if data == nil {
		resp.Data = make(map[string]schema.JobData)
	}

	if aggErr != nil {
		resp.Backends = aggErr.Successes
		resp.Errors = aggErr.Errors

		hasData := make(map[string]bool, len(data))
		for host := range data {
			hasData[host] = true
		}

		missingNodes := make([]string, 0)
		for _, host := range uniqueNodes {
			if !hasData[host] {
				missingNodes = append(missingNodes, host)
			}
		}
		if len(missingNodes) > 0 {
			resp.MissingNodes = missingNodes
		}

		hasMissingMetrics := false
		resp.MissingMetrics = make([]metricdispatch.MissingMetricDetail, 0)

		for _, host := range uniqueNodes {
			hostData, ok := data[host]
			if !ok {
				for _, metric := range req.Metrics {
					for _, scope := range scopes {
						resp.MissingMetrics = append(resp.MissingMetrics, metricdispatch.MissingMetricDetail{
							Node:   host,
							Metric: metric,
							Scope:  scope,
						})
						hasMissingMetrics = true
					}
				}
				continue
			}

			for _, metric := range req.Metrics {
				metricData, ok := hostData[metric]
				if !ok {
					for _, scope := range scopes {
						resp.MissingMetrics = append(resp.MissingMetrics, metricdispatch.MissingMetricDetail{
							Node:   host,
							Metric: metric,
							Scope:  scope,
						})
						hasMissingMetrics = true
					}
					continue
				}

				for _, scope := range scopes {
					if _, ok := metricData[scope]; !ok {
						resp.MissingMetrics = append(resp.MissingMetrics, metricdispatch.MissingMetricDetail{
							Node:   host,
							Metric: metric,
							Scope:  scope,
						})
						hasMissingMetrics = true
					}
				}
			}
		}

		if !hasMissingMetrics {
			resp.MissingMetrics = nil
		}

		if aggErr.HasErrors() || hasMissingMetrics {
			rw.WriteHeader(http.StatusServiceUnavailable)
		} else {
			rw.WriteHeader(http.StatusOK)
		}
	} else {
		rw.WriteHeader(http.StatusOK)
	}

	if err := json.NewEncoder(rw).Encode(resp); err != nil {
		cclog.Errorf("aggregatedNodeQuery: failed to encode response: %v", err)
	}
}
