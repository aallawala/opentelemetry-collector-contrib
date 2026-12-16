// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package opensearchexporter

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.opentelemetry.io/collector/exporter/exportertest"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/opensearchexporter/internal/metadata"
)

// Exercise exporterhelper's retry path, not just error classification: a flush
// failure must not narrow the retry to the first consumererror in an error tree.
func TestTransportRecoveryPreservesWholeRequest(t *testing.T) {
	for _, signal := range []string{"logs", "traces", "metrics"} {
		for _, failure := range []string{"disconnect", "timeout"} {
			t.Run(signal+"/"+failure, func(t *testing.T) {
				var mu sync.Mutex
				attempts := 0
				accepted := make(map[string]bool)
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path != "/_bulk" {
						http.Error(w, "unexpected path", http.StatusNotFound)
						return
					}
					scanner := bufio.NewScanner(r.Body)
					var documents []map[string]any
					var actions []string
					for scanner.Scan() {
						var action map[string]any
						if err := json.Unmarshal(scanner.Bytes(), &action); err != nil {
							http.Error(w, err.Error(), http.StatusInternalServerError)
							return
						}
						if !scanner.Scan() {
							http.Error(w, "missing bulk document", http.StatusInternalServerError)
							return
						}
						var doc map[string]any
						if err := json.Unmarshal(scanner.Bytes(), &doc); err != nil {
							http.Error(w, err.Error(), http.StatusInternalServerError)
							return
						}
						documents = append(documents, doc)
						for key := range action {
							actions = append(actions, key)
						}
					}
					if err := scanner.Err(); err != nil {
						http.Error(w, err.Error(), http.StatusInternalServerError)
						return
					}
					mu.Lock()
					attempts++
					first := attempts == 1
					mu.Unlock()
					if first {
						if failure == "disconnect" {
							connection, _, err := w.(http.Hijacker).Hijack()
							if err == nil {
								_ = connection.Close()
							}
						} else {
							<-r.Context().Done()
						}
						return
					}
					items := make([]map[string]any, 0, len(documents))
					mu.Lock()
					for i, doc := range documents {
						attrs, ok := doc["attributes"].(map[string]any)
						if ok {
							if marker, ok := attrs["record.id"].(string); ok {
								accepted[marker] = true
							}
						}
						items = append(items, map[string]any{actions[i]: map[string]any{"status": 201}})
					}
					mu.Unlock()
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(map[string]any{"errors": false, "items": items})
				}))
				defer server.Close()
				cfg := newDefaultConfig().(*Config)
				cfg.ClientConfig.Endpoint = server.URL
				cfg.TimeoutSettings.Timeout = 100 * time.Millisecond
				cfg.BackOffConfig.InitialInterval = time.Millisecond
				cfg.BackOffConfig.MaxInterval = 10 * time.Millisecond
				cfg.BackOffConfig.MaxElapsedTime = 3 * time.Second
				queue := exporterhelper.NewDefaultQueueConfig()
				queue.WaitForResult = true
				queue.NumConsumers = 1
				queue.Batch = configoptional.None[exporterhelper.BatchConfig]()
				cfg.QueueConfig = configoptional.Some(queue)
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				factory := NewFactory()
				settings := exportertest.NewNopSettings(metadata.Type)
				var lifecycle component.Component
				var send func(context.Context) error
				switch signal {
				case "logs":
					data := plog.NewLogs()
					records := data.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords()
					for i := range 5 {
						record := records.AppendEmpty()
						record.Body().SetStr("message")
						record.Attributes().PutStr("record.id", fmt.Sprint(i))
					}
					exp, err := factory.CreateLogs(ctx, settings, cfg)
					require.NoError(t, err)
					lifecycle = exp
					send = func(ctx context.Context) error { return exp.ConsumeLogs(ctx, data) }
				case "traces":
					data := ptrace.NewTraces()
					spans := data.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans()
					for i := range 5 {
						span := spans.AppendEmpty()
						span.SetName("operation")
						span.Attributes().PutStr("record.id", fmt.Sprint(i))
					}
					exp, err := factory.CreateTraces(ctx, settings, cfg)
					require.NoError(t, err)
					lifecycle = exp
					send = func(ctx context.Context) error { return exp.ConsumeTraces(ctx, data) }
				case "metrics":
					data := pmetric.NewMetrics()
					metric := data.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
					metric.SetName("measurement")
					points := metric.SetEmptyGauge().DataPoints()
					for i := range 5 {
						point := points.AppendEmpty()
						point.SetIntValue(int64(i))
						point.Attributes().PutStr("record.id", fmt.Sprint(i))
					}
					exp, err := factory.CreateMetrics(ctx, settings, cfg)
					require.NoError(t, err)
					lifecycle = exp
					send = func(ctx context.Context) error { return exp.ConsumeMetrics(ctx, data) }
				}
				require.NoError(t, lifecycle.Start(ctx, componenttest.NewNopHost()))
				t.Cleanup(func() {
					shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
					defer cancel()
					require.NoError(t, lifecycle.Shutdown(shutdownCtx))
				})
				err := send(ctx)
				mu.Lock()
				defer mu.Unlock()
				require.NoError(t, err, "a failed transport followed by successful indexing must recover the whole request")
				require.GreaterOrEqual(t, attempts, 2)
				require.Equal(t, map[string]bool{"0": true, "1": true, "2": true, "3": true, "4": true}, accepted, "every marker must reach the destination, not just the first refused item")
			})
		}
	}
}
