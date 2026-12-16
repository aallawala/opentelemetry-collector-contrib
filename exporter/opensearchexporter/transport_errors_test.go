// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package opensearchexporter

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"

	"github.com/opensearch-project/opensearch-go/v4/opensearchapi"
	"github.com/opensearch-project/opensearch-go/v4/opensearchutil"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

type transportErrorIndexer interface {
	onIndexerError(context.Context, error)
	appendPermanentError(error)
	joinedError() error
}

func transportErrorIndexers() map[string]func() (transportErrorIndexer, func()) {
	return map[string]func() (transportErrorIndexer, func()){
		"logs": func() (transportErrorIndexer, func()) {
			indexer := &logBulkIndexer{}
			return indexer, func() { indexer.processItemFailure(opensearchapi.BulkRespItem{Status: 429}, nil, plog.NewLogs()) }
		},
		"traces": func() (transportErrorIndexer, func()) {
			indexer := &traceBulkIndexer{}
			return indexer, func() { indexer.processItemFailure(opensearchapi.BulkRespItem{Status: 429}, nil, ptrace.NewTraces()) }
		},
		"metrics": func() (transportErrorIndexer, func()) {
			indexer := &metricBulkIndexer{}
			return indexer, func() { indexer.processItemFailure(opensearchapi.BulkRespItem{Status: 429}, nil, pmetric.NewMetrics()) }
		},
	}
}

// A request can flush more than once: item outcomes from one flush must not
// narrow or suppress a later ambiguous request-level failure.
func TestTransportFailureOverridesPartialAndPermanentItems(t *testing.T) {
	for signal, newIndexer := range transportErrorIndexers() {
		for _, requestErrorFirst := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/requestErrorFirst=%t", signal, requestErrorFirst), func(t *testing.T) {
				indexer, partial := newIndexer()
				requestError := func() { indexer.onIndexerError(t.Context(), fmt.Errorf("flush: %w", io.EOF)) }
				if requestErrorFirst {
					requestError()
				}
				partial()
				indexer.appendPermanentError(errors.New("invalid document"))
				if !requestErrorFirst {
					requestError()
				}
				err := indexer.joinedError()
				require.ErrorContains(t, err, "EOF")
				require.False(t, consumererror.IsPermanent(err))
				var logs consumererror.Logs
				var traces consumererror.Traces
				var metrics consumererror.Metrics
				require.NotErrorAs(t, err, &logs, "retry must not narrow to a partial log payload")
				require.NotErrorAs(t, err, &traces, "retry must not narrow to a partial trace payload")
				require.NotErrorAs(t, err, &metrics, "retry must not narrow to a partial metric payload")
			})
		}
	}
}

func TestTransportErrorCallbacksConcurrent(t *testing.T) {
	for signal, newIndexer := range transportErrorIndexers() {
		t.Run(signal, func(t *testing.T) {
			indexer, partial := newIndexer()
			var workers sync.WaitGroup
			for range 32 {
				workers.Go(func() { partial() })
				workers.Go(func() { indexer.onIndexerError(t.Context(), io.EOF) })
				workers.Go(func() { indexer.appendPermanentError(errors.New("invalid document")) })
				workers.Go(func() { _ = indexer.joinedError() })
			}
			workers.Wait()
			require.False(t, consumererror.IsPermanent(indexer.joinedError()))
		})
	}
}

// Exercise the actual processItem/close call sites, since a per-item wrapper
// here would narrow a request after an earlier flush reported partial failure.
func TestCanceledBulkOperationsRequireWholeRequest(t *testing.T) {
	for signal, newIndexer := range transportErrorIndexers() {
		for _, operation := range []string{"add", "close"} {
			t.Run(signal+"/"+operation, func(t *testing.T) {
				indexer, partial := newIndexer()
				partial()
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				resource, scope := pcommon.NewResource(), pcommon.NewInstrumentationScope()
				switch idx := indexer.(type) {
				case *logBulkIndexer:
					idx.bulkIndexer = canceledBulkIndexer{}
					idx.model = &encodeModel{sso: true}
					if operation == "close" {
						idx.close(ctx)
					} else {
						idx.processItem(ctx, "test", resource, "", scope, "", plog.NewLogRecord())
					}
				case *traceBulkIndexer:
					idx.bulkIndexer = canceledBulkIndexer{}
					idx.model = &encodeModel{sso: true}
					if operation == "close" {
						idx.close(ctx)
					} else {
						idx.processItem(ctx, "test", resource, "", scope, "", ptrace.NewSpan())
					}
				case *metricBulkIndexer:
					idx.bulkIndexer = canceledBulkIndexer{}
					idx.model = &encodeModel{sso: true}
					metric := pmetric.NewMetric()
					metric.SetName("measurement")
					point := metric.SetEmptyGauge().DataPoints().AppendEmpty()
					point.SetIntValue(1)
					if operation == "close" {
						idx.close(ctx)
					} else {
						idx.processItem(ctx, "test", resource, "", scope, "", metric, point)
					}
				}
				err := indexer.joinedError()
				require.ErrorContains(t, err, context.Canceled.Error())
				require.False(t, consumererror.IsPermanent(err))
				var logs consumererror.Logs
				var traces consumererror.Traces
				var metrics consumererror.Metrics
				require.NotErrorAs(t, err, &logs)
				require.NotErrorAs(t, err, &traces)
				require.NotErrorAs(t, err, &metrics)
			})
		}
	}
}

type canceledBulkIndexer struct{}

func (canceledBulkIndexer) Add(ctx context.Context, _ opensearchutil.BulkIndexerItem) error {
	return ctx.Err()
}
func (canceledBulkIndexer) Close(ctx context.Context) error { return ctx.Err() }
func (canceledBulkIndexer) Stats() opensearchutil.BulkIndexerStats {
	return opensearchutil.BulkIndexerStats{}
}

func TestTransportEOFClassification(t *testing.T) {
	require.True(t, isRetryableError(io.EOF))
	require.True(t, isRetryableError(fmt.Errorf("flush: %w", io.ErrUnexpectedEOF)))
	require.False(t, isRetryableError(errors.New("json: unsupported value")))
}
