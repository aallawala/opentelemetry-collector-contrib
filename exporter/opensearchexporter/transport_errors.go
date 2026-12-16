// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package opensearchexporter

import (
	"context"
	"errors"
	"io"
	"net"
)

// wholeRequestError intentionally hides nested consumererror payloads and
// permanent wrappers. An ambiguous flush or canceled Add/Close must retry the
// original request, even if another flush produced a partial item failure.
// exporterhelper otherwise extracts the first typed partial payload and can
// silently omit other records, or drops everything upon finding a permanent
// sibling. Error text is retained for diagnostics. Replaying can duplicate
// records accepted before the transport failure.
func wholeRequestError(err error) error {
	if err == nil {
		return nil
	}
	return errors.New(err.Error())
}

// isRetryableError reports whether err is a transient transport/flush failure
// (connection refused, timeout, DNS, EOF) that should be retried rather than dropped
// as permanent. Encoding failures, which never leave the process, are not
// transport errors and remain permanent.
//
// The net.Error check is deliberately broad. It also matches durable
// misconfigurations that arrive wrapped in *net.OpError or *url.Error, such as
// an untrusted certificate or a hostname that does not resolve, so those are
// retried until the retry sender gives up rather than dropped immediately. That
// is bounded by max_elapsed_time and is the safer default: misclassifying a
// transient failure as permanent loses data, whereas misclassifying a permanent
// one only costs retries.
//
// context.Canceled is included because a cancelled context reaches this path as
// a flush failure for data that was never accepted. Treating it as permanent
// would drop that batch on shutdown; treating it as retryable lets the retry
// sender return immediately on ctx.Done() and leave the data to the queue.
func isRetryableError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr)
}
