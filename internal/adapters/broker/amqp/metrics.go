// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package amqp

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/go-tram/tram/internal/metrics"
)

const amqpMetricsMeterName = "github.com/go-tram/tram/internal/adapters/broker/amqp"

func ackDurationBucketBoundaries() []float64 {
	return []float64{
		0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1,
		0.25, 0.5, 1, 2.5, 5, 10, 15, 30, 60,
	}
}

type ackMetrics struct {
	duration metric.Float64Histogram
	line     string
	node     string
}

func newAckMetrics(provider metric.MeterProvider, line, node string) *ackMetrics {
	if provider == nil || line == "" || node == "" {
		return nil
	}

	duration, err := provider.Meter(amqpMetricsMeterName).Float64Histogram(
		metrics.Name("sink", "broker", "amqp", "ack", "duration"),
		metric.WithUnit("s"),
		metric.WithDescription("Time from scheduling an AMQP send until its acknowledgement wait completes"),
		metric.WithExplicitBucketBoundaries(ackDurationBucketBoundaries()...),
	)
	if err != nil {
		return nil
	}
	return &ackMetrics{duration: duration, line: line, node: node}
}

func (m *ackMetrics) record(ctx context.Context, start time.Time, err error) {
	if m == nil {
		return
	}
	attrs := []attribute.KeyValue{
		attribute.String(metrics.LabelLine, m.line),
		attribute.String(metrics.LabelNode, m.node),
		attribute.String(metrics.LabelKind, metrics.KindSink),
		attribute.String(metrics.LabelOutcome, ackOutcome(err)),
	}
	m.duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(attrs...))
}

func ackOutcome(err error) string {
	switch {
	case err == nil:
		return "success"
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return "cancelled"
	default:
		return "error"
	}
}
