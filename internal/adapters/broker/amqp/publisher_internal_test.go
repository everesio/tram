// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package amqp

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	amqpclient "github.com/Azure/go-amqp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/go-tram/tram/internal/adapters/broker"
)

func TestSenderPoolRoundRobin(t *testing.T) {
	t.Parallel()

	first := &amqpclient.Sender{}
	second := &amqpclient.Sender{}
	pool := senderPool{links: []sender{{link: first}, {link: second}}}

	assert.Same(t, first, pool.nextSender().link)
	assert.Same(t, second, pool.nextSender().link)
	assert.Same(t, first, pool.nextSender().link)
}

func TestAckWaitRecordsDurationAndOutcome(t *testing.T) {
	t.Parallel()

	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })
	metrics := newAckMetrics(provider, "line-a", "sink-a")
	require.NotNil(t, metrics)

	sendErr := errors.New("send rejected")
	require.NoError(t, waitForAck(t, metrics, nil, false))
	require.ErrorIs(t, waitForAck(t, metrics, sendErr, false), sendErr)
	require.ErrorIs(t, waitForAck(t, metrics, nil, true), context.Canceled)

	var collected metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &collected))
	for _, scope := range collected.ScopeMetrics {
		for _, item := range scope.Metrics {
			if item.Name != "tram.sink.broker.amqp.ack.duration" {
				continue
			}
			histogram, ok := item.Data.(metricdata.Histogram[float64])
			require.True(t, ok)
			require.Len(t, histogram.DataPoints, 3)
			outcomes := map[string]bool{}
			for _, point := range histogram.DataPoints {
				require.Equal(t, uint64(1), point.Count)
				outcome, found := point.Attributes.Value("outcome")
				require.True(t, found)
				outcomes[outcome.AsString()] = true
				line, found := point.Attributes.Value("line")
				require.True(t, found)
				require.Equal(t, "line-a", line.AsString())
				node, found := point.Attributes.Value("node")
				require.True(t, found)
				require.Equal(t, "sink-a", node.AsString())
			}
			require.Equal(t, map[string]bool{"success": true, "error": true, "cancelled": true}, outcomes)
			return
		}
	}
	require.Fail(t, "AMQP acknowledgement duration histogram was not recorded")
}

func waitForAck(t *testing.T, metrics *ackMetrics, result error, cancelWait bool) error {
	t.Helper()
	done := make(chan error, 1)
	if !cancelWait {
		done <- result
	}
	ctx := t.Context()
	if cancelWait {
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		cancel()
	}
	return (ack{done: done, started: time.Now().Add(-time.Millisecond), metrics: metrics}).Wait(ctx)
}

func TestAnonymousRelaySenderPoolSize(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name           string
		anonymousRelay bool
		maxPending     int
		want           int
	}{
		{name: "non-relay uses one link", maxPending: 32, want: 1},
		{name: "bounded by max pending", anonymousRelay: true, maxPending: 4, want: 4},
		{name: "capped at default", anonymousRelay: true, maxPending: 32, want: defaultAnonymousSenderPoolSize},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			pub := newPublisher(
				&PublisherSpec{AnonymousRelay: tc.anonymousRelay},
				broker.PublisherConfig{Name: "test", MaxPending: tc.maxPending},
				slog.New(slog.DiscardHandler),
			)
			assert.Equal(t, tc.want, pub.maxSenders)
		})
	}
}
