// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package amqp_test

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-playground/validator/v10"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-tram/tram/internal/adapters/broker"
	amqpdriver "github.com/go-tram/tram/internal/adapters/broker/amqp"
	"github.com/go-tram/tram/internal/adapters/broker/brokertest"
	"github.com/go-tram/tram/internal/testutil/amqptest"
	"github.com/go-tram/tram/internal/testutil/tcpproxy"
)

const unreachableURL = "amqp://127.0.0.1:1"

func newDriver() *amqpdriver.Driver {
	return amqpdriver.New(validator.New(validator.WithRequiredStructEnabled()))
}

func TestConformance(t *testing.T) {
	t.Parallel()
	b := amqptest.Start(t)

	var n atomic.Int64
	brokertest.Run(t, brokertest.Harness{
		Driver: newDriver(),
		Setup: func(t *testing.T) brokertest.Setup {
			t.Helper()
			// Queues come from outside TRAM.
			address := fmt.Sprintf("conformance.%d", n.Add(1))
			b.CreateQueue(t, address)
			return brokertest.Setup{
				Destination: address,
				Publisher:   map[string]any{"url": b.URL, "max_message_bytes": float64(64 << 10)},
				Subscriber:  map[string]any{"url": b.URL, "address": address},
			}
		},
		InvalidDestinations: []string{"", "a b", "a\tb", "a\nb"},
	})
}

func TestConformanceAnonymousRelay(t *testing.T) {
	t.Parallel()
	b := amqptest.Start(t)

	var n atomic.Int64
	brokertest.Run(t, brokertest.Harness{
		Driver: newDriver(),
		Setup: func(t *testing.T) brokertest.Setup {
			t.Helper()
			address := fmt.Sprintf("relay.%d", n.Add(1))
			b.CreateQueue(t, address)
			return brokertest.Setup{
				Destination: address,
				Publisher: map[string]any{
					"url":               b.URL,
					"max_message_bytes": float64(64 << 10),
					"anonymous_relay":   true,
				},
				Subscriber: map[string]any{"url": b.URL, "address": address},
			}
		},
		InvalidDestinations: []string{"", "a b", "a\tb", "a\nb"},
	})
}

func TestAnonymousRelayRoutesToMultipleDestinations(t *testing.T) {
	t.Parallel()
	b := amqptest.Start(t)

	addresses := []string{"relay.multi.a", "relay.multi.b", "relay.multi.c"}
	for _, addr := range addresses {
		b.CreateQueue(t, addr)
	}

	d := newDriver()
	discard := slog.New(slog.DiscardHandler)
	pub, err := d.NewPublisher(
		map[string]any{"url": b.URL, "anonymous_relay": true},
		broker.PublisherConfig{Name: "relay-multi", MaxPending: 16},
		discard,
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = pub.Close() })

	subs := make(map[string]broker.Subscriber, len(addresses))
	for _, addr := range addresses {
		sub, subErr := d.NewSubscriber(
			map[string]any{"url": b.URL, "address": addr},
			broker.SubscriberConfig{Name: "sub-" + addr, Capacity: 1},
			discard,
		)
		require.NoError(t, subErr)
		require.NoError(t, sub.Open(t.Context()))
		t.Cleanup(func() { _ = sub.Close() })
		subs[addr] = sub
	}

	type result struct {
		ack broker.Ack
		err error
	}
	const messagesPerAddress = 8
	totalMessages := len(addresses) * messagesPerAddress
	results := make(chan result, totalMessages)
	wantMessages := make(map[string]map[string]struct{}, len(addresses))
	var publishers sync.WaitGroup
	for _, addr := range addresses {
		wantMessages[addr] = make(map[string]struct{}, messagesPerAddress)
		for i := range messagesPerAddress {
			wantMessages[addr][fmt.Sprintf("for-%s-%d", addr, i)] = struct{}{}
			publishers.Go(func() {
				body := fmt.Sprintf("for-%s-%d", addr, i)
				ack, publishErr := pub.Publish(t.Context(), broker.Message{Destination: addr, Body: []byte(body)})
				results <- result{ack: ack, err: publishErr}
			})
		}
	}
	publishers.Wait()
	close(results)
	acks := make([]broker.Ack, 0, totalMessages)
	for result := range results {
		require.NoError(t, result.err)
		acks = append(acks, result.ack)
	}
	for _, ack := range acks {
		require.NoError(t, ack.Wait(t.Context()))
	}

	for _, addr := range addresses {
		for range messagesPerAddress {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			delivery, nextErr := subs[addr].Next(ctx)
			cancel()
			require.NoError(t, nextErr)
			body := string(delivery.Body())
			assert.Contains(t, wantMessages[addr], body)
			delete(wantMessages[addr], body)
			require.NoError(t, delivery.Ack())
		}
		assert.Empty(t, wantMessages[addr])
	}
}

func TestAnonymousRelayStress(t *testing.T) {
	t.Parallel()
	if testing.Short() {
		t.Skip("skipping AMQP stress test in short mode")
	}

	b := amqptest.Start(t)
	const (
		address        = "relay.stress"
		messageCount   = 512
		maxPending     = 64
		receiveTimeout = 30 * time.Second
	)
	b.CreateQueue(t, address)

	d := newDriver()
	discard := slog.New(slog.DiscardHandler)
	pub, err := d.NewPublisher(
		map[string]any{"url": b.URL, "anonymous_relay": true},
		broker.PublisherConfig{Name: "relay-stress", MaxPending: maxPending},
		discard,
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = pub.Close() })

	sub, err := d.NewSubscriber(
		map[string]any{"url": b.URL, "address": address},
		broker.SubscriberConfig{Name: "relay-stress-sub", Capacity: maxPending},
		discard,
	)
	require.NoError(t, err)
	require.NoError(t, sub.Open(t.Context()))
	t.Cleanup(func() { _ = sub.Close() })

	type result struct {
		ack broker.Ack
		err error
	}
	results := make(chan result, messageCount)
	wantMessages := make(map[string]struct{}, messageCount)
	var publishers sync.WaitGroup
	for i := range messageCount {
		body := fmt.Sprintf("stress-%d", i)
		wantMessages[body] = struct{}{}
		publishers.Go(func() {
			ack, publishErr := pub.Publish(t.Context(), broker.Message{Destination: address, Body: []byte(body)})
			results <- result{ack: ack, err: publishErr}
		})
	}
	publishers.Wait()
	close(results)
	acks := make([]broker.Ack, 0, messageCount)
	for result := range results {
		require.NoError(t, result.err)
		acks = append(acks, result.ack)
	}
	for _, ack := range acks {
		require.NoError(t, ack.Wait(t.Context()))
	}

	ctx, cancel := context.WithTimeout(t.Context(), receiveTimeout)
	defer cancel()
	for range messageCount {
		delivery, nextErr := sub.Next(ctx)
		require.NoError(t, nextErr)
		body := string(delivery.Body())
		assert.Contains(t, wantMessages, body)
		delete(wantMessages, body)
		require.NoError(t, delivery.Ack())
	}
	assert.Empty(t, wantMessages)
}

func TestOptionsAreValidated(t *testing.T) {
	t.Parallel()

	d := newDriver()
	discard := slog.New(slog.DiscardHandler)
	tests := []struct {
		name string
		run  func() error
	}{
		{"publisher without url", func() error {
			_, err := d.NewPublisher(map[string]any{}, broker.PublisherConfig{Name: "p", MaxPending: 1}, discard)
			return err
		}},
		{"publisher with a username but no password", func() error {
			_, err := d.NewPublisher(map[string]any{"url": unreachableURL, "username": "u"},
				broker.PublisherConfig{Name: "p", MaxPending: 1}, discard)
			return err
		}},
		{"publisher with an unknown field", func() error {
			_, err := d.NewPublisher(map[string]any{"url": unreachableURL, "address": "a"},
				broker.PublisherConfig{Name: "p", MaxPending: 1}, discard)
			return err
		}},
		{"publisher with non-bool anonymous_relay", func() error {
			_, err := d.NewPublisher(map[string]any{"url": unreachableURL, "anonymous_relay": "yes"},
				broker.PublisherConfig{Name: "p", MaxPending: 1}, discard)
			return err
		}},
		{"subscriber without address", func() error {
			_, err := d.NewSubscriber(map[string]any{"url": unreachableURL},
				broker.SubscriberConfig{Name: "s", Capacity: 1}, discard)
			return err
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.ErrorContains(t, tt.run(), "amqp options")
		})
	}
}

// go-amqp does not reconnect by itself; the driver does. A publisher and a
// subscriber work again after the broker was unreachable.
func TestReconnectsAfterAnOutage(t *testing.T) {
	t.Parallel()

	modes := []struct {
		name           string
		anonymousRelay bool
	}{
		{"per-address", false},
		{"anonymous-relay", true},
	}

	b := amqptest.Start(t)
	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			queue := "outage." + mode.name
			b.CreateQueue(t, queue)
			p := tcpproxy.New(t, strings.TrimPrefix(b.URL, "amqp://"))
			url := "amqp://" + p.Addr()
			discard := slog.New(slog.DiscardHandler)
			d := newDriver()

			pub, err := d.NewPublisher(
				map[string]any{"url": url, "anonymous_relay": mode.anonymousRelay},
				broker.PublisherConfig{Name: "p-" + mode.name, MaxPending: 4},
				discard,
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = pub.Close() })
			sub, err := d.NewSubscriber(map[string]any{"url": url, "address": queue},
				broker.SubscriberConfig{Name: "s-" + mode.name, Capacity: 1}, discard)
			require.NoError(t, err)
			t.Cleanup(func() { _ = sub.Close() })
			require.NoError(t, sub.Open(t.Context()))

			publish := func(body string) error {
				ack, publishErr := pub.Publish(t.Context(), broker.Message{Destination: queue, Body: []byte(body)})
				if publishErr != nil {
					return publishErr
				}
				return ack.Wait(t.Context())
			}
			receive := func() string {
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()
				delivery, nextErr := sub.Next(ctx)
				require.NoError(t, nextErr)
				require.NoError(t, delivery.Ack())
				return string(delivery.Body())
			}

			require.NoError(t, publish("before"))
			assert.Equal(t, "before", receive())

			p.Cut()
			require.Eventually(t, func() bool { return publish("lost") != nil }, 10*time.Second, 50*time.Millisecond,
				"publishing fails while the broker is unreachable")

			p.Restore()
			require.Eventually(t, func() bool { return publish("after") == nil }, 20*time.Second, 100*time.Millisecond,
				"the publisher connects again")
			// Delivery is at least once: the ack of "before" may not have reached the
			// broker before the cut, and "lost" may have been stored although its
			// publish failed, so both can arrive again before "after".
			for body := receive(); body != "after"; body = receive() {
				require.Contains(t, []string{"before", "lost"}, body, "the subscriber connects again")
			}
		})
	}
}
