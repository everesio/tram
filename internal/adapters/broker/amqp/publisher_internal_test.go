// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package amqp

import (
	"log/slog"
	"testing"

	amqpclient "github.com/Azure/go-amqp"
	"github.com/stretchr/testify/assert"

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
