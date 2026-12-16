// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package amqp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/Azure/go-amqp"
	"go.opentelemetry.io/otel"

	"github.com/go-tram/tram/internal/adapters/broker"
)

const (
	// Each sender serializes transfer-frame construction for concurrent sends.
	// A small pool lets anonymous relay traffic use several senders.
	defaultAnonymousSenderPoolSize = 16
	// How long the broker may take to settle a message. Like the publish
	// timeout of the NATS driver.
	sendTimeout = 10 * time.Second
	// How long Close waits for messages in flight.
	closeTimeout = 10 * time.Second
)

// publisher sends each message on the sender link of its address, or on one
// anonymous relay link when anonymousRelay is set. A send waits for the
// broker's disposition, so the window runs sends concurrently: up to
// MaxPending at once, and Publish waits for a free slot.
type publisher struct {
	session        *session
	maxBytes       int
	anonymousRelay bool
	maxSenders     int
	slots          chan struct{}
	wg             sync.WaitGroup
	ackMetrics     *ackMetrics

	mu      sync.Mutex
	senders map[string]*senderPool
}

// sender is a link of one session generation.
type sender struct {
	link       *amqp.Sender
	generation int
}

type senderPool struct {
	links      []sender
	generation int
	next       int
}

func (p *senderPool) nextSender() sender {
	s := p.links[p.next]
	p.next = (p.next + 1) % len(p.links)
	return s
}

func newPublisher(spec *PublisherSpec, cfg broker.PublisherConfig, logger *slog.Logger) *publisher {
	maxSenders := 1
	if spec.AnonymousRelay {
		maxSenders = max(1, min(cfg.MaxPending, defaultAnonymousSenderPoolSize))
	}
	return &publisher{
		session:        newSession(spec.ConnectionSpec, cfg.Name, logger),
		maxBytes:       spec.MaxMessageBytes,
		anonymousRelay: spec.AnonymousRelay,
		maxSenders:     maxSenders,
		slots:          make(chan struct{}, cfg.MaxPending),
		senders:        map[string]*senderPool{},
		ackMetrics:     newAckMetrics(otel.GetMeterProvider(), cfg.Line, cfg.Node),
	}
}

// CheckDestination refuses only what no broker accepts: address formats
// differ between brokers, and the broker refuses the rest when the link is
// attached or the message is settled.
func (p *publisher) CheckDestination(address string) error {
	if address == "" {
		return fmt.Errorf("%w: empty address", broker.ErrInvalidDestination)
	}
	if strings.IndexFunc(address, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0 {
		return fmt.Errorf("%w: address %q contains whitespace", broker.ErrInvalidDestination, address)
	}
	return nil
}

func (p *publisher) MaxMessageSize() int {
	return p.maxBytes
}

func (p *publisher) Publish(ctx context.Context, m broker.Message) (broker.Ack, error) {
	if p.maxBytes > 0 && len(m.Body) > p.maxBytes {
		return nil, fmt.Errorf("%w: %d bytes to %s, the limit is %d", broker.ErrMessageTooLarge,
			len(m.Body), m.Destination, p.maxBytes)
	}
	select {
	case p.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	target := p.linkTarget(m.Destination)
	s, err := p.sender(ctx, target)
	if err != nil {
		<-p.slots
		return nil, err
	}
	if limit := s.link.MaxMessageSize(); limit > 0 && uint64(len(m.Body)) > limit {
		<-p.slots
		return nil, fmt.Errorf("%w: %d bytes to %s, the broker accepts %d", broker.ErrMessageTooLarge,
			len(m.Body), m.Destination, limit)
	}

	done := make(chan error, 1)
	started := time.Now()
	p.wg.Go(func() {
		defer func() { <-p.slots }()
		sendCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sendTimeout)
		defer cancel()
		sendErr := s.link.Send(sendCtx, p.message(m), nil)
		if sendErr != nil {
			p.drop(target, s, sendErr)
		}
		done <- sendErr
	})
	return ack{done: done, started: started, metrics: p.ackMetrics}, nil
}

// linkTarget returns the AMQP link target address: empty for the shared
// anonymous relay link, or destination when attaching one link per address.
func (p *publisher) linkTarget(destination string) string {
	if p.anonymousRelay {
		return ""
	}
	return destination
}

// message builds the AMQP message for m, setting the `to` property when
// publishing through an anonymous relay link.
func (p *publisher) message(m broker.Message) *amqp.Message {
	msg := amqp.NewMessage(m.Body)
	if p.anonymousRelay {
		dest := m.Destination
		msg.Properties = &amqp.MessageProperties{To: &dest}
	}
	return msg
}

// sender returns a sender link for target, attaching links up to the pool size
// for the current session. An empty target attaches anonymous relay links.
func (p *publisher) sender(ctx context.Context, target string) (sender, error) {
	sess, generation, err := p.session.get(ctx)
	if err != nil {
		return sender{}, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	pool := p.senders[target]
	if pool == nil || pool.generation != generation {
		pool = &senderPool{generation: generation}
		p.senders[target] = pool
	}
	if len(pool.links) >= p.maxSenders {
		return pool.nextSender(), nil
	}
	attachCtx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	link, err := sess.NewSender(attachCtx, target, nil)
	if err != nil {
		p.session.fail(generation, err)
		if len(pool.links) > 0 && !broken(err) {
			// A broker may limit links per session. Keep publishing through the
			// links already attached if it refuses to grow this pool.
			return pool.nextSender(), nil
		}
		if target == "" {
			return sender{}, fmt.Errorf("failed to attach anonymous relay sender: %w", err)
		}
		return sender{}, fmt.Errorf("failed to attach to address %s: %w", target, err)
	}
	s := sender{link: link, generation: generation}
	pool.links = append(pool.links, s)
	return s, nil
}

// drop forgets the link of target after a failed send, so the next message
// attaches a new one, and the session if the failure ended it.
func (p *publisher) drop(target string, s sender, err error) {
	p.session.fail(s.generation, err)
	var linkErr *amqp.LinkError
	if !errors.As(err, &linkErr) && !broken(err) {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	pool := p.senders[target]
	if pool == nil || pool.generation != s.generation {
		return
	}
	for i, current := range pool.links {
		if current.link == s.link {
			pool.links = append(pool.links[:i], pool.links[i+1:]...)
			if len(pool.links) == 0 {
				delete(p.senders, target)
			} else if pool.next >= len(pool.links) {
				pool.next = 0
			}
			return
		}
	}
}

func (p *publisher) Close() error {
	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(closeTimeout):
	}
	return p.session.close()
}

type ack struct {
	done    <-chan error
	started time.Time
	metrics *ackMetrics
}

func (a ack) Wait(ctx context.Context) error {
	var err error
	select {
	case err = <-a.done:
	case <-ctx.Done():
		err = ctx.Err()
	}
	a.metrics.record(ctx, a.started, err)
	return err
}
