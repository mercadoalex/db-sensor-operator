/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package neutral

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	events "github.com/mercadoalex/titanops/shared/titanops-events"

	"github.com/mercadoalex/db-sensor-operator/internal/sink"
)

// DefaultQueueSize is the number of events that wait for the emitter.
const DefaultQueueSize = 64

type sensorKey struct{}

// WithSensor returns a context that carries the sensor identity to Sink.Alert. The identity
// travels in the context so the sink.Alert struct, and the webhook JSON built from it,
// stay unchanged.
func WithSensor(ctx context.Context, namespace, name string) context.Context {
	return context.WithValue(ctx, sensorKey{}, SensorID{Namespace: namespace, Name: name})
}

// Stats are the counters of a Sink. They only grow.
type Stats struct {
	Queued    uint64 // events handed to the emitter queue
	Sent      uint64 // events the emitter accepted
	Refused   uint64 // alerts dropped because they could not be mapped or failed the gate
	Overflow  uint64 // events dropped because the queue was full
	SendError uint64 // emitter errors
}

// Sink implements sink.Sink. Alert maps the alert to a neutral event and queues it for the
// emitter; it never blocks and never returns an error, so the reconcile is not affected.
// Push is a no-op.
type Sink struct {
	mapper  Mapper
	emitter Emitter
	log     logr.Logger
	queue   chan events.Event
	done    chan struct{}
	once    sync.Once
	mu      sync.RWMutex // held for reading across the closed check and the send, for writing by Close
	closed  bool

	queued, sent, refused, overflow, sendErr atomic.Uint64
}

var _ sink.Sink = (*Sink)(nil)

// NewSink starts the worker and returns the sink. Call Close to stop it.
func NewSink(m Mapper, em Emitter, log logr.Logger, queueSize int) *Sink {
	if queueSize <= 0 {
		queueSize = DefaultQueueSize
	}
	s := &Sink{
		mapper:  m,
		emitter: em,
		log:     log,
		queue:   make(chan events.Event, queueSize),
		done:    make(chan struct{}),
	}
	go s.run()
	return s
}

func (s *Sink) run() {
	defer close(s.done)
	for e := range s.queue {
		ctx, cancel := context.WithTimeout(context.Background(), HTTPTimeout)
		err := s.emitter.Emit(ctx, e)
		cancel()
		if err != nil {
			s.sendErr.Add(1)
			// The error text carries no payload and no token (see HTTPEmitter).
			s.log.Info("Could not emit neutral event", "type", e.Type, "error", err.Error())
			continue
		}
		s.sent.Add(1)
	}
}

// Push is a no-op: the neutral event carries alerts, not metric samples.
func (s *Sink) Push(context.Context, sink.Metric) error { return nil }

// Alert maps and queues the alert. It always returns nil.
func (s *Sink) Alert(ctx context.Context, a sink.Alert) error {
	id, _ := ctx.Value(sensorKey{}).(SensorID)
	e, err := s.mapper.AlertFired(a, id)
	if err != nil {
		s.refused.Add(1)
		if re, ok := errors.AsType[*RefusedError](err); ok {
			// Only the field and code of each violation are logged, never a value.
			for _, v := range re.Violations {
				s.log.Info("Dropped alert event", "field", v.Field, "code", v.Code)
			}
		} else {
			s.log.Info("Dropped alert event", "reason", err.Error())
		}
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil
	}
	select {
	case s.queue <- e:
		s.queued.Add(1)
	default:
		s.overflow.Add(1)
		s.log.Info("Dropped alert event, queue is full")
	}
	return nil
}

// Stats returns a snapshot of the counters.
func (s *Sink) Stats() Stats {
	return Stats{
		Queued: s.queued.Load(), Sent: s.sent.Load(), Refused: s.refused.Load(),
		Overflow: s.overflow.Load(), SendError: s.sendErr.Load(),
	}
}

// Close stops accepting events, drains the queue (bounded by wait) and stops the worker.
func (s *Sink) Close(wait time.Duration) {
	s.once.Do(func() {
		s.mu.Lock()
		s.closed = true
		close(s.queue)
		s.mu.Unlock()
	})
	select {
	case <-s.done:
	case <-time.After(wait):
	}
}
