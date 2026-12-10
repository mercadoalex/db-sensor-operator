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

package controller

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	events "github.com/mercadoalex/titanops/shared/titanops-events"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sensoriov1 "github.com/mercadoalex/db-sensor-operator/api/v1"
	"github.com/mercadoalex/db-sensor-operator/internal/health"
	"github.com/mercadoalex/db-sensor-operator/internal/neutral"
)

// recordingEmitter captures the events the neutral sink emits.
type recordingEmitter struct {
	mu  sync.Mutex
	evs []events.Event
	ch  chan struct{}
}

func (r *recordingEmitter) Emit(_ context.Context, e events.Event) error {
	r.mu.Lock()
	r.evs = append(r.evs, e)
	r.mu.Unlock()
	r.ch <- struct{}{}
	return nil
}

// Plain test (no envtest): maybeAlert only needs the client for Datadog, which this sensor
// does not select. It checks that the neutral sink is appended and receives the identity.
func TestMaybeAlertPassesSensorIdentityToNeutralSink(t *testing.T) {
	em := &recordingEmitter{ch: make(chan struct{}, 4)}
	ns := neutral.NewSink(neutral.NewMapper(""), em, logr.Discard(), 4)
	defer ns.Close(time.Second)
	r := &DatabaseSensorReconciler{NeutralSink: ns}
	sensor := &sensoriov1.DatabaseSensor{ObjectMeta: metav1.ObjectMeta{Name: "orders-sensor", Namespace: "shop"}}
	sensor.Spec.Database.Host = "db.example.com"
	res := health.HealthResult{
		Ready: health.ConditionInput{Status: metav1.ConditionFalse, Reason: health.ReasonLagAboveCritical},
		Lag:   10 * time.Minute,
	}

	if d := r.maybeAlert(context.Background(), sensor, res); d != 0 {
		t.Fatalf("unexpected requeue hint %v", d)
	}
	select {
	case <-em.ch:
	case <-time.After(2 * time.Second):
		t.Fatal("no event reached the emitter")
	}
	em.mu.Lock()
	defer em.mu.Unlock()
	if len(em.evs) != 1 {
		t.Fatalf("events %d", len(em.evs))
	}
	got := em.evs[0]
	want := events.Subject{Namespace: "shop", ResourceKind: "DatabaseSensor", ResourceName: "orders-sensor"}
	if got.Type != "db_sensor_operator.alert.fired" || got.Subject != want {
		t.Fatalf("type %q subject %+v", got.Type, got.Subject)
	}
}
