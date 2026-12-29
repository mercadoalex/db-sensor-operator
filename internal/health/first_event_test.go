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

package health

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	sensoriov1 "github.com/mercadoalex/db-sensor-operator/api/v1"
)

// First-event escalation: a running pod that has never delivered an event is
// Pending by default and only escalates when the owner sets the timeouts.

const (
	feWarn = 10 * time.Minute
	feFail = 30 * time.Minute
	// podPhasePending is a DebeziumServer status.phase that is neither running nor a crash.
	podPhasePending = "Pending"
	podPhaseCrash   = "CrashLoopBackOff"
)

// firstEventCase describes one Check run against a fabricated DebeziumServer child.
type firstEventCase struct {
	podPhase string
	// age is how long ago the child was created. Ignored when noTimestamp is true.
	age         time.Duration
	noTimestamp bool
	warn, fail  time.Duration
	// configure is false to leave the Checker as NewChecker built it.
	configure bool
}

func runFirstEvent(t *testing.T, tc firstEventCase) HealthResult {
	t.Helper()
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	child := newChild(map[string]any{statusPhaseKey: tc.podPhase})
	if !tc.noTimestamp {
		child.SetCreationTimestamp(metav1.NewTime(now.Add(-tc.age)))
	}
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(child).Build()
	ch := NewCheckerWithClock(c, nil, func() time.Time { return now })
	if tc.configure {
		assert.Same(t, ch, ch.WithFirstEventTimeouts(tc.warn, tc.fail), "it must return the receiver to chain")
	}
	res, err := ch.Check(context.Background(), testSensor())
	require.NoError(t, err)
	return res
}

func TestFirstEventEscalation(t *testing.T) {
	cases := []struct {
		name       string
		in         firstEventCase
		phase      string
		reReason   string
		reStatus   metav1.ConditionStatus
		rdReason   string
		rdStatus   metav1.ConditionStatus
		wantNoText bool // true when the messages are the plain startup ones
	}{
		{
			name:     "never configured stays Pending however old the child is",
			in:       firstEventCase{podPhase: podPhaseRunning, age: 24 * time.Hour},
			phase:    phasePending,
			reReason: ReasonNoEventsYet, reStatus: metav1.ConditionFalse,
			rdReason: ReasonNoEventsYet, rdStatus: metav1.ConditionUnknown,
		},
		{
			name:     "zero and negative disable both levels",
			in:       firstEventCase{podPhase: podPhaseRunning, age: 24 * time.Hour, configure: true, warn: 0, fail: -time.Minute},
			phase:    phasePending,
			reReason: ReasonNoEventsYet, reStatus: metav1.ConditionFalse,
			rdReason: ReasonNoEventsYet, rdStatus: metav1.ConditionUnknown,
		},
		{
			name:     "just below warn stays Pending",
			in:       firstEventCase{podPhase: podPhaseRunning, age: feWarn - time.Second, configure: true, warn: feWarn, fail: feFail},
			phase:    phasePending,
			reReason: ReasonNoEventsYet, reStatus: metav1.ConditionFalse,
			rdReason: ReasonNoEventsYet, rdStatus: metav1.ConditionUnknown,
		},
		{
			name:     "exactly warn is Degraded (inclusive)",
			in:       firstEventCase{podPhase: podPhaseRunning, age: feWarn, configure: true, warn: feWarn, fail: feFail},
			phase:    phaseDegraded,
			reReason: ReasonNoEventsTimeout, reStatus: metav1.ConditionFalse,
			rdReason: ReasonNoEventsTimeout, rdStatus: metav1.ConditionFalse,
		},
		{
			name:     "just below fail is still Degraded",
			in:       firstEventCase{podPhase: podPhaseRunning, age: feFail - time.Second, configure: true, warn: feWarn, fail: feFail},
			phase:    phaseDegraded,
			reReason: ReasonNoEventsTimeout, reStatus: metav1.ConditionFalse,
			rdReason: ReasonNoEventsTimeout, rdStatus: metav1.ConditionFalse,
		},
		{
			name:     "exactly fail is Failed (inclusive)",
			in:       firstEventCase{podPhase: podPhaseRunning, age: feFail, configure: true, warn: feWarn, fail: feFail},
			phase:    phaseFailed,
			reReason: ReasonNoEventsTimeout, reStatus: metav1.ConditionFalse,
			rdReason: ReasonNoEventsStale, rdStatus: metav1.ConditionFalse,
		},
		{
			name:     "only fail set: below it stays Pending",
			in:       firstEventCase{podPhase: podPhaseRunning, age: feWarn, configure: true, warn: 0, fail: feFail},
			phase:    phasePending,
			reReason: ReasonNoEventsYet, reStatus: metav1.ConditionFalse,
			rdReason: ReasonNoEventsYet, rdStatus: metav1.ConditionUnknown,
		},
		{
			name:     "only warn set: far past it is still Degraded, never Failed",
			in:       firstEventCase{podPhase: podPhaseRunning, age: 24 * time.Hour, configure: true, warn: feWarn, fail: 0},
			phase:    phaseDegraded,
			reReason: ReasonNoEventsTimeout, reStatus: metav1.ConditionFalse,
			rdReason: ReasonNoEventsTimeout, rdStatus: metav1.ConditionFalse,
		},
		{
			name:     "no creationTimestamp means no escalation",
			in:       firstEventCase{podPhase: podPhaseRunning, noTimestamp: true, configure: true, warn: feWarn, fail: feFail},
			phase:    phasePending,
			reReason: ReasonNoEventsYet, reStatus: metav1.ConditionFalse,
			rdReason: ReasonNoEventsYet, rdStatus: metav1.ConditionUnknown,
		},
		{
			name:     "a creationTimestamp in the future counts as age 0",
			in:       firstEventCase{podPhase: podPhaseRunning, age: -time.Hour, configure: true, warn: feWarn, fail: feFail},
			phase:    phasePending,
			reReason: ReasonNoEventsYet, reStatus: metav1.ConditionFalse,
			rdReason: ReasonNoEventsYet, rdStatus: metav1.ConditionUnknown,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := runFirstEvent(t, tc.in)
			assert.Equal(t, tc.phase, res.Phase, "phase")
			assert.Equal(t, tc.reStatus, res.ReceivingEvents.Status, "ReceivingEvents.Status")
			assert.Equal(t, tc.reReason, res.ReceivingEvents.Reason, "ReceivingEvents.Reason")
			assert.Equal(t, tc.rdStatus, res.Ready.Status, "Ready.Status")
			assert.Equal(t, tc.rdReason, res.Ready.Reason, "Ready.Reason")
			assert.NotEmpty(t, res.ReceivingEvents.Message, "ReceivingEvents.Message")
			assert.NotEmpty(t, res.Ready.Message, "Ready.Message")
			// DebeziumAvailable never changes: the pod is running.
			assert.Equal(t, metav1.ConditionTrue, res.DebeziumAvailable.Status)
			assert.Equal(t, ReasonPodRunning, res.DebeziumAvailable.Reason)
		})
	}
}

// The escalation only applies to a running pod. A pod that is not running stays
// Pending and a crash-looping pod stays Failed, with their own reasons.
func TestFirstEventEscalationLeavesOtherPodStatesAlone(t *testing.T) {
	old := firstEventCase{age: 24 * time.Hour, configure: true, warn: feWarn, fail: feFail}

	old.podPhase = podPhasePending
	res := runFirstEvent(t, old)
	assert.Equal(t, phasePending, res.Phase)
	assert.Equal(t, ReasonPodNotReady, res.DebeziumAvailable.Reason)
	assert.Equal(t, ReasonNoEventsYet, res.ReceivingEvents.Reason)

	old.podPhase = podPhaseCrash
	res = runFirstEvent(t, old)
	assert.Equal(t, phaseFailed, res.Phase)
	assert.Equal(t, ReasonPodCrashLoopBackOff, res.DebeziumAvailable.Reason)
	assert.Equal(t, ReasonPodCrashLoopBackOff, res.Ready.Reason)
}

// Once an event has been seen, the first-event timeouts have no say: the normal
// no-event and lag rules decide, exactly as before.
func TestFirstEventEscalationIgnoredAfterAnEvent(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	child := newChild(map[string]any{statusPhaseKey: podPhaseRunning})
	child.SetCreationTimestamp(metav1.NewTime(now.Add(-24 * time.Hour)))
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(child).Build()

	lt := NewLagTrackerWithClock(func() time.Time { return now })
	lt.OnEvent(now.Add(-5 * time.Second).UnixMilli())

	ch := NewCheckerWithClock(c, lt, func() time.Time { return now }).WithFirstEventTimeouts(time.Minute, 2*time.Minute)
	res, err := ch.Check(context.Background(), testSensor())
	require.NoError(t, err)
	assert.Equal(t, phaseRunning, res.Phase)
	assert.Equal(t, ReasonHealthyEndToEnd, res.Ready.Reason)
}

// decidePhase called with the five old arguments and a phaseInputs that does not
// mention the new fields behaves as before.
func TestDecidePhaseFirstEventFieldsDefaultToOff(t *testing.T) {
	phase, cs := dp(phaseInputs{childExists: true, podRunning: true, haveChildAge: true, childAge: 48 * time.Hour})
	assert.Equal(t, phasePending, phase)
	assert.Equal(t, ReasonNoEventsYet, cs.receivingEvents.Reason)
}

func TestFirstEventTimeouts(t *testing.T) {
	cases := []struct {
		name       string
		in         *sensoriov1.ThresholdConfig
		warn, fail time.Duration
	}{
		{"nil block is off", nil, 0, 0},
		{"empty block is off", &sensoriov1.ThresholdConfig{}, 0, 0},
		{"both set", &sensoriov1.ThresholdConfig{FirstEventWarn: "15m", FirstEventFail: "1h"}, 15 * time.Minute, time.Hour},
		{"only warn", &sensoriov1.ThresholdConfig{FirstEventWarn: "15m"}, 15 * time.Minute, 0},
		{"unparseable is off", &sensoriov1.ThresholdConfig{FirstEventWarn: "soon", FirstEventFail: "1h"}, 0, time.Hour},
		{"zero and negative are off", &sensoriov1.ThresholdConfig{FirstEventWarn: "0s", FirstEventFail: "-5m"}, 0, 0},
		{"the other thresholds do not turn it on", &sensoriov1.ThresholdConfig{NoEventWarn: "5m", NoEventFail: "30m"}, 0, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			warn, fail := FirstEventTimeouts(tc.in)
			assert.Equal(t, tc.warn, warn)
			assert.Equal(t, tc.fail, fail)
		})
	}
}

// A shared Checker is reused across sensors. Setting the timeouts to 0 for a sensor that
// does not use them must switch the escalation off again.
func TestFirstEventTimeoutsCanBeTurnedOffAgain(t *testing.T) {
	tc := firstEventCase{podPhase: podPhaseRunning, age: 24 * time.Hour, configure: true, warn: feWarn, fail: feFail}
	assert.Equal(t, phaseFailed, runFirstEvent(t, tc).Phase)

	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	child := newChild(map[string]any{statusPhaseKey: podPhaseRunning})
	child.SetCreationTimestamp(metav1.NewTime(now.Add(-24 * time.Hour)))
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(child).Build()
	ch := NewCheckerWithClock(c, nil, func() time.Time { return now }).WithFirstEventTimeouts(feWarn, feFail)
	ch = ch.WithFirstEventTimeouts(FirstEventTimeouts(nil))
	res, err := ch.Check(context.Background(), testSensor())
	require.NoError(t, err)
	assert.Equal(t, phasePending, res.Phase)
}
