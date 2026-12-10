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

// Package neutral converts the operator's alerts into the neutral titanops event
// (github.com/mercadoalex/titanops/shared/titanops-events, schema v1) and sends them
// through an Emitter. It is named neutral because internal/events is the Debezium CDC
// package.
//
// Status: built, not run end to end. Nothing receives these events until the
// titanops gateway ingest endpoint and channel authentication exist (F3 and F3.8). An
// event produced here is always trust_level "unauthenticated". The default mode is
// "disabled": no event is built, no goroutine runs, no network call is made.
//
// Event types (first segment is the module name with '-' replaced by '_'):
//
//	db_sensor_operator.alert.fired   a sink.Alert fired for a DatabaseSensor
//
// Severity mapping (sink.Alert.Severity to events.Severity). An unknown native value
// fails the conversion, there is no default:
//
//	warning  -> medium
//	critical -> high
//
// "critical" maps to high, not critical, on purpose: an operator alert is a signal about
// a data pipeline, and the top severity is reserved for events a human must act on now.
//
// Evidence (kind "alert"): alert_name, value_seconds, threshold_seconds and, when it is a
// plain host name or address, db_host. Value and threshold are seconds for both alerts the
// operator raises today (HighLag and NoEvents). db_host is dropped when it contains any
// character outside letters, digits, '.', '-' and ':' (so a connection string or a
// user:password@host form never leaves the process).
package neutral

import (
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	events "github.com/mercadoalex/titanops/shared/titanops-events"

	"github.com/mercadoalex/db-sensor-operator/internal/sink"
)

const (
	// ModuleName is the source module in events.DefaultModules.
	ModuleName = "db-sensor-operator"
	// TypeAlertFired is the event type for a fired sink.Alert.
	TypeAlertFired = "db_sensor_operator.alert.fired"
	// KindDatabaseSensor is the resource_kind of the subject.
	KindDatabaseSensor = "DatabaseSensor"

	evidenceKindAlert = "alert"
	maxAlertNameBytes = 128
	maxHostBytes      = 253
)

var (
	// ErrUnknownSeverity is returned for an Alert.Severity with no mapping.
	ErrUnknownSeverity = errors.New("neutral: unknown alert severity")
	// ErrNoSubject is returned when no valid subject field is left after validation.
	ErrNoSubject = errors.New("neutral: no valid subject")
	// ErrNoID is returned when the id source returns an empty string.
	ErrNoID = errors.New("neutral: id generation failed")
	// ErrNotFinite is returned for a NaN or infinite value or threshold.
	ErrNotFinite = errors.New("neutral: value or threshold is not finite")
	// ErrTrustInternal is returned when an event carries trust_level internal. This module
	// never produces it: only code inside the core may set it.
	ErrTrustInternal = errors.New("neutral: trust_level internal is not allowed")

	reDNSLabel = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)
	reDNSName  = regexp.MustCompile(`^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$`)
	reHost     = regexp.MustCompile(`^[A-Za-z0-9.:-]+$`)
)

// RefusedError reports that an event failed events.Check. It lists only the field and
// violation code of each rule, never the rejected value, because the value may be a secret.
type RefusedError struct {
	Violations []events.Violation
}

func (e *RefusedError) Error() string {
	parts := make([]string, len(e.Violations))
	for i, v := range e.Violations {
		parts[i] = v.Field + " (" + v.Code + ")"
	}
	return "neutral: event refused: " + strings.Join(parts, "; ")
}

// Mapper builds events from native values. The zero value is not usable, use NewMapper.
type Mapper struct {
	// Now is the clock. NewID is the id source. Both are replaced in tests.
	Now   func() time.Time
	NewID func() string
	// Instance is the optional source instance (pod name). It is used only if it is a
	// DNS-style name.
	Instance string
}

// NewMapper returns a Mapper with the real clock and a UUID v7 id source.
func NewMapper(instance string) Mapper {
	return Mapper{Now: time.Now, NewID: events.NewUUIDv7, Instance: instance}
}

// SensorID identifies the DatabaseSensor an alert belongs to.
type SensorID struct {
	Namespace string
	Name      string
}

// MapSeverity maps the native alert severity to the neutral scale.
func MapSeverity(native string) (events.Severity, error) {
	switch native {
	case sink.SeverityWarning:
		return events.SeverityMedium, nil
	case sink.SeverityCritical:
		return events.SeverityHigh, nil
	}
	return "", ErrUnknownSeverity
}

// AlertFired converts a sink.Alert for the given sensor into a neutral event. It returns
// an error, and no event, when the alert cannot be represented safely: unknown severity,
// no valid subject, a non-finite number, or any events.Check violation (including the
// secret screen). Callers must drop the alert on error.
func (m Mapper) AlertFired(a sink.Alert, id SensorID) (events.Event, error) {
	sev, err := MapSeverity(a.Severity)
	if err != nil {
		return events.Event{}, err
	}
	if math.IsNaN(a.Value) || math.IsInf(a.Value, 0) || math.IsNaN(a.Threshold) || math.IsInf(a.Threshold, 0) {
		return events.Event{}, ErrNotFinite
	}
	subject := sanitizeSubject(id)
	if subject.IsZero() {
		return events.Event{}, ErrNoSubject
	}

	name := cleanText(a.Name, maxAlertNameBytes)
	attrs := map[string]string{
		"alert_name":        name,
		"value_seconds":     strconv.FormatFloat(a.Value, 'f', -1, 64),
		"threshold_seconds": strconv.FormatFloat(a.Threshold, 'f', -1, 64),
	}
	if h := safeHost(a.DB); h != "" {
		attrs["db_host"] = h
	}
	ev := newEvidence("alert "+name+" fired", attrs)

	e, err := m.build(TypeAlertFired, sev, a.Timestamp, subject, []events.Evidence{ev})
	if err != nil {
		return events.Event{}, err
	}
	return e, nil
}

// build assembles the event envelope and runs the final gate (Guard). Every mapping goes
// through it, so no event can skip the check.
func (m Mapper) build(typ string, sev events.Severity, at time.Time, subject events.Subject, evidence []events.Evidence) (events.Event, error) {
	now := m.Now()
	if at.IsZero() {
		at = now
	}
	id := m.NewID()
	if id == "" {
		return events.Event{}, ErrNoID
	}
	src := events.Source{Module: ModuleName}
	if m.Instance != "" && len(m.Instance) <= events.MaxNameLen && reDNSName.MatchString(m.Instance) {
		src.Instance = m.Instance
	}
	if len(evidence) > events.MaxEvidence {
		evidence = evidence[:events.MaxEvidence]
	}
	e := events.Event{
		SchemaVersion: events.SchemaVersion,
		ID:            id,
		Time:          at.UTC(),
		Type:          typ,
		Severity:      sev,
		Source:        src,
		TrustLevel:    events.TrustUnauthenticated,
		Subject:       subject,
		Evidence:      evidence,
	}
	if err := Guard(e, events.Options{Now: now}); err != nil {
		return events.Event{}, err
	}
	return e, nil
}

// Guard is the gate every event passes before it leaves the process: events.Check, plus
// a refusal of trust_level internal (events.Check accepts it, because it is valid for
// events built inside the core).
func Guard(e events.Event, opts events.Options) error {
	if e.TrustLevel == events.TrustInternal {
		return ErrTrustInternal
	}
	if err := events.Check(e, opts); err != nil {
		if ve, ok := errors.AsType[*events.ValidationError](err); ok {
			return &RefusedError{Violations: ve.Violations}
		}
		return fmt.Errorf("neutral: event refused: %w", err)
	}
	return nil
}

// sanitizeSubject keeps only the identifiers that pass the neutral schema rules. An invalid
// one is dropped and never echoed. resource_kind and resource_name are set together.
func sanitizeSubject(id SensorID) events.Subject {
	var s events.Subject
	if len(id.Namespace) <= events.MaxLabelValueLen && reDNSLabel.MatchString(id.Namespace) {
		s.Namespace = id.Namespace
	}
	if len(id.Name) <= events.MaxNameLen && reDNSName.MatchString(id.Name) {
		s.ResourceKind = KindDatabaseSensor
		s.ResourceName = id.Name
	}
	return s
}

// safeHost returns the host when it is a plain host name or address, else "".
func safeHost(h string) string {
	if h == "" || len(h) > maxHostBytes || !reHost.MatchString(h) {
		return ""
	}
	return h
}

// newEvidence builds an evidence item within the schema limits: text is stripped of
// control and format characters and cut at a UTF-8 boundary, and at most
// events.MaxAttributes attributes are kept (smallest keys first, so the cut is stable).
// It does not decide whether a key or value is a secret: that is Guard's job.
func newEvidence(summary string, attrs map[string]string) events.Evidence {
	keys := make([]string, 0, len(attrs))
	for k := range attrs {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	if len(keys) > events.MaxAttributes {
		keys = keys[:events.MaxAttributes]
	}
	out := make(map[string]string, len(keys))
	for _, k := range keys {
		out[k] = cleanText(attrs[k], events.MaxAttributeValueLen)
	}
	return events.Evidence{
		Kind:       evidenceKindAlert,
		Summary:    cleanText(summary, events.MaxSummaryLen),
		Attributes: out,
	}
}

// cleanText removes control and format characters (log injection, bidi tricks) and cuts the
// result to at most max bytes without splitting a UTF-8 sequence.
func cleanText(s string, max int) string {
	s = strings.Map(func(r rune) rune {
		if r == utf8.RuneError || unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
			return -1
		}
		return r
	}, s)
	return truncateUTF8(s, max)
}

func truncateUTF8(s string, max int) string {
	if len(s) <= max {
		return s
	}
	cut := max
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}
