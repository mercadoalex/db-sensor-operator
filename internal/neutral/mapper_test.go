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
	"bytes"
	"errors"
	"flag"
	"math"
	"os"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	events "github.com/mercadoalex/titanops/shared/titanops-events"

	"github.com/mercadoalex/db-sensor-operator/internal/sink"
)

var update = flag.Bool("update", false, "rewrite golden files")

var (
	fixedTime = time.Date(2026, 5, 1, 12, 0, 0, 123000000, time.UTC)
	fixedID   = "0190a5b2-7c3e-7a4b-8c1d-2e3f4a5b6c7d"
)

func testMapper() Mapper {
	return Mapper{Now: func() time.Time { return fixedTime }, NewID: func() string { return fixedID }, Instance: "operator-7d9f"}
}

func baseAlert() sink.Alert {
	return sink.Alert{Name: "HighLag", DB: "db.prod.svc", Value: 125.5, Threshold: 60, Timestamp: fixedTime, Severity: sink.SeverityCritical}
}

const testNamespace = "shop"

var sensor = SensorID{Namespace: testNamespace, Name: "orders-sensor"}

func TestGolden(t *testing.T) {
	warn := baseAlert()
	warn.Name, warn.Severity, warn.Value, warn.Threshold = "NoEvents", sink.SeverityWarning, 400, 300
	cases := map[string]sink.Alert{"alert_critical": baseAlert(), "alert_warning": warn}
	for name, a := range cases {
		t.Run(name, func(t *testing.T) {
			e, err := testMapper().AlertFired(a, sensor)
			if err != nil {
				t.Fatal(err)
			}
			got, err := events.MarshalCloudEvent(e)
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, '\n')
			path := "testdata/" + name + ".cloudevent.json"
			if *update {
				if err := os.WriteFile(path, got, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			want, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("golden mismatch for %s:\n got %s\nwant %s", name, got, want)
			}
		})
	}
}

func TestEveryEventPassesCheckAndIsNeverInternal(t *testing.T) {
	for _, sev := range []string{sink.SeverityWarning, sink.SeverityCritical} {
		a := baseAlert()
		a.Severity = sev
		e, err := testMapper().AlertFired(a, sensor)
		if err != nil {
			t.Fatal(err)
		}
		if err := events.Check(e, events.Options{Now: fixedTime}); err != nil {
			t.Fatalf("Check: %v", err)
		}
		if e.TrustLevel != events.TrustUnauthenticated || e.TrustLevel == events.TrustInternal {
			t.Fatalf("trust level %q", e.TrustLevel)
		}
		if e.SchemaVersion != 1 || e.Source.Module != "db-sensor-operator" || !strings.HasPrefix(e.Type, "db_sensor_operator.") {
			t.Fatalf("bad envelope %+v", e)
		}
	}
}

func TestSeverityMapping(t *testing.T) {
	cases := []struct {
		in   string
		want events.Severity
		err  bool
	}{
		{sink.SeverityWarning, events.SeverityMedium, false},
		{sink.SeverityCritical, events.SeverityHigh, false},
		{"", "", true},
		{"info", "", true},
		{"CRITICAL", "", true},
		{"fatal", "", true},
	}
	for _, c := range cases {
		got, err := MapSeverity(c.in)
		if c.err != (err != nil) || got != c.want {
			t.Errorf("MapSeverity(%q) = %q, %v", c.in, got, err)
		}
	}
	a := baseAlert()
	a.Severity = "unknown"
	if _, err := testMapper().AlertFired(a, sensor); !errors.Is(err, ErrUnknownSeverity) {
		t.Fatalf("unknown severity must fail the conversion, got %v", err)
	}
}

func TestSubjectSanitation(t *testing.T) {
	cases := []struct {
		name string
		id   SensorID
		want events.Subject
		err  error
	}{
		{"valid", sensor, events.Subject{Namespace: testNamespace, ResourceKind: "DatabaseSensor", ResourceName: "orders-sensor"}, nil},
		{"bad namespace dropped", SensorID{"Shop_NS", "orders"}, events.Subject{ResourceKind: "DatabaseSensor", ResourceName: "orders"}, nil},
		{"bad name dropped", SensorID{testNamespace, "Bad Name!"}, events.Subject{Namespace: testNamespace}, nil},
		{"all bad", SensorID{"A B", "x\ny"}, events.Subject{}, ErrNoSubject},
		{"empty (no context identity)", SensorID{}, events.Subject{}, ErrNoSubject},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e, err := testMapper().AlertFired(baseAlert(), c.id)
			if !errors.Is(err, c.err) {
				t.Fatalf("err = %v, want %v", err, c.err)
			}
			if err == nil && e.Subject != c.want {
				t.Fatalf("subject = %+v, want %+v", e.Subject, c.want)
			}
		})
	}
}

func TestInstanceOnlyWhenDNSName(t *testing.T) {
	m := testMapper()
	m.Instance = "Bad Instance!"
	e, err := m.AlertFired(baseAlert(), sensor)
	if err != nil || e.Source.Instance != "" {
		t.Fatalf("instance %q err %v", e.Source.Instance, err)
	}
}

func TestEmptyIDFails(t *testing.T) {
	m := testMapper()
	m.NewID = func() string { return "" }
	if _, err := m.AlertFired(baseAlert(), sensor); !errors.Is(err, ErrNoID) {
		t.Fatalf("got %v", err)
	}
}

func TestNonFiniteFails(t *testing.T) {
	for _, v := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		a := baseAlert()
		a.Value = v
		if _, err := testMapper().AlertFired(a, sensor); !errors.Is(err, ErrNotFinite) {
			t.Fatalf("value %v: %v", v, err)
		}
	}
}

func TestSecretInFreeTextIsDropped(t *testing.T) {
	for _, name := range []string{"password=hunter2hunter2", "Bearer abcdefghijklmnopqrstuvwxyz0123", "token: abcd1234efgh"} {
		a := baseAlert()
		a.Name = name
		_, err := testMapper().AlertFired(a, sensor)
		var re *RefusedError
		if !errors.As(err, &re) {
			t.Fatalf("name %q: want RefusedError, got %v", name, err)
		}
		for _, secretPart := range []string{"hunter2", "abcdefghijkl", "abcd1234"} {
			if strings.Contains(err.Error(), secretPart) {
				t.Fatalf("error text leaks the value: %v", err)
			}
		}
		for _, v := range re.Violations {
			if v.Code != events.CodePossibleSecret {
				t.Fatalf("unexpected violation %+v", v)
			}
		}
	}
}

func TestDBHostWithCredentialsIsDropped(t *testing.T) {
	for _, host := range []string{"user:pass@db.example.com", "postgres://u:p@db/x", "db host", "db;drop", ""} {
		a := baseAlert()
		a.DB = host
		e, err := testMapper().AlertFired(a, sensor)
		if err != nil {
			t.Fatalf("host %q: %v", host, err)
		}
		if _, ok := e.Evidence[0].Attributes["db_host"]; ok {
			t.Fatalf("host %q must be dropped", host)
		}
	}
	e, _ := testMapper().AlertFired(baseAlert(), sensor)
	if e.Evidence[0].Attributes["db_host"] != "db.prod.svc" {
		t.Fatal("plain host must be kept")
	}
}

func TestSanitizerStripsControlAndFormatChars(t *testing.T) {
	a := baseAlert()
	a.Name = "High\nLag\u202e\x00"
	e, err := testMapper().AlertFired(a, sensor)
	if err != nil {
		t.Fatal(err)
	}
	if got := e.Evidence[0].Attributes["alert_name"]; got != "HighLag" {
		t.Fatalf("alert_name = %q", got)
	}
	if strings.ContainsAny(e.Evidence[0].Summary, "\n\x00\u202e") {
		t.Fatalf("summary not cleaned: %q", e.Evidence[0].Summary)
	}
}

func TestTruncationAtUTF8Boundary(t *testing.T) {
	s := strings.Repeat("é", 400) // 800 bytes
	got := cleanText(s, events.MaxAttributeValueLen)
	if len(got) != 512 || !utf8.ValidString(got) {
		t.Fatalf("len %d valid %v", len(got), utf8.ValidString(got))
	}
	got = cleanText("a"+strings.Repeat("é", 400), 512) // 512 would split a rune
	if len(got) != 511 || !utf8.ValidString(got) {
		t.Fatalf("len %d valid %v", len(got), utf8.ValidString(got))
	}
	a := baseAlert()
	a.Name = strings.Repeat("é", 400)
	e, err := testMapper().AlertFired(a, sensor)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(e.Evidence[0].Attributes["alert_name"]); n > maxAlertNameBytes {
		t.Fatalf("alert_name %d bytes", n)
	}
}

func TestEvidenceLimits(t *testing.T) {
	attrs := map[string]string{}
	for i := range 40 {
		attrs["k"+string(rune('a'+i%26))+string(rune('a'+i/26))] = strings.Repeat("x", 900)
	}
	ev := newEvidence(strings.Repeat("s", 5000), attrs)
	if len(ev.Attributes) != events.MaxAttributes || len(ev.Summary) != events.MaxSummaryLen {
		t.Fatalf("attrs %d summary %d", len(ev.Attributes), len(ev.Summary))
	}
	for _, v := range ev.Attributes {
		if len(v) != events.MaxAttributeValueLen {
			t.Fatalf("value %d", len(v))
		}
	}
}

// The helper must refuse evidence keys the secret screen rejects.
func TestBuildRefusesSecretKeys(t *testing.T) {
	for _, key := range []string{"api_token", "secret_name", "password", "credential", "auth", "authorization_header"} {
		t.Run(key, func(t *testing.T) {
			ev := newEvidence("x", map[string]string{key: "v"})
			_, err := testMapper().build(TypeAlertFired, events.SeverityMedium, fixedTime,
				events.Subject{Namespace: testNamespace}, []events.Evidence{ev})
			if _, ok := errors.AsType[*RefusedError](err); !ok {
				t.Fatalf("key %q must be refused, got %v", key, err)
			}
		})
	}
	// A benign measurement key with a weak word is still accepted.
	ev := newEvidence("x", map[string]string{"token_count": "3"})
	if _, err := testMapper().build(TypeAlertFired, events.SeverityMedium, fixedTime,
		events.Subject{Namespace: testNamespace}, []events.Evidence{ev}); err != nil {
		t.Fatalf("token_count: %v", err)
	}
}

func TestGuardRefusesTrustInternal(t *testing.T) {
	e, err := testMapper().AlertFired(baseAlert(), sensor)
	if err != nil {
		t.Fatal(err)
	}
	e.TrustLevel = events.TrustInternal
	if err := Guard(e, events.Options{Now: fixedTime}); !errors.Is(err, ErrTrustInternal) {
		t.Fatalf("got %v", err)
	}
}
