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
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/mercadoalex/titanops/shared/titanops-events"

	"github.com/mercadoalex/db-sensor-operator/internal/sink"
)

// liveEvent is an event dated now, because emitters check against the real clock.
func liveEvent(t *testing.T) events.Event {
	t.Helper()
	a := baseAlert()
	a.Timestamp = time.Now()
	e, err := NewMapper("operator-0").AlertFired(a, sensor)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func tokenFile(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestHTTPSendsBearerAndCloudEvent(t *testing.T) {
	var gotAuth, gotCT string
	var gotBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth, gotCT = r.Header.Get("Authorization"), r.Header.Get("Content-Type")
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()
	h, err := NewHTTP(srv.URL, tokenFile(t, "  s3cr3t-value\n"))
	if err != nil {
		t.Fatal(err)
	}
	e := liveEvent(t)
	if err := h.Emit(context.Background(), e); err != nil {
		t.Fatal(err)
	}
	if gotAuth != "Bearer s3cr3t-value" || gotCT != events.CloudEventsContentType {
		t.Fatalf("auth %q ct %q", gotAuth, gotCT)
	}
	back, err := events.ParseCloudEvent(gotBody)
	if err != nil || back.ID != e.ID {
		t.Fatalf("body not a CloudEvent of the event: %v", err)
	}
}

func TestHTTPNoTokenNoRequest(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	defer srv.Close()
	cases := map[string]string{
		"missing":         filepath.Join(t.TempDir(), "nope"),
		"empty":           tokenFile(t, ""),
		"whitespace only": tokenFile(t, " \n\t "),
		"control char":    tokenFile(t, "abc\x01def"),
		"inner space":     tokenFile(t, "abc def"),
		"too large":       tokenFile(t, strings.Repeat("a", MaxTokenFileBytes+1)),
	}
	for name, p := range cases {
		t.Run(name, func(t *testing.T) {
			h, err := NewHTTP(srv.URL, p)
			if err != nil {
				t.Fatal(err)
			}
			if err := h.Emit(context.Background(), liveEvent(t)); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
	if hits.Load() != 0 {
		t.Fatalf("%d requests were sent without a valid token", hits.Load())
	}
	if _, err := NewHTTP(srv.URL, ""); err == nil {
		t.Fatal("empty token file path must be rejected")
	}
}

func TestHTTPTokenRotation(t *testing.T) {
	var auth atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { auth.Store(r.Header.Get("Authorization")) }))
	defer srv.Close()
	p := tokenFile(t, "one")
	h, _ := NewHTTP(srv.URL, p)
	_ = h.Emit(context.Background(), liveEvent(t))
	if err := os.WriteFile(p, []byte("two"), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = h.Emit(context.Background(), liveEvent(t))
	if auth.Load() != "Bearer two" {
		t.Fatalf("got %v", auth.Load())
	}
}

func TestEndpointRules(t *testing.T) {
	ok := []string{"https://example.com/ingest", "http://localhost:8080/x", "http://127.0.0.1:9/x", "http://[::1]:9/x"}
	bad := []string{"http://example.com/x", "http://10.0.0.1/x", "ftp://example.com", "https://u:p@example.com/", "https:///x", "example.com", ""}
	for _, u := range ok {
		if _, err := NewHTTP(u, "f"); err != nil {
			t.Errorf("%q should be accepted: %v", u, err)
		}
	}
	for _, u := range bad {
		_, err := NewHTTP(u, "f")
		if err == nil {
			t.Errorf("%q should be rejected", u)
		} else if u != "" && strings.Contains(err.Error(), u) {
			t.Errorf("error echoes the URL: %v", err)
		}
	}
}

func TestHTTPDoesNotFollowRedirect(t *testing.T) {
	var targetHits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { targetHits.Add(1) }))
	defer target.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer srv.Close()
	h, _ := NewHTTP(srv.URL, tokenFile(t, "tok"))
	err := h.Emit(context.Background(), liveEvent(t))
	if err == nil || targetHits.Load() != 0 {
		t.Fatalf("redirect followed or accepted: err=%v hits=%d", err, targetHits.Load())
	}
}

func TestHTTPNon2xxAndTokenNotInError(t *testing.T) {
	const tok = "tok-very-secret-123"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("echo " + r.Header.Get("Authorization")))
	}))
	h, _ := NewHTTP(srv.URL, tokenFile(t, tok))
	err := h.Emit(context.Background(), liveEvent(t))
	if err == nil || strings.Contains(err.Error(), tok) {
		t.Fatalf("err = %v", err)
	}
	// Connection failure: the error must not carry the token or the URL.
	srv.Close()
	err = h.Emit(context.Background(), liveEvent(t))
	if err == nil || strings.Contains(err.Error(), tok) || strings.Contains(err.Error(), srv.URL) {
		t.Fatalf("err = %v", err)
	}
}

func TestHTTPTimeoutAndLargeResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(bytes.Repeat([]byte("x"), 1<<20))
	}))
	defer srv.Close()
	h, _ := NewHTTP(srv.URL, tokenFile(t, "tok"))
	if err := h.Emit(context.Background(), liveEvent(t)); err != nil {
		t.Fatalf("a large 2xx body must be read bounded and discarded: %v", err)
	}
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(3 * time.Second):
		}
	}))
	defer slow.Close()
	h2, _ := NewHTTP(slow.URL, tokenFile(t, "tok"))
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := h2.Emit(ctx, liveEvent(t)); err == nil {
		t.Fatal("expected timeout")
	}
	if h2.client.Timeout != 5*time.Second {
		t.Fatalf("client timeout %v", h2.client.Timeout)
	}
}

func TestEmittersRefuseUncheckedEvents(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	defer srv.Close()
	h, _ := NewHTTP(srv.URL, tokenFile(t, "tok"))
	var buf bytes.Buffer
	l := NewLog(&buf)

	internal := liveEvent(t)
	internal.TrustLevel = events.TrustInternal
	secret := liveEvent(t)
	secret.Evidence[0].Attributes["note"] = "password=hunter2hunter2"
	for name, e := range map[string]events.Event{"internal": internal, "secret": secret} {
		for en, em := range map[string]Emitter{"http": h, "log": l} {
			if err := em.Emit(context.Background(), e); err == nil {
				t.Errorf("%s/%s: unchecked event was emitted", name, en)
			}
		}
	}
	if hits.Load() != 0 || buf.Len() != 0 {
		t.Fatalf("hits %d, log bytes %d", hits.Load(), buf.Len())
	}
}

func TestLogEmitterWritesOneLine(t *testing.T) {
	var buf bytes.Buffer
	if err := NewLog(&buf).Emit(context.Background(), liveEvent(t)); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if strings.Count(out, "\n") != 1 || !strings.HasSuffix(out, "\n") {
		t.Fatalf("output %q", out)
	}
	if _, err := events.ParseCloudEvent([]byte(strings.TrimSuffix(out, "\n"))); err != nil {
		t.Fatal(err)
	}
}

func TestDefaultModeIsDisabled(t *testing.T) {
	s, closeFn, err := NewFromEnv(func(string) string { return "" }, logr.Discard())
	if err != nil || s != nil {
		t.Fatalf("sink %v err %v", s, err)
	}
	closeFn()
	s, _, err = NewFromEnv(func(k string) string {
		return map[string]string{EnvMode: "disabled", EnvURL: "https://example.com", EnvTokenFile: "/x"}[k]
	}, logr.Discard())
	if err != nil || s != nil {
		t.Fatalf("explicit disabled: sink %v err %v", s, err)
	}
}

func TestUnknownModeFailsClosed(t *testing.T) {
	for _, m := range []string{"HTTP", "on", "true", "dry-run", "1"} {
		if _, _, err := NewFromEnv(func(k string) string {
			if k == EnvMode {
				return m
			}
			return ""
		}, logr.Discard()); err == nil {
			t.Errorf("mode %q must be rejected", m)
		}
	}
	// http mode without URL or token file is a startup error too.
	if _, _, err := NewFromEnv(func(k string) string {
		if k == EnvMode {
			return "http"
		}
		return ""
	}, logr.Discard()); err == nil {
		t.Error("http without URL must fail")
	}
}

func TestDryRunToFile(t *testing.T) {
	p := filepath.Join(t.TempDir(), "events.jsonl")
	s, closeFn, err := NewFromEnv(func(k string) string {
		return map[string]string{EnvMode: "dryrun", EnvFile: p}[k]
	}, logr.Discard())
	if err != nil || s == nil {
		t.Fatalf("sink %v err %v", s, err)
	}
	a := baseAlert()
	a.Timestamp = time.Now()
	if err := s.Alert(WithSensor(context.Background(), "shop", "orders-sensor"), a); err != nil {
		t.Fatal(err)
	}
	closeFn()
	b, err := os.ReadFile(p)
	if err != nil || !strings.Contains(string(b), "db_sensor_operator.alert.fired") {
		t.Fatalf("file %q err %v", b, err)
	}
}

type countingEmitter struct{ n atomic.Int32 }

func (c *countingEmitter) Emit(context.Context, events.Event) error { c.n.Add(1); return nil }

type blockingEmitter struct{ release chan struct{} }

func (b *blockingEmitter) Emit(context.Context, events.Event) error { <-b.release; return nil }

func TestSinkAlertNeverBlocksAndCountsOverflow(t *testing.T) {
	be := &blockingEmitter{release: make(chan struct{})}
	s := NewSink(NewMapper(""), be, logr.Discard(), 1)
	ctx := WithSensor(context.Background(), "shop", "orders-sensor")
	a := baseAlert()
	a.Timestamp = time.Now()
	done := make(chan struct{})
	go func() {
		for i := 0; i < 10; i++ {
			if err := s.Alert(ctx, a); err != nil {
				t.Error(err)
			}
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Alert blocked on a stuck emitter")
	}
	if st := s.Stats(); st.Overflow == 0 {
		t.Fatalf("expected overflow, stats %+v", st)
	}
	close(be.release)
	s.Close(time.Second)
}

func TestSinkDropsAndCountsRefused(t *testing.T) {
	ce := &countingEmitter{}
	s := NewSink(NewMapper(""), ce, logr.Discard(), 4)
	a := baseAlert()
	a.Timestamp = time.Now()
	a.Name = "token=abcdefgh1234"
	if err := s.Alert(WithSensor(context.Background(), "shop", "s"), a); err != nil {
		t.Fatal(err)
	}
	// No sensor identity in the context: no subject, dropped.
	if err := s.Alert(context.Background(), baseAlert()); err != nil {
		t.Fatal(err)
	}
	s.Close(time.Second)
	if ce.n.Load() != 0 || s.Stats().Refused != 2 {
		t.Fatalf("emitted %d, stats %+v", ce.n.Load(), s.Stats())
	}
}

func TestSinkPushIsNoOp(t *testing.T) {
	s := NewSink(NewMapper(""), Nop{}, logr.Discard(), 1)
	defer s.Close(time.Second)
	var _ sink.Sink = s
	if err := s.Push(context.Background(), sink.Metric{Name: "m"}); err != nil {
		t.Fatal(err)
	}
}

func TestSinkAlertConcurrentWithCloseDoesNotPanic(t *testing.T) {
	for i := 0; i < 50; i++ {
		s := NewSink(NewMapper(""), &countingEmitter{}, logr.Discard(), 4)
		ctx := WithSensor(context.Background(), "shop", "orders-sensor")
		a := baseAlert()
		a.Timestamp = time.Now()
		var wg sync.WaitGroup
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := 0; j < 20; j++ {
					_ = s.Alert(ctx, a)
				}
			}()
		}
		s.Close(time.Second)
		wg.Wait()
	}
}
