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

package dashboard_test

import (
	"encoding/base64"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mercadoalex/db-sensor-operator/internal/dashboard"
	"github.com/mercadoalex/db-sensor-operator/internal/events"
	"github.com/mercadoalex/db-sensor-operator/internal/httpauth"
	"github.com/mercadoalex/db-sensor-operator/internal/metrics"
)

const (
	eventsPath    = "/api/events"
	dashboardPath = "/dashboard"
	logoPath      = "/dashboard/logo"
)

const (
	authToken = "dashboard-token-0123456789abcdef"
	validBody = `{"payload":{"op":"c","ts_ms":1,"source":{"db":"pg","table":"orders"}}}`
)

var signingSecret = base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef"))

type fixture struct {
	url      string
	buf      *dashboard.RingBuffer
	verifier *httpauth.WebhookVerifier
	close    func()
}

func newFixture(t *testing.T, gateOn bool, opts ...dashboard.ServerOption) fixture {
	t.Helper()
	gate := &dashboard.Gate{}
	gate.Set(gateOn)
	buf := dashboard.NewRingBuffer(0, nil)
	exp := metrics.NewExporter(prometheus.NewRegistry())
	pipe := &events.Pipeline{Exporter: exp, Recorder: buf}
	cdcH := (&events.HTTPConsumer{}).Handler(pipe.Handle)
	srv := dashboard.NewServer(":0", exp.Handler(), cdcH, buf, gate, opts...)
	ts := httptest.NewServer(srv.Handler())
	v, err := httpauth.NewWebhookVerifier(signingSecret)
	require.NoError(t, err)
	return fixture{url: ts.URL, buf: buf, verifier: v, close: ts.Close}
}

func (f fixture) status(t *testing.T, method, path, body string, mutate func(*http.Request)) (int, http.Header, string) {
	t.Helper()
	req, err := http.NewRequest(method, f.url+path, strings.NewReader(body))
	require.NoError(t, err)
	if mutate != nil {
		mutate(req)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, resp.Header, string(data)
}

func (f fixture) sign(id string, ts time.Time, body string) func(*http.Request) {
	return func(r *http.Request) {
		r.Header.Set("webhook-id", id)
		r.Header.Set("webhook-timestamp", strconv.FormatInt(ts.Unix(), 10))
		r.Header.Set("webhook-signature", f.verifier.Sign(id, ts.Unix(), []byte(body)))
	}
}

func withToken(r *http.Request) { r.Header.Set("Authorization", "Bearer "+authToken) }

func tokenOpt(t *testing.T) dashboard.ServerOption {
	t.Helper()
	a, err := httpauth.NewTokenAuth(authToken)
	require.NoError(t, err)
	return dashboard.WithDashboardAuth(a.Middleware)
}

func cdcOpt(t *testing.T) dashboard.ServerOption {
	t.Helper()
	v, err := httpauth.NewWebhookVerifier(signingSecret)
	require.NoError(t, err)
	return dashboard.WithCDCAuth(v.Middleware)
}

// --- fail closed by default ---

func TestUnconfiguredEndpointsFailClosed(t *testing.T) {
	f := newFixture(t, true) // dashboard enabled, no authentication configured, no opt-out
	defer f.close()

	code, _, msg := f.status(t, http.MethodPost, "/cdc", validBody, nil)
	assert.Equal(t, http.StatusServiceUnavailable, code)
	assert.Contains(t, msg, "--cdc-webhook-secret-file")
	assert.Empty(t, f.buf.Recent(), "an unauthenticated event must not be recorded")

	for _, path := range []string{dashboardPath, logoPath, eventsPath} {
		code, _, msg := f.status(t, http.MethodGet, path, "", nil)
		assert.Equal(t, http.StatusServiceUnavailable, code, path)
		assert.Contains(t, msg, "--dashboard-token-file", path)
	}
}

func TestDisabledDashboardIs404EvenWithoutAuth(t *testing.T) {
	f := newFixture(t, false)
	defer f.close()
	for _, path := range []string{dashboardPath, logoPath, eventsPath} {
		code, _, _ := f.status(t, http.MethodGet, path, "", nil)
		assert.Equal(t, http.StatusNotFound, code, "%s: a disabled dashboard must look unmounted, not 401 or 503", path)
	}
}

func TestMetricsAndHealthStayOpen(t *testing.T) {
	f := newFixture(t, true, tokenOpt(t), cdcOpt(t))
	defer f.close()
	for _, path := range []string{"/metrics", "/healthz", "/readyz"} {
		code, _, _ := f.status(t, http.MethodGet, path, "", nil)
		assert.Equal(t, http.StatusOK, code, path)
	}
}

// --- dashboard token ---

func TestDashboardRequiresTheToken(t *testing.T) {
	f := newFixture(t, true, tokenOpt(t))
	defer f.close()
	for _, path := range []string{dashboardPath, logoPath, eventsPath} {
		code, hdr, _ := f.status(t, http.MethodGet, path, "", nil)
		assert.Equal(t, http.StatusUnauthorized, code, path)
		assert.Contains(t, hdr.Get("WWW-Authenticate"), "Basic", path)

		code, _, _ = f.status(t, http.MethodGet, path, "", withToken)
		assert.Equal(t, http.StatusOK, code, path)

		code, _, _ = f.status(t, http.MethodGet, path, "", func(r *http.Request) { r.SetBasicAuth("me", authToken) })
		assert.Equal(t, http.StatusOK, code, path+" with Basic (a browser)")

		code, _, _ = f.status(t, http.MethodGet, path+"?token="+authToken, "", nil)
		assert.Equal(t, http.StatusUnauthorized, code, path+" with the token in the URL")
	}
}

func TestDashboardResponsesCarrySecurityHeaders(t *testing.T) {
	f := newFixture(t, true, tokenOpt(t))
	defer f.close()
	_, hdr, _ := f.status(t, http.MethodGet, dashboardPath, "", withToken)
	assert.Equal(t, "nosniff", hdr.Get("X-Content-Type-Options"))
	assert.Equal(t, "DENY", hdr.Get("X-Frame-Options"))
	_, hdr, _ = f.status(t, http.MethodGet, eventsPath, "", withToken)
	assert.Equal(t, "no-store", hdr.Get("Cache-Control"))
}

func TestAllowUnauthenticatedDoesNotWeakenConfiguredAuth(t *testing.T) {
	f := newFixture(t, true, tokenOpt(t), cdcOpt(t), dashboard.WithAllowUnauthenticated(true))
	defer f.close()
	code, _, _ := f.status(t, http.MethodGet, eventsPath, "", nil)
	assert.Equal(t, http.StatusUnauthorized, code, "the opt-out only applies where no authentication is configured")
	code, _, _ = f.status(t, http.MethodPost, "/cdc", validBody, nil)
	assert.Equal(t, http.StatusUnauthorized, code)
}

// --- /cdc signatures ---

func TestCDCRequiresASignature(t *testing.T) {
	f := newFixture(t, true, cdcOpt(t))
	defer f.close()

	code, _, _ := f.status(t, http.MethodPost, "/cdc", validBody, nil)
	assert.Equal(t, http.StatusUnauthorized, code)
	assert.Empty(t, f.buf.Recent(), "an unsigned event must not be recorded")

	code, _, _ = f.status(t, http.MethodPost, "/cdc", validBody, f.sign("msg_1", time.Now(), validBody))
	assert.Equal(t, http.StatusNoContent, code)
	require.Len(t, f.buf.Recent(), 1)
	assert.Equal(t, "orders", f.buf.Recent()[0].Table)
}

func TestCDCRejectsAForgedOrReplayedRequest(t *testing.T) {
	f := newFixture(t, true, cdcOpt(t))
	defer f.close()
	signedBody := validBody
	forged := strings.Replace(validBody, "orders", "payroll", 1)

	// A signature for one body does not cover another.
	code, _, _ := f.status(t, http.MethodPost, "/cdc", forged, f.sign("msg_1", time.Now(), signedBody))
	assert.Equal(t, http.StatusUnauthorized, code)
	assert.Empty(t, f.buf.Recent())

	// A delivered event replayed with its own valid signature is not counted twice.
	mutate := f.sign("msg_2", time.Now(), signedBody)
	for range 3 {
		code, _, _ = f.status(t, http.MethodPost, "/cdc", signedBody, mutate)
		assert.Equal(t, http.StatusNoContent, code)
	}
	assert.Len(t, f.buf.Recent(), 1)
}

func TestCDCAcceptsOnlyPOSTEvenWhenSigned(t *testing.T) {
	f := newFixture(t, true, cdcOpt(t))
	defer f.close()
	code, _, _ := f.status(t, http.MethodGet, "/cdc", "", f.sign("msg_1", time.Now(), ""))
	assert.Equal(t, http.StatusMethodNotAllowed, code)
}

func TestCDCBodyIsBounded(t *testing.T) {
	f := newFixture(t, true, dashboard.WithAllowUnauthenticated(true)) // the limit holds in every mode
	defer f.close()
	big := `{"payload":{"op":"c","pad":"` + strings.Repeat("x", events.MaxEventBytes) + `"}}`
	code, _, _ := f.status(t, http.MethodPost, "/cdc", big, nil)
	assert.Equal(t, http.StatusRequestEntityTooLarge, code)
	assert.Empty(t, f.buf.Recent())
}
