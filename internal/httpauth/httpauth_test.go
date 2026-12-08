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

package httpauth

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// secret is 32 bytes, base64 encoded, with the prefix Debezium accepts.
var secret = "whsec_" + base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef"))

func newVerifier(t *testing.T) *WebhookVerifier {
	t.Helper()
	v, err := NewWebhookVerifier(secret)
	require.NoError(t, err)
	return v
}

// counting is a handler that records how many times it ran and what body it saw.
type counting struct {
	calls int
	body  string
	code  int
}

func (c *counting) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	c.calls++
	var b bytes.Buffer
	_, _ = b.ReadFrom(r.Body)
	c.body = b.String()
	if c.code == 0 {
		c.code = http.StatusNoContent
	}
	w.WriteHeader(c.code)
}

func signed(v *WebhookVerifier, id string, ts time.Time, body string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "/cdc", strings.NewReader(body))
	r.Header.Set("webhook-id", id)
	r.Header.Set("webhook-timestamp", strconv.FormatInt(ts.Unix(), 10))
	r.Header.Set("webhook-signature", v.Sign(id, ts.Unix(), []byte(body)))
	return r
}

func serve(h http.Handler, r *http.Request) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, r)
	return rec
}

func TestNewWebhookVerifierValidatesTheSecret(t *testing.T) {
	good32 := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte("k"), 32))
	for name, tc := range map[string]struct {
		secret string
		ok     bool
	}{
		"with prefix":    {"whsec_" + good32, true},
		"without prefix": {good32, true},
		"not base64":     {"not base64 !!", false},
		"too short":      {base64.StdEncoding.EncodeToString(bytes.Repeat([]byte("k"), 23)), false},
		"too long":       {base64.StdEncoding.EncodeToString(bytes.Repeat([]byte("k"), 65)), false},
		"empty":          {"", false},
	} {
		_, err := NewWebhookVerifier(tc.secret)
		assert.Equal(t, tc.ok, err == nil, name)
	}
}

func TestSignMatchesTheStandardWebhooksConstruction(t *testing.T) {
	// Computed independently of Sign: HMAC-SHA256(key, "<id>.<timestamp>.<body>"), standard base64,
	// prefixed "v1,". The key is the base64-decoded secret without its whsec_ prefix.
	v := newVerifier(t)
	key, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(secret, "whsec_"))
	require.NoError(t, err)
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("msg_1.1700000000.{\"a\":1}"))
	want := "v1," + base64.StdEncoding.EncodeToString(mac.Sum(nil))

	assert.Equal(t, want, v.Sign("msg_1", 1700000000, []byte(`{"a":1}`)))
	assert.NotEqual(t, want, v.Sign("msg_2", 1700000000, []byte(`{"a":1}`)), "the id is signed")
	assert.NotEqual(t, want, v.Sign("msg_1", 1700000001, []byte(`{"a":1}`)), "the timestamp is signed")
	assert.NotEqual(t, want, v.Sign("msg_1", 1700000000, []byte(`{"a":2}`)), "the body is signed")
}

func TestAcceptsAValidSignatureAndPassesTheBodyThrough(t *testing.T) {
	v := newVerifier(t)
	next := &counting{}
	rec := serve(v.Middleware(next), signed(v, "msg_1", time.Now(), `{"op":"c"}`))
	assert.Equal(t, http.StatusNoContent, rec.Code)
	assert.Equal(t, 1, next.calls)
	assert.Equal(t, `{"op":"c"}`, next.body, "the handler must still be able to read the body")
}

func TestRejectsMissingOrBrokenCredentials(t *testing.T) {
	v := newVerifier(t)
	now := time.Now()
	cases := map[string]func(*http.Request){
		"no headers": func(r *http.Request) {
			r.Header.Del("webhook-id")
			r.Header.Del("webhook-timestamp")
			r.Header.Del("webhook-signature")
		},
		"no id":             func(r *http.Request) { r.Header.Del("webhook-id") },
		"no timestamp":      func(r *http.Request) { r.Header.Del("webhook-timestamp") },
		"no signature":      func(r *http.Request) { r.Header.Del("webhook-signature") },
		"garbage signature": func(r *http.Request) { r.Header.Set("webhook-signature", "v1,AAAA") },
		"wrong version": func(r *http.Request) {
			r.Header.Set("webhook-signature", strings.Replace(r.Header.Get("webhook-signature"), "v1,", "v2,", 1))
		},
		"signature only":    func(r *http.Request) { r.Header.Set("webhook-signature", "AAAA") },
		"bad timestamp":     func(r *http.Request) { r.Header.Set("webhook-timestamp", "yesterday") },
		"changed id":        func(r *http.Request) { r.Header.Set("webhook-id", "msg_other") },
		"changed timestamp": func(r *http.Request) { r.Header.Set("webhook-timestamp", strconv.FormatInt(now.Unix()+1, 10)) },
	}
	for name, mutate := range cases {
		next := &counting{}
		r := signed(v, "msg_1", now, `{"op":"c"}`)
		mutate(r)
		assert.Equal(t, http.StatusUnauthorized, serve(v.Middleware(next), r).Code, name)
		assert.Zero(t, next.calls, "%s must not reach the handler", name)
	}
}

func TestRejectsABodyChangedAfterSigning(t *testing.T) {
	v := newVerifier(t)
	next := &counting{}
	signedFor := signed(v, "msg_1", time.Now(), `{"op":"c"}`)
	tampered := httptest.NewRequest(http.MethodPost, "/cdc", strings.NewReader(`{"op":"d"}`))
	for _, h := range []string{"webhook-id", "webhook-timestamp", "webhook-signature"} {
		tampered.Header.Set(h, signedFor.Header.Get(h))
	}
	assert.Equal(t, http.StatusUnauthorized, serve(v.Middleware(next), tampered).Code)
	assert.Zero(t, next.calls)
}

func TestRejectsStaleAndFutureTimestamps(t *testing.T) {
	v := newVerifier(t)
	for name, ts := range map[string]time.Time{
		"stale":  time.Now().Add(-Tolerance - time.Minute),
		"future": time.Now().Add(Tolerance + time.Minute),
	} {
		next := &counting{}
		assert.Equal(t, http.StatusUnauthorized, serve(v.Middleware(next), signed(v, "m", ts, `{}`)).Code, name)
		assert.Zero(t, next.calls, name)
	}
	next := &counting{}
	edge := time.Now().Add(-Tolerance + 30*time.Second)
	assert.Equal(t, http.StatusNoContent, serve(v.Middleware(next), signed(v, "m", edge, `{}`)).Code)
}

func TestAnotherSecretCannotSign(t *testing.T) {
	v := newVerifier(t)
	other, err := NewWebhookVerifier(base64.StdEncoding.EncodeToString(bytes.Repeat([]byte("z"), 32)))
	require.NoError(t, err)
	next := &counting{}
	assert.Equal(t, http.StatusUnauthorized, serve(v.Middleware(next), signed(other, "m", time.Now(), `{}`)).Code)
	assert.Zero(t, next.calls)
}

func TestAcceptsAnyValidSignatureInAList(t *testing.T) {
	// Senders rotating a key send two signatures, space separated.
	v := newVerifier(t)
	r := signed(v, "m", time.Now(), `{}`)
	r.Header.Set("webhook-signature", "v1,AAAA "+r.Header.Get("webhook-signature"))
	next := &counting{}
	assert.Equal(t, http.StatusNoContent, serve(v.Middleware(next), r).Code)
	assert.Equal(t, 1, next.calls)
}

func TestARetryOfADeliveredEventIsAcknowledgedButNotProcessedAgain(t *testing.T) {
	v := newVerifier(t)
	next := &counting{}
	h := v.Middleware(next)
	now := time.Now()
	assert.Equal(t, http.StatusNoContent, serve(h, signed(v, "msg_1", now, `{}`)).Code)
	assert.Equal(t, http.StatusNoContent, serve(h, signed(v, "msg_1", now, `{}`)).Code)
	assert.Equal(t, 1, next.calls, "a captured request replayed must not count twice")
	assert.Equal(t, http.StatusNoContent, serve(h, signed(v, "msg_2", now, `{}`)).Code)
	assert.Equal(t, 2, next.calls)
}

func TestAFailedDeliveryCanBeRetried(t *testing.T) {
	v := newVerifier(t)
	next := &counting{code: http.StatusBadRequest}
	h := v.Middleware(next)
	now := time.Now()
	assert.Equal(t, http.StatusBadRequest, serve(h, signed(v, "msg_1", now, `{}`)).Code)
	next.code = http.StatusNoContent
	assert.Equal(t, http.StatusNoContent, serve(h, signed(v, "msg_1", now, `{}`)).Code)
	assert.Equal(t, 2, next.calls, "an id is only remembered after a successful delivery")
}

func TestRejectsAnOversizedBodyWithoutReadingItAll(t *testing.T) {
	v := newVerifier(t)
	big := strings.Repeat("x", MaxBodyBytes+10)
	next := &counting{}
	rec := serve(v.Middleware(next), signed(v, "m", time.Now(), big))
	assert.Equal(t, http.StatusRequestEntityTooLarge, rec.Code)
	assert.Zero(t, next.calls)
}

func TestReplayCacheIsBounded(t *testing.T) {
	v := newVerifier(t)
	now := time.Now()
	for i := 0; i < maxSeenIDs+50; i++ {
		v.markDelivered("id-"+strconv.Itoa(i), now.Add(time.Duration(i)*time.Millisecond))
	}
	assert.LessOrEqual(t, len(v.seen), maxSeenIDs)
	assert.True(t, v.alreadyDelivered("id-"+strconv.Itoa(maxSeenIDs+49), now.Add(time.Hour)) == false, "old entries expire")
}

// --- token ---

func TestNewTokenAuthRejectsShortTokens(t *testing.T) {
	_, err := NewTokenAuth("short")
	assert.Error(t, err)
	_, err = NewTokenAuth(strings.Repeat("a", 23))
	assert.Error(t, err)
	_, err = NewTokenAuth(strings.Repeat("a", 24))
	assert.NoError(t, err)
}

func TestTokenAuth(t *testing.T) {
	token := "tok-" + strings.Repeat("x", 30)
	auth, err := NewTokenAuth(token)
	require.NoError(t, err)
	next := &counting{}
	h := auth.Middleware(next)

	bearer := func(v string) *http.Request {
		r := httptest.NewRequest(http.MethodGet, "/dashboard", nil)
		r.Header.Set("Authorization", v)
		return r
	}
	basic := func(user, pass string) *http.Request {
		r := httptest.NewRequest(http.MethodGet, "/dashboard", nil)
		r.SetBasicAuth(user, pass)
		return r
	}

	assert.Equal(t, http.StatusNoContent, serve(h, bearer("Bearer "+token)).Code)
	assert.Equal(t, http.StatusNoContent, serve(h, bearer("bearer "+token)).Code, "scheme is case-insensitive")
	assert.Equal(t, http.StatusNoContent, serve(h, basic("anyone", token)).Code, "a browser can use Basic")
	assert.Equal(t, http.StatusNoContent, serve(h, basic("", token)).Code)
	ok := next.calls

	for name, r := range map[string]*http.Request{
		"no header":      httptest.NewRequest(http.MethodGet, "/dashboard", nil),
		"wrong bearer":   bearer("Bearer wrong"),
		"wrong basic":    basic("u", "wrong"),
		"token as user":  basic(token, "x"),
		"empty bearer":   bearer("Bearer "),
		"token prefix":   bearer("Bearer " + token[:len(token)-1]),
		"other scheme":   bearer("Token " + token),
		"in the url":     httptest.NewRequest(http.MethodGet, "/dashboard?token="+token, nil),
		"in a query key": httptest.NewRequest(http.MethodGet, "/dashboard?access_token="+token, nil),
	} {
		rec := serve(h, r)
		assert.Equal(t, http.StatusUnauthorized, rec.Code, name)
		assert.Contains(t, rec.Header().Get("WWW-Authenticate"), "Basic", name)
	}
	assert.Equal(t, ok, next.calls, "no rejected request may reach the handler")
}

func TestReadSecretFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "s")
	require.NoError(t, os.WriteFile(path, []byte("  value-123\n"), 0o600))
	got, err := ReadSecretFile(path)
	require.NoError(t, err)
	assert.Equal(t, "value-123", got)

	require.NoError(t, os.WriteFile(path, []byte(" \n"), 0o600))
	_, err = ReadSecretFile(path)
	assert.Error(t, err, "an empty secret must not silently disable authentication")

	_, err = ReadSecretFile(filepath.Join(dir, "missing"))
	assert.Error(t, err)
}
