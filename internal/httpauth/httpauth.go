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

// Package httpauth authenticates requests to the operator's HTTP endpoints.
//
// Two mechanisms:
//
//   - WebhookVerifier checks Standard Webhooks signatures (webhook-id,
//     webhook-timestamp, webhook-signature). Debezium Server's HTTP sink produces them
//     with debezium.sink.http.authentication.type=standard-webhooks, so /cdc can reject
//     anything the configured Debezium did not send.
//   - TokenAuth checks a shared token, as a Bearer header or as the password of HTTP
//     Basic authentication (a browser cannot set a Bearer header, but it prompts for
//     Basic credentials). It protects the dashboard and its events API.
//
// Secrets are read from files, never from flags, so they do not appear in process
// listings. Comparisons are constant time.
package httpauth

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// MaxBodyBytes bounds a request body read by the verifier (1 MiB). A Debezium change
// event is far smaller.
const MaxBodyBytes = 1 << 20

// Tolerance is how far a request timestamp may differ from the server clock.
const Tolerance = 5 * time.Minute

const (
	// minTokenLen is the shortest accepted dashboard token. Short tokens are guessable.
	minTokenLen = 24

	// minKeyBytes and maxKeyBytes are the Standard Webhooks key size limits
	// (24 to 64 bytes, as Debezium requires).
	minKeyBytes = 24
	maxKeyBytes = 64

	// maxSeenIDs bounds the replay cache.
	maxSeenIDs = 10000
)

// ReadSecretFile returns the trimmed contents of a file holding a secret. An empty file is an
// error so a missing value cannot silently disable authentication.
func ReadSecretFile(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("reading secret file: %w", err)
	}
	v := strings.TrimSpace(string(data))
	if v == "" {
		return "", fmt.Errorf("secret file %s is empty", path)
	}
	return v, nil
}

// ---------------------------------------------------------------------------
// Standard Webhooks
// ---------------------------------------------------------------------------

// WebhookVerifier verifies Standard Webhooks signatures. Create it with NewWebhookVerifier.
type WebhookVerifier struct {
	key []byte
	now func() time.Time

	mu   sync.Mutex
	seen map[string]time.Time // webhook-id -> when it was delivered
}

// NewWebhookVerifier builds a verifier from a signing secret: standard base64 of 24 to 64 bytes,
// optionally prefixed with "whsec_" (the form Debezium accepts).
func NewWebhookVerifier(secret string) (*WebhookVerifier, error) {
	raw := strings.TrimPrefix(strings.TrimSpace(secret), "whsec_")
	key, err := base64.StdEncoding.DecodeString(raw)
	if err != nil {
		return nil, errors.New("webhook secret must be standard base64 (optionally prefixed with whsec_)")
	}
	if len(key) < minKeyBytes || len(key) > maxKeyBytes {
		return nil, fmt.Errorf("webhook secret must decode to %d to %d bytes, got %d", minKeyBytes, maxKeyBytes, len(key))
	}
	return &WebhookVerifier{key: key, now: time.Now, seen: make(map[string]time.Time)}, nil
}

// Sign returns the webhook-signature header value for a message. Senders (and tests) use it.
func (v *WebhookVerifier) Sign(id string, timestamp int64, body []byte) string {
	mac := hmac.New(sha256.New, v.key)
	mac.Write([]byte(id + "." + strconv.FormatInt(timestamp, 10) + "."))
	mac.Write(body)
	return "v1," + base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

// Middleware rejects requests that are not validly signed and passes the rest to next with the
// body restored. A request whose webhook-id was already delivered successfully is acknowledged
// (204) without calling next again: a retry of an event that already arrived must not be counted
// twice, and a captured request cannot be replayed to inflate counts.
func (v *WebhookVerifier) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("webhook-id")
		tsHeader := r.Header.Get("webhook-timestamp")
		sigHeader := r.Header.Get("webhook-signature")
		if id == "" || tsHeader == "" || sigHeader == "" {
			unauthorized(w)
			return
		}
		ts, err := strconv.ParseInt(tsHeader, 10, 64)
		if err != nil {
			unauthorized(w)
			return
		}
		now := v.now()
		if d := now.Sub(time.Unix(ts, 0)); d > Tolerance || d < -Tolerance {
			unauthorized(w)
			return
		}

		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxBodyBytes))
		if err != nil {
			var tooBig *http.MaxBytesError
			if errors.As(err, &tooBig) {
				http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
				return
			}
			http.Error(w, "cannot read body", http.StatusBadRequest)
			return
		}

		if !v.validSignature(sigHeader, id, ts, body) {
			unauthorized(w)
			return
		}

		if v.alreadyDelivered(id, now) {
			w.WriteHeader(http.StatusNoContent)
			return
		}

		r.Body = io.NopCloser(bytes.NewReader(body))
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		if rec.status >= 200 && rec.status < 300 {
			v.markDelivered(id, now)
		}
	})
}

// validSignature reports whether any of the space-separated "v1,<base64>" entries matches.
func (v *WebhookVerifier) validSignature(header, id string, ts int64, body []byte) bool {
	expected := v.Sign(id, ts, body)
	ok := false
	for _, candidate := range strings.Fields(header) {
		// Compare every candidate so the time does not depend on which one matches.
		if subtle.ConstantTimeCompare([]byte(candidate), []byte(expected)) == 1 {
			ok = true
		}
	}
	return ok
}

func (v *WebhookVerifier) alreadyDelivered(id string, now time.Time) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	at, ok := v.seen[id]
	return ok && now.Sub(at) <= 2*Tolerance
}

func (v *WebhookVerifier) markDelivered(id string, now time.Time) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if len(v.seen) >= maxSeenIDs {
		for k, at := range v.seen {
			if now.Sub(at) > 2*Tolerance {
				delete(v.seen, k)
			}
		}
		// Still full of recent ids: drop the oldest rather than grow without bound.
		for len(v.seen) >= maxSeenIDs {
			var oldestID string
			var oldest time.Time
			for k, at := range v.seen {
				if oldestID == "" || at.Before(oldest) {
					oldestID, oldest = k, at
				}
			}
			delete(v.seen, oldestID)
		}
	}
	v.seen[id] = now
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

// ---------------------------------------------------------------------------
// Shared token
// ---------------------------------------------------------------------------

// TokenAuth checks a shared token. Create it with NewTokenAuth.
type TokenAuth struct {
	hash [sha256.Size]byte
}

// NewTokenAuth builds a TokenAuth. The token must be at least 24 characters: use a random value,
// for example `openssl rand -hex 32`.
func NewTokenAuth(token string) (*TokenAuth, error) {
	token = strings.TrimSpace(token)
	if len(token) < minTokenLen {
		return nil, fmt.Errorf("token must be at least %d characters (use a random value, for example `openssl rand -hex 32`)", minTokenLen)
	}
	return &TokenAuth{hash: sha256.Sum256([]byte(token))}, nil
}

// Middleware allows a request that carries the token as `Authorization: Bearer <token>` or as the
// password of HTTP Basic authentication (any user name). Tokens in URLs are not accepted.
func (t *TokenAuth) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !t.authorized(r) {
			w.Header().Set("WWW-Authenticate", `Basic realm="lactifluus", charset="UTF-8"`)
			w.Header().Set("Cache-Control", "no-store")
			http.Error(w, "authentication required", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (t *TokenAuth) authorized(r *http.Request) bool {
	presented := ""
	if h := r.Header.Get("Authorization"); strings.HasPrefix(strings.ToLower(h), "bearer ") {
		presented = strings.TrimSpace(h[len("bearer "):])
	} else if _, pass, ok := r.BasicAuth(); ok {
		presented = pass
	}
	if presented == "" {
		return false
	}
	sum := sha256.Sum256([]byte(presented))
	return subtle.ConstantTimeCompare(sum[:], t.hash[:]) == 1
}

func unauthorized(w http.ResponseWriter) {
	w.Header().Set("Cache-Control", "no-store")
	http.Error(w, "unauthorized", http.StatusUnauthorized)
}
