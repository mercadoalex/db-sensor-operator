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
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
	"unicode"

	events "github.com/mercadoalex/titanops/shared/titanops-events"
)

const (
	// MaxTokenFileBytes bounds the bearer token file.
	MaxTokenFileBytes = 4 * 1024
	// HTTPTimeout is the whole-request timeout of the HTTP emitter.
	HTTPTimeout = 5 * time.Second
	// maxResponseBytes is how much of a response body is read (and discarded).
	maxResponseBytes = 4 * 1024
)

// Emitter sends one event out of the process. Implementations must run Guard on the event
// themselves, so a caller that skips the mapper still cannot send an unchecked event.
type Emitter interface {
	Emit(ctx context.Context, e events.Event) error
}

// Nop is the default emitter: it does nothing and touches nothing.
type Nop struct{}

// Emit discards the event.
func (Nop) Emit(context.Context, events.Event) error { return nil }

// Log is the dry-run emitter. It writes one CloudEvents JSON line per event to a writer.
// It makes no network call.
type Log struct {
	mu sync.Mutex
	w  io.Writer
}

// NewLog returns a dry-run emitter writing to w.
func NewLog(w io.Writer) *Log { return &Log{w: w} }

// Emit writes the event as one JSON line.
func (l *Log) Emit(_ context.Context, e events.Event) error {
	if err := Guard(e, events.Options{}); err != nil {
		return err
	}
	b, err := events.MarshalCloudEvent(e)
	if err != nil {
		return fmt.Errorf("neutral: encoding event: %w", err)
	}
	b = append(b, '\n')
	l.mu.Lock()
	defer l.mu.Unlock()
	_, err = l.w.Write(b)
	return err
}

// HTTPEmitter POSTs the CloudEvents JSON to a configured endpoint with a bearer token read
// from a file at send time. Without a readable, non-empty token nothing is sent.
type HTTPEmitter struct {
	url       string
	tokenFile string
	client    *http.Client
}

// NewHTTP validates the URL and returns an HTTP emitter. The URL must be https, or http
// with a loopback host, and must not carry credentials. The URL is never echoed in an
// error, because a query string can hold a secret.
func NewHTTP(rawURL, tokenFile string) (*HTTPEmitter, error) {
	if err := validateEndpoint(rawURL); err != nil {
		return nil, err
	}
	if tokenFile == "" {
		return nil, errors.New("neutral: http mode requires a token file")
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	return &HTTPEmitter{
		url:       rawURL,
		tokenFile: tokenFile,
		client: &http.Client{
			Timeout:   HTTPTimeout,
			Transport: tr,
			// A redirect is never followed: the bearer token must go only where it was configured.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

func validateEndpoint(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return errors.New("neutral: events URL is not a valid URL")
	}
	if u.User != nil {
		return errors.New("neutral: events URL must not contain credentials")
	}
	switch u.Scheme {
	case "https":
	case "http":
		if !isLoopbackHost(u.Hostname()) {
			return errors.New("neutral: events URL must be https unless the host is loopback")
		}
	default:
		return errors.New("neutral: events URL scheme must be https")
	}
	return nil
}

func isLoopbackHost(h string) bool {
	if strings.EqualFold(h, "localhost") {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}

// ReadToken reads and checks the bearer token file. Errors never contain the token.
func ReadToken(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", errors.New("neutral: token file is not readable")
	}
	defer func() { _ = f.Close() }()
	b, err := io.ReadAll(io.LimitReader(f, MaxTokenFileBytes+1))
	if err != nil {
		return "", errors.New("neutral: token file is not readable")
	}
	if len(b) > MaxTokenFileBytes {
		return "", errors.New("neutral: token file is larger than 4 KiB")
	}
	tok := strings.TrimSpace(string(b))
	if tok == "" {
		return "", errors.New("neutral: token file is empty")
	}
	for _, r := range tok {
		if unicode.IsControl(r) || unicode.IsSpace(r) || unicode.Is(unicode.Cf, r) {
			return "", errors.New("neutral: token file contains control or space characters")
		}
	}
	return tok, nil
}

// Emit sends the event. The token is read on every call so rotation works.
func (h *HTTPEmitter) Emit(ctx context.Context, e events.Event) error {
	if err := Guard(e, events.Options{}); err != nil {
		return err
	}
	tok, err := ReadToken(h.tokenFile)
	if err != nil {
		return err // fail closed: never send unauthenticated
	}
	body, err := events.MarshalCloudEvent(e)
	if err != nil {
		return fmt.Errorf("neutral: encoding event: %w", err)
	}
	if len(body) > events.MaxCloudEventBytes {
		return errors.New("neutral: encoded event is too large")
	}
	ctx, cancel := context.WithTimeout(ctx, HTTPTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.url, bytes.NewReader(body))
	if err != nil {
		return errors.New("neutral: building request failed")
	}
	req.Header.Set("Content-Type", events.CloudEventsContentType)
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := h.client.Do(req)
	if err != nil {
		// A *url.Error holds the URL, which may carry a secret in its query. Report the cause only.
		if ue, ok := errors.AsType[*url.Error](err); ok {
			err = ue.Err
		}
		return fmt.Errorf("neutral: sending event failed: %w", scrub(err, tok))
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxResponseBytes))
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fmt.Errorf("neutral: receiver answered HTTP %d", resp.StatusCode)
	}
	return nil
}

// scrub makes sure the token cannot appear in an error text.
func scrub(err error, tok string) error {
	if strings.Contains(err.Error(), tok) {
		return errors.New("transport error")
	}
	return err
}
