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
	"fmt"
	"io"
	"os"

	"github.com/go-logr/logr"
)

// Environment variables.
const (
	EnvMode      = "TITANOPS_EVENTS_MODE"       // disabled (default) | dryrun | http
	EnvURL       = "TITANOPS_EVENTS_URL"        // http mode
	EnvTokenFile = "TITANOPS_EVENTS_TOKEN_FILE" // http mode
	EnvFile      = "TITANOPS_EVENTS_FILE"       // dryrun mode, optional (default stderr)
)

// Mode selects the emitter.
type Mode string

// Modes.
const (
	ModeDisabled Mode = "disabled"
	ModeDryRun   Mode = "dryrun"
	ModeHTTP     Mode = "http"
)

// NewFromEnv builds the sink from the environment. It returns (nil, nil) in disabled mode
// (the default), so the caller adds nothing and nothing runs. An unknown mode or an invalid
// http configuration is an error: the operator must not start with a half-understood
// setting. getenv is os.Getenv in production. The returned close function is never nil.
func NewFromEnv(getenv func(string) string, log logr.Logger) (*Sink, func(), error) {
	noop := func() {}
	mode := Mode(getenv(EnvMode))
	if mode == "" {
		mode = ModeDisabled
	}
	instance := getenv("POD_NAME")
	if instance == "" {
		instance = getenv("HOSTNAME")
	}
	var em Emitter
	closeFn := noop
	switch mode {
	case ModeDisabled:
		return nil, noop, nil
	case ModeDryRun:
		var w io.Writer = os.Stderr
		if p := getenv(EnvFile); p != "" {
			f, err := os.OpenFile(p, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
			if err != nil {
				return nil, noop, fmt.Errorf("neutral: cannot open %s", EnvFile)
			}
			w = f
			closeFn = func() { _ = f.Close() }
		}
		em = NewLog(w)
	case ModeHTTP:
		h, err := NewHTTP(getenv(EnvURL), getenv(EnvTokenFile))
		if err != nil {
			return nil, noop, err
		}
		em = h
	default:
		return nil, noop, fmt.Errorf("neutral: %s must be disabled, dryrun or http", EnvMode)
	}
	s := NewSink(NewMapper(instance), em, log, DefaultQueueSize)
	return s, func() {
		s.Close(HTTPTimeout)
		closeFn()
	}, nil
}
