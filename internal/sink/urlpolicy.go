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

package sink

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

// A DatabaseSensor author chooses the webhook URL, and the operator makes the request from inside
// the cluster. Without a policy, anyone allowed to create a sensor could make the operator call
// cloud metadata endpoints, the Kubernetes API, or any internal service. The policy below limits
// where a webhook may point, and is enforced twice: on the URL when the sink is built, and on the
// resolved IP address when the connection is made (so a hostname that resolves to an internal
// address, or changes its answer, is still refused).

// ErrWebhookURLRejected is returned (wrapped) by BuildSinks when a webhook URL violates the policy.
// The webhook sink is skipped; other sinks still run.
var ErrWebhookURLRejected = errors.New("webhook url rejected")

// WebhookPolicy controls where webhook alerts may be sent. The zero value is the strict default.
type WebhookPolicy struct {
	// AllowPrivateNetworks permits loopback, private (RFC 1918, unique-local) and
	// carrier-grade NAT addresses, so alerts can go to a service inside the cluster or network.
	// Link-local addresses (which include the cloud metadata service), unspecified and multicast
	// addresses are refused regardless.
	AllowPrivateNetworks bool
	// AllowInsecureHTTP permits http:// URLs. Alert payloads are sent in clear text over http.
	AllowInsecureHTTP bool
}

var webhookPolicy atomic.Pointer[WebhookPolicy]

// SetWebhookPolicy sets the process-wide policy. Call it once at startup.
func SetWebhookPolicy(p WebhookPolicy) { webhookPolicy.Store(&p) }

// CurrentWebhookPolicy returns the policy in force (the strict default if none was set).
func CurrentWebhookPolicy() WebhookPolicy {
	if p := webhookPolicy.Load(); p != nil {
		return *p
	}
	return WebhookPolicy{}
}

// ValidateWebhookURL checks the URL itself. Host names are checked again, against the address they
// resolve to, when the connection is made.
func ValidateWebhookURL(raw string, p WebhookPolicy) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("%w: not a valid URL", ErrWebhookURLRejected)
	}
	switch u.Scheme {
	case "https":
	case "http":
		if !p.AllowInsecureHTTP {
			return fmt.Errorf("%w: http:// sends alerts unencrypted; use https://", ErrWebhookURLRejected)
		}
	default:
		return fmt.Errorf("%w: scheme must be https", ErrWebhookURLRejected)
	}
	if u.User != nil {
		return fmt.Errorf("%w: credentials in the URL are not allowed", ErrWebhookURLRejected)
	}
	host := u.Hostname()
	if host == "" {
		return fmt.Errorf("%w: missing host", ErrWebhookURLRejected)
	}
	if ip := net.ParseIP(host); ip != nil {
		if reason := forbiddenIP(ip, p.AllowPrivateNetworks); reason != "" {
			return fmt.Errorf("%w: %s address %s", ErrWebhookURLRejected, reason, ip)
		}
	} else if !p.AllowPrivateNetworks && isLocalName(host) {
		return fmt.Errorf("%w: host %q is local", ErrWebhookURLRejected, host)
	}
	return nil
}

func isLocalName(host string) bool {
	h := strings.ToLower(strings.TrimSuffix(host, "."))
	return h == "localhost" || strings.HasSuffix(h, ".localhost")
}

var cgnat = &net.IPNet{IP: net.IPv4(100, 64, 0, 0), Mask: net.CIDRMask(10, 32)}

// forbiddenIP returns why an address may not be contacted, or "" when it may.
func forbiddenIP(ip net.IP, allowPrivate bool) string {
	if v4 := ip.To4(); v4 != nil {
		ip = v4 // handles IPv4-mapped IPv6 such as ::ffff:169.254.169.254
	}
	switch {
	case ip.IsUnspecified():
		return "unspecified"
	case ip.IsMulticast() || ip.IsInterfaceLocalMulticast() || ip.IsLinkLocalMulticast():
		return "multicast"
	case ip.IsLinkLocalUnicast():
		return "link-local (includes the cloud metadata service)"
	}
	if allowPrivate {
		return ""
	}
	switch {
	case ip.IsLoopback():
		return "loopback"
	case ip.IsPrivate():
		return "private-network"
	case cgnat.Contains(ip):
		return "carrier-grade NAT"
	}
	return ""
}

// newSafeClient returns an HTTP client that refuses to connect to addresses the policy forbids,
// does not follow redirects (a redirect could point somewhere forbidden), and ignores proxy
// environment variables (a proxy would resolve the name itself and bypass the address check).
func newSafeClient(p WebhookPolicy) *http.Client {
	dialer := &net.Dialer{
		Timeout: 5 * time.Second,
		// Control runs after name resolution, with the exact address about to be dialled.
		Control: func(_, address string, _ syscall.RawConn) error {
			host, _, err := net.SplitHostPort(address)
			if err != nil {
				return fmt.Errorf("%w: bad address", ErrWebhookURLRejected)
			}
			ip := net.ParseIP(host)
			if ip == nil {
				return fmt.Errorf("%w: cannot parse address", ErrWebhookURLRejected)
			}
			if reason := forbiddenIP(ip, p.AllowPrivateNetworks); reason != "" {
				return fmt.Errorf("%w: connection to %s address %s refused", ErrWebhookURLRejected, reason, ip)
			}
			return nil
		},
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.DialContext = dialer.DialContext
	return &http.Client{
		Timeout:   webhookDefaultTimeout,
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}
