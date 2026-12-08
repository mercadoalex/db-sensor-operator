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
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	sensoriov1 "github.com/mercadoalex/db-sensor-operator/api/v1"
)

func TestValidateWebhookURLStrictDefault(t *testing.T) {
	strict := WebhookPolicy{}
	for _, ok := range []string{
		"https://hooks.slack.com/services/T000/B000/XXXX",
		"https://alerts.example.com:8443/path?x=1",
		"https://8.8.8.8/hook",
	} {
		assert.NoError(t, ValidateWebhookURL(ok, strict), ok)
	}
	for _, bad := range []string{
		"http://hooks.example.com/x",               // clear text
		"ftp://example.com/x",                      // not http(s)
		"file:///etc/passwd",                       // local file
		"javascript:alert(1)",                      // not a URL we send to
		"gopher://example.com",                     // odd scheme
		"https://user:pass@example.com/x",          // credentials in the URL
		"https:///nohost",                          // no host
		"",                                         // empty
		"://broken",                                // unparseable
		"https://127.0.0.1/x",                      // loopback
		"https://localhost/x",                      // loopback by name
		"https://api.localhost/x",                  // loopback by name
		"https://[::1]/x",                          // loopback v6
		"https://10.1.2.3/x",                       // private
		"https://172.16.0.9/x",                     // private
		"https://192.168.0.1/x",                    // private
		"https://100.64.0.1/x",                     // carrier-grade NAT
		"https://[fd00::1]/x",                      // unique local v6
		"https://169.254.169.254/latest/meta-data", // cloud metadata
		"https://[::ffff:169.254.169.254]/x",       // metadata, v4-mapped
		"https://0.0.0.0/x",                        // unspecified
		"https://224.0.0.1/x",                      // multicast
	} {
		err := ValidateWebhookURL(bad, strict)
		require.Error(t, err, bad)
		assert.ErrorIs(t, err, ErrWebhookURLRejected, bad)
	}
}

func TestValidateWebhookURLWithOptIns(t *testing.T) {
	priv := WebhookPolicy{AllowPrivateNetworks: true}
	for _, ok := range []string{"https://10.1.2.3/x", "https://127.0.0.1/x", "https://localhost/x", "https://[fd00::1]/x", "https://100.64.0.1/x"} {
		assert.NoError(t, ValidateWebhookURL(ok, priv), ok)
	}
	// The cloud metadata service and other link-local addresses stay refused whatever the opt-in.
	for _, bad := range []string{"https://169.254.169.254/x", "https://[fe80::1]/x", "https://0.0.0.0/x", "https://224.0.0.1/x", "https://[::ffff:169.254.169.254]/x"} {
		assert.ErrorIs(t, ValidateWebhookURL(bad, priv), ErrWebhookURLRejected, bad)
	}
	assert.Error(t, ValidateWebhookURL("http://10.1.2.3/x", priv), "private networks do not imply plain http")
	assert.NoError(t, ValidateWebhookURL("http://10.1.2.3/x", WebhookPolicy{AllowPrivateNetworks: true, AllowInsecureHTTP: true}))
	assert.NoError(t, ValidateWebhookURL("http://hooks.example.com/x", WebhookPolicy{AllowInsecureHTTP: true}))
}

func TestSafeClientRefusesForbiddenAddressesAtConnectTime(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	defer srv.Close() // listens on 127.0.0.1

	// A name or URL that passed validation can still resolve to a forbidden address.
	_, err := newSafeClient(WebhookPolicy{}).Get(srv.URL)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrWebhookURLRejected)
	assert.Contains(t, err.Error(), "loopback")

	resp, err := newSafeClient(WebhookPolicy{AllowPrivateNetworks: true}).Get(srv.URL)
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusOK, resp.StatusCode)
}

func TestSafeClientDoesNotFollowRedirects(t *testing.T) {
	hits := 0
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { hits++ }))
	defer target.Close()
	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	defer redirector.Close()

	resp, err := newSafeClient(WebhookPolicy{AllowPrivateNetworks: true}).Get(redirector.URL)
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusFound, resp.StatusCode, "the redirect is returned, not followed")
	assert.Zero(t, hits)
}

func TestSafeClientIgnoresProxyEnvironment(t *testing.T) {
	tr, ok := newSafeClient(WebhookPolicy{}).Transport.(*http.Transport)
	require.True(t, ok)
	assert.Nil(t, tr.Proxy, "a proxy would resolve the name itself and bypass the address check")
}

func setPolicy(t *testing.T, p WebhookPolicy) {
	t.Helper()
	old := CurrentWebhookPolicy()
	SetWebhookPolicy(p)
	t.Cleanup(func() { SetWebhookPolicy(old) })
}

func webhookSensor(url string) *sensoriov1.DatabaseSensor {
	return sensorWith(sensoriov1.SinkConfig{
		Type:    "webhook",
		Webhook: &sensoriov1.WebhookSink{Enabled: true, URL: url},
	})
}

func TestBuildSinksSkipsARejectedWebhookWithoutLeakingTheURL(t *testing.T) {
	setPolicy(t, WebhookPolicy{})
	const secretURL = "https://169.254.169.254/latest/meta-data?token=SUPER-SECRET"
	composite, err := BuildSinks(context.Background(), nil, webhookSensor(secretURL))
	require.Error(t, err)
	assert.True(t, errors.Is(err, ErrWebhookURLRejected))
	assert.Equal(t, 0, composite.Len(), "the rejected webhook must not be built")
	assert.NotContains(t, err.Error(), "SUPER-SECRET", "the URL can carry a token and must not be echoed")
}

func TestBuildSinksAcceptsAnAllowedWebhook(t *testing.T) {
	setPolicy(t, WebhookPolicy{})
	composite, err := BuildSinks(context.Background(), nil, webhookSensor("https://hooks.example.com/x"))
	require.NoError(t, err)
	assert.Equal(t, 1, composite.Len())
}

func TestBuildSinksHonorsThePolicyInForce(t *testing.T) {
	url := "https://10.0.0.5/hook"
	setPolicy(t, WebhookPolicy{})
	_, err := BuildSinks(context.Background(), nil, webhookSensor(url))
	assert.ErrorIs(t, err, ErrWebhookURLRejected)

	setPolicy(t, WebhookPolicy{AllowPrivateNetworks: true})
	composite, err := BuildSinks(context.Background(), nil, webhookSensor(url))
	require.NoError(t, err)
	assert.Equal(t, 1, composite.Len())
}

func TestStrictPolicyIsTheDefault(t *testing.T) {
	assert.Equal(t, WebhookPolicy{}, CurrentWebhookPolicy())
}
