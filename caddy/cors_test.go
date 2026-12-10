package caddy

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/caddyserver/caddy/v2"
	"github.com/caddyserver/caddy/v2/caddyconfig/caddyfile"
	"github.com/caddyserver/caddy/v2/caddytest"
	"github.com/dunglas/mercure"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCORSAllowedHeadersPreflight(t *testing.T) {
	tester := caddytest.NewTester(t)
	tester.InitServer(`{
	skip_install_trust
	admin localhost:2999
	http_port     9080
	https_port    9443
}

localhost:9080 {
	route {
		mercure {
			transport local
			anonymous
			issuer https://example.com {
				publisher {
					jwt !ChangeMe!
				}
				subscriber {
					jwt !ChangeMe!
				}
			}
			resource_identifier https://example.com/.well-known/mercure
			cors_origins https://app.example.com
			cors_allowed_headers X-Request-ID
		}

		respond 404
	}
}`, "caddyfile")

	req, err := http.NewRequestWithContext(t.Context(), http.MethodOptions, "http://localhost:9080/.well-known/mercure", nil)
	require.NoError(t, err)
	req.Header.Set("Origin", "https://app.example.com")
	req.Header.Set("Access-Control-Request-Method", http.MethodGet)
	req.Header.Set("Access-Control-Request-Headers", "authorization,x-request-id")

	resp := tester.AssertResponseCode(req, http.StatusNoContent)
	require.NoError(t, resp.Body.Close())

	assert.Equal(t, "authorization,x-request-id", resp.Header.Get("Access-Control-Allow-Headers"))
}

func TestUnmarshalCaddyfileCORSAllowedHeaders(t *testing.T) {
	t.Parallel()

	m := new(Mercure)
	require.NoError(t, m.UnmarshalCaddyfile(caddyfile.NewTestDispenser("mercure {\n\tcors_allowed_headers X-Request-ID traceparent\n}")))
	assert.Equal(t, []string{"X-Request-ID", "traceparent"}, m.CORSAllowedHeaders)

	require.ErrorContains(t, new(Mercure).UnmarshalCaddyfile(caddyfile.NewTestDispenser("mercure {\n\tcors_allowed_headers\n}")), "wrong argument count")
}

// An invalid header name stops the configuration from loading, through either format.
func TestCORSAllowedHeadersRejectedAtProvision(t *testing.T) {
	t.Parallel()

	validate := func(headers string) error {
		raw := `{"admin":{"disabled":true,"config":{"persist":false}},"apps":{"http":{"servers":{"srv0":{"listen":["127.0.0.1:0"],"automatic_https":{"disable":true},"routes":[{"handle":[{"handler":"mercure","name":"cors_allowed_headers","anonymous":true,"transport":{"name":"local"},"cors_origins":["https://app.example.com"],"cors_allowed_headers":` + headers + `,"issuers":[{"identifier":"https://example.com","publisher":{"jwt":{"key":"test-publisher-key","alg":"HS256"}}}]}]}]}}}}}`

		var cfg caddy.Config
		require.NoError(t, json.Unmarshal([]byte(raw), &cfg))

		return caddy.Validate(&cfg)
	}

	require.NoError(t, validate(`["X-Request-ID"]`))

	for _, headers := range []string{`[""]`, `["X Request"]`, `["*"]`} {
		err := validate(headers)
		require.ErrorContains(t, err, mercure.ErrInvalidCORSAllowedHeader.Error(), headers)
	}
}

func TestCORSMaxAgePreflight(t *testing.T) {
	for name, tc := range map[string]struct {
		directive string
		maxAge    string
	}{
		"default":              {"", "43200"},
		"custom":               {"cors_max_age 1h", "3600"},
		"zero sends no header": {"cors_max_age 0", ""},
	} {
		t.Run(name, func(t *testing.T) {
			tester := caddytest.NewTester(t)
			tester.InitServer(`{
	skip_install_trust
	admin localhost:2999
	http_port     9080
	https_port    9443
}

localhost:9080 {
	route {
		mercure {
			transport local
			anonymous
			issuer https://example.com {
				publisher {
					jwt !ChangeMe!
				}
				subscriber {
					jwt !ChangeMe!
				}
			}
			resource_identifier https://example.com/.well-known/mercure
			cors_origins https://app.example.com
			`+tc.directive+`
		}

		respond 404
	}
}`, "caddyfile")

			req, err := http.NewRequestWithContext(t.Context(), http.MethodOptions, "http://localhost:9080/.well-known/mercure", nil)
			require.NoError(t, err)
			req.Header.Set("Origin", "https://app.example.com")
			req.Header.Set("Access-Control-Request-Method", http.MethodGet)
			req.Header.Set("Access-Control-Request-Headers", "authorization")

			resp := tester.AssertResponseCode(req, http.StatusNoContent)
			require.NoError(t, resp.Body.Close())

			assert.Equal(t, "https://app.example.com", resp.Header.Get("Access-Control-Allow-Origin"))
			assert.Equal(t, tc.maxAge, resp.Header.Get("Access-Control-Max-Age"))

			if tc.maxAge == "" {
				assert.NotContains(t, resp.Header, "Access-Control-Max-Age")
			}
		})
	}
}

func TestUnmarshalCaddyfileCORSMaxAge(t *testing.T) {
	t.Parallel()

	for input, want := range map[string]time.Duration{
		"1h":   time.Hour,
		"90s":  90 * time.Second,
		"0":    0,
		"1.5s": 1500 * time.Millisecond,
	} {
		m := new(Mercure)
		require.NoError(t, m.UnmarshalCaddyfile(caddyfile.NewTestDispenser("mercure {\n\tcors_max_age "+input+"\n}")), input)
		require.NotNil(t, m.CORSMaxAge, input)
		assert.Equal(t, want, time.Duration(*m.CORSMaxAge), input)
	}

	// Without the directive the field stays nil, so the hub default applies.
	m := new(Mercure)
	require.NoError(t, m.UnmarshalCaddyfile(caddyfile.NewTestDispenser("mercure {\n\tcors_origins https://app.example.com\n}")))
	assert.Nil(t, m.CORSMaxAge)

	for name, tc := range map[string]struct{ input, wantErr string }{
		"missing argument": {"mercure {\n\tcors_max_age\n}", "wrong argument count"},
		// The directive itself rejects the extra token; the parser alone would report an unknown directive.
		"extra argument":    {"mercure {\n\tcors_max_age 1h 2h\n}", "wrong argument count"},
		"invalid duration":  {"mercure {\n\tcors_max_age soon\n}", "soon"},
		"unitless non-zero": {"mercure {\n\tcors_max_age 3600\n}", "3600"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			require.ErrorContains(t, new(Mercure).UnmarshalCaddyfile(caddyfile.NewTestDispenser(tc.input)), tc.wantErr)
		})
	}
}

func TestCORSMaxAgeJSON(t *testing.T) {
	t.Parallel()

	// The field name is part of the JSON configuration.
	var m Mercure
	require.NoError(t, json.Unmarshal([]byte(`{"cors_max_age":"2h"}`), &m))
	require.NotNil(t, m.CORSMaxAge)

	// Unset is omitted, so the hub default applies.
	out, err := json.Marshal(new(Mercure))
	require.NoError(t, err)
	assert.NotContains(t, string(out), "cors_max_age")

	// An explicit 0 means "send no header" and must survive a marshal round trip.
	zero := caddy.Duration(0)
	out, err = json.Marshal(&Mercure{CORSMaxAge: &zero})
	require.NoError(t, err)
	assert.Contains(t, string(out), `"cors_max_age":0`)
}

// A negative cors_max_age, or a non-zero one under 1s, stops the configuration from loading.
// Not parallel: caddy.Validate writes global state that
// TestCORSAllowedHeadersRejectedAtProvision's Validate calls also write.
func TestCORSMaxAgeRejectedAtProvision(t *testing.T) {
	validate := func(maxAge string) error {
		raw := `{"admin":{"disabled":true,"config":{"persist":false}},"apps":{"http":{"servers":{"srv0":{"listen":["127.0.0.1:0"],"automatic_https":{"disable":true},"routes":[{"handle":[{"handler":"mercure","name":"cors_max_age","anonymous":true,"transport":{"name":"local"},"cors_origins":["https://app.example.com"],"cors_max_age":` + maxAge + `,"issuers":[{"identifier":"https://example.com","publisher":{"jwt":{"key":"test-publisher-key","alg":"HS256"}}}]}]}]}}}}}`

		var cfg caddy.Config
		require.NoError(t, json.Unmarshal([]byte(raw), &cfg))

		return caddy.Validate(&cfg)
	}

	require.NoError(t, validate(`"1h"`))
	require.NoError(t, validate(`0`))

	for _, maxAge := range []string{`"-1s"`, `"500ms"`} {
		err := validate(maxAge)
		require.ErrorContains(t, err, mercure.ErrInvalidCORSMaxAge.Error(), maxAge)
	}
}
