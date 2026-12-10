package mercure

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func corsRequest(t *testing.T, method string, opts ...Option) http.Header {
	t.Helper()

	h := createDummy(t, append([]Option{WithCORSOrigins([]string{"https://example.com"})}, opts...)...)

	req := httptest.NewRequest(method, defaultHubURL, nil)
	req.Header.Set("Origin", "https://example.com")

	if method == http.MethodOptions {
		req.Header.Set("Access-Control-Request-Method", http.MethodGet)
		req.Header.Set("Access-Control-Request-Headers", "authorization")
	}

	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	resp := w.Result()
	require.NoError(t, resp.Body.Close())

	return resp.Header
}

func TestCORSMaxAgePreflight(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		opts []Option
		// maxAge is the expected Access-Control-Max-Age; "" means the header is absent.
		maxAge string
	}{
		{name: "default is 12h", maxAge: "43200"},
		{name: "custom value", opts: []Option{WithCORSMaxAge(90 * time.Second)}, maxAge: "90"},
		{name: "a fraction is truncated", opts: []Option{WithCORSMaxAge(1500 * time.Millisecond)}, maxAge: "1"},
		{name: "zero sends no header", opts: []Option{WithCORSMaxAge(0)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			header := corsRequest(t, http.MethodOptions, tc.opts...)

			assert.Equal(t, "https://example.com", header.Get("Access-Control-Allow-Origin"), "the request must be a successful preflight")
			assert.Equal(t, tc.maxAge, header.Get("Access-Control-Max-Age"))

			if tc.maxAge == "" {
				assert.NotContains(t, header, "Access-Control-Max-Age")
			}
		})
	}
}

// Only a preflight response carries Access-Control-Max-Age.
func TestCORSMaxAgeNotOnActualRequest(t *testing.T) {
	t.Parallel()

	header := corsRequest(t, http.MethodGet)

	assert.Equal(t, "https://example.com", header.Get("Access-Control-Allow-Origin"), "CORS must have handled the request")
	assert.NotContains(t, header, "Access-Control-Max-Age")
}

func TestWithCORSMaxAgeValidates(t *testing.T) {
	t.Parallel()

	for name, d := range map[string]time.Duration{
		"negative":             -time.Second,
		"minus one nanosecond": -1,
		"one nanosecond":       1,
		"under one second":     999 * time.Millisecond,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			_, err := NewHub(t.Context(), testIssuerOption(), WithCORSMaxAge(d))
			require.ErrorIs(t, err, ErrInvalidCORSMaxAge)
		})
	}

	for _, d := range []time.Duration{0, time.Second, DefaultCORSMaxAge} {
		_, err := NewHub(t.Context(), testIssuerOption(), WithCORSMaxAge(d))
		require.NoError(t, err, d.String())
	}
}
