// Copyright (c) Kévin Dunglas <kevin@dunglas.dev>, https://mercure.rocks
// Licensed under AGPL-3.0-only with the Mercure Library Exception, see COPYRIGHT.

package caddy

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MicahParks/jwkset"
	"github.com/caddyserver/caddy/v2"
	"github.com/caddyserver/caddy/v2/caddyconfig/caddyfile"
	"github.com/caddyserver/caddy/v2/caddytest"
	"github.com/dunglas/mercure"
	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	bearerPrefix = "Bearer "

	// caddyResourceIdentifier is the access-token audience the test Caddyfiles
	// configure via `resource_identifier`.
	caddyResourceIdentifier = "https://example.com/.well-known/mercure"

	// caddyTrustedIssuer is the access-token issuer the test Caddyfiles
	// configure via `trusted_issuers`.
	caddyTrustedIssuer = "https://example.com"
)

// RFC 9068 access tokens used by the non-deprecated tests, minted at package
// init so the assertions stay readable.
//
//nolint:gochecknoglobals
var (
	// publisherJWT grants publish on every topic (HS256, key "!ChangeMe!").
	publisherJWT = mustMintHMACToken(actionDetail("publish", topicMatch()))
	// subscriberJWT grants subscribe on every topic (HS256, key "!ChangeMe!").
	subscriberJWT = mustMintHMACToken(actionDetail("subscribe", topicMatch()))
	// publisherJWTRSA grants publish on every topic, signed with
	// fixtures/jwt/RS256.key, to exercise RS256 verification.
	publisherJWTRSA = mustMintRSAToken(actionDetail("publish", topicMatch()))
)

func topicMatch() map[string]any { return map[string]any{"match": "*"} }

func actionDetail(action string, topics ...map[string]any) map[string]any {
	return map[string]any{"type": "https://mercure.rocks/authorization-detail", "actions": []string{action}, "topics": topics}
}

func newAccessTokenClaims(details ...map[string]any) jwt.MapClaims {
	return jwt.MapClaims{
		"iss":                   caddyTrustedIssuer,
		"aud":                   caddyResourceIdentifier,
		"exp":                   time.Now().Add(time.Hour).Unix(),
		"authorization_details": details,
	}
}

func mustMintHMACToken(details ...map[string]any) string {
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, newAccessTokenClaims(details...))
	token.Header["typ"] = "at+jwt"

	s, err := token.SignedString([]byte("!ChangeMe!"))
	if err != nil {
		panic(err)
	}

	return s
}

func mustMintRSAToken(details ...map[string]any) string {
	pem, err := os.ReadFile("../fixtures/jwt/RS256.key")
	if err != nil {
		panic(err)
	}

	key, err := jwt.ParseRSAPrivateKeyFromPEM(pem)
	if err != nil {
		panic(err)
	}

	token := jwt.NewWithClaims(jwt.SigningMethodRS256, newAccessTokenClaims(details...))
	token.Header["typ"] = "at+jwt"

	s, err := token.SignedString(key)
	if err != nil {
		panic(err)
	}

	return s
}

func TestMercure(t *testing.T) {
	boltPath := filepath.Join(t.TempDir(), "bolt.db")

	data := []struct {
		name            string
		transportConfig string
	}{
		{"bolt", `transport bolt {
			path ` + boltPath + `
		}`},
		{"local", "transport local\n"},
	}

	for _, d := range data {
		t.Run(d.name, func(t *testing.T) {
			if d.name == "bolt" {
				t.Cleanup(func() {
					require.NoError(t, os.Remove(boltPath))
				})
			}

			tester := caddytest.NewTester(t)
			tester.InitServer(fmt.Sprintf(`{
	skip_install_trust
	admin localhost:2999
	http_port     9080
	https_port    9443
}

localhost:9080 {
	route {
		mercure {
			name shared
			anonymous
			issuer https://example.com {
				publisher {
					jwt !ChangeMe!
				}
			}
			resource_identifier https://example.com/.well-known/mercure
			%[1]s
		}

		respond 404
	}
}

example.com:9080 {
	route {
		mercure {
			name shared
			anonymous
			issuer https://example.com {
				publisher {
					jwt !ChangeMe!
				}
			}
			resource_identifier https://example.com/.well-known/mercure
			%[1]s
		}

		respond 404
	}
}`, d.transportConfig), "caddyfile")

			var connected, received sync.WaitGroup

			connected.Add(1)
			received.Go(func() {
				cx, cancel := context.WithCancel(t.Context())
				req, _ := http.NewRequest(http.MethodGet, "http://localhost:9080/.well-known/mercure?match=https%3A%2F%2Fexample.com%2Ffoo%2F1", nil)
				req = req.WithContext(cx)
				resp := tester.AssertResponseCode(req, http.StatusOK)

				connected.Done()

				var receivedBody strings.Builder

				buf := make([]byte, 1024)
				for {
					_, err := resp.Body.Read(buf)
					require.NoError(t, err)

					receivedBody.Write(buf)

					if strings.Contains(receivedBody.String(), "data: bar\n") {
						cancel()

						break
					}
				}

				assert.NoError(t, resp.Body.Close())
			})

			connected.Wait()

			body := url.Values{"topic": {"https://example.com/foo/1"}, "data": {"bar"}, "id": {"bar"}}
			req, err := http.NewRequest(http.MethodPost, "http://localhost:9080/.well-known/mercure", strings.NewReader(body.Encode()))
			require.NoError(t, err)
			req.Header.Add("Content-Type", "application/x-www-form-urlencoded")
			req.Header.Add("Authorization", bearerPrefix+publisherJWT)

			resp := tester.AssertResponseCode(req, http.StatusOK)
			require.NoError(t, resp.Body.Close())

			received.Wait()

			if d.name != "bolt" {
				assert.NoFileExists(t, boltPath)
			}
		})
	}
}

// TestJWTPlaceholders exercises env-var placeholder support with an object-form
// RS256 JWT. The deprecated URI-template subscribe claim lives in
// TestJWTPlaceholdersDeprecated — here the publisher uses the modern
// "publish all topics" form with a URL-pattern subscribe claim.
func TestJWTPlaceholders(t *testing.T) {
	k, _ := os.ReadFile("../fixtures/jwt/RS256.key.pub")
	t.Setenv("TEST_JWT_KEY", string(k))
	t.Setenv("TEST_JWT_ALG", "RS256")

	tester := caddytest.NewTester(t)
	tester.InitServer(`
	{
		skip_install_trust
		admin localhost:2999
		http_port     9080
		https_port    9443
	}

	localhost:9080 {
		route {
			mercure {
				anonymous
				issuer https://example.com {
					publisher {
						jwt {env.TEST_JWT_KEY} {env.TEST_JWT_ALG}
					}
				}
				resource_identifier https://example.com/.well-known/mercure
				transport local
			}

			respond 404
		}
	}
	`, "caddyfile")

	var connected, received sync.WaitGroup

	connected.Add(1)
	received.Go(func() {
		cx, cancel := context.WithCancel(t.Context())
		req, _ := http.NewRequest(http.MethodGet, "http://localhost:9080/.well-known/mercure?match=https%3A%2F%2Fexample.com%2Ffoo%2F1", nil)
		req = req.WithContext(cx)
		resp := tester.AssertResponseCode(req, http.StatusOK)

		connected.Done()

		var receivedBody strings.Builder

		buf := make([]byte, 1024)
		for {
			_, err := resp.Body.Read(buf)
			require.NoError(t, err)

			receivedBody.Write(buf)

			if strings.Contains(receivedBody.String(), "data: bar\n") {
				cancel()

				break
			}
		}

		assert.NoError(t, resp.Body.Close())
	})

	connected.Wait()

	body := url.Values{"topic": {"https://example.com/foo/1"}, "data": {"bar"}, "id": {"bar"}}
	req, err := http.NewRequest(http.MethodPost, "http://localhost:9080/.well-known/mercure", strings.NewReader(body.Encode()))
	require.NoError(t, err)
	req.Header.Add("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Add("Authorization", bearerPrefix+publisherJWTRSA)

	resp := tester.AssertResponseCode(req, http.StatusOK)
	require.NoError(t, resp.Body.Close())

	received.Wait()
}

func TestSubscriptionAPI(t *testing.T) {
	tester := caddytest.NewTester(t)
	tester.InitServer(`
	{
		skip_install_trust
		admin localhost:2999
		http_port     9080
		https_port    9443
	}

	localhost:9080 {
		route {
			mercure {
				anonymous
				subscriptions
				issuer https://example.com {
					publisher {
						jwt !ChangeMe!
					}
				}
				resource_identifier https://example.com/.well-known/mercure
			}

			respond 404
		}
	}
	`, "caddyfile")

	// Without a subscriber verifier, no client can be authorized to list subscriptions.
	req, _ := http.NewRequest(http.MethodGet, "http://localhost:9080/.well-known/mercure/subscriptions", nil)
	resp := tester.AssertResponseCode(req, http.StatusNotFound)
	require.NoError(t, resp.Body.Close())
}

func TestCookieName(t *testing.T) {
	tester := caddytest.NewTester(t)
	tester.InitServer(`
	{
		skip_install_trust
		admin localhost:2999
		http_port     9080
		https_port    9443
	}
	localhost:9080 {
		route {
			mercure {
				issuer https://example.com {
					publisher {
						jwt !ChangeMe!
					}
					subscriber {
						jwt !ChangeMe!
					}
				}
				resource_identifier https://example.com/.well-known/mercure
				cookie_name foo
				publish_origins http://localhost:9080
			}

			respond 404
		}
	}
	`, "caddyfile")

	var connected, received sync.WaitGroup

	connected.Add(1)
	received.Go(func() {
		cx, cancel := context.WithCancel(t.Context())
		req, _ := http.NewRequest(http.MethodGet, "http://localhost:9080/.well-known/mercure?match=https%3A%2F%2Fexample.com%2Ffoo%2F1", nil)
		req.Header.Add("Origin", "http://localhost:9080")
		req.AddCookie(&http.Cookie{Name: "foo", Value: subscriberJWT})
		req = req.WithContext(cx)
		resp := tester.AssertResponseCode(req, http.StatusOK)

		connected.Done()

		var receivedBody strings.Builder

		buf := make([]byte, 1024)
		for {
			_, err := resp.Body.Read(buf)
			require.NoError(t, err)

			receivedBody.Write(buf)

			if strings.Contains(receivedBody.String(), "data: bar\n") {
				cancel()

				break
			}
		}

		assert.NoError(t, resp.Body.Close())
	})

	connected.Wait()

	body := url.Values{"topic": {"https://example.com/foo/1"}, "data": {"bar"}, "id": {"bar"}, "private": {"1"}}
	req, err := http.NewRequest(http.MethodPost, "http://localhost:9080/.well-known/mercure", strings.NewReader(body.Encode()))
	require.NoError(t, err)
	req.Header.Add("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Add("Origin", "http://localhost:9080")
	req.AddCookie(&http.Cookie{Name: "foo", Value: publisherJWT})

	resp := tester.AssertResponseCode(req, http.StatusOK)
	require.NoError(t, resp.Body.Close())

	received.Wait()
}

func TestProtectedResourceMetadata(t *testing.T) {
	tester := caddytest.NewTester(t)
	tester.InitServer(`
	{
		skip_install_trust
		admin localhost:2999
		http_port     9080
		https_port    9443
	}
	localhost:9080 {
		route {
			mercure {
				issuer https://as.example.com {
					authorization_server
					publisher {
						jwt !ChangeMe!
					}
					subscriber {
						jwt !ChangeMe!
					}
				}
				resource_identifier https://example.com/.well-known/mercure
			}

			respond 404
		}
	}
	`, "caddyfile")

	req, _ := http.NewRequest(http.MethodGet, "http://localhost:9080/.well-known/oauth-protected-resource/.well-known/mercure", nil)

	resp := tester.AssertResponseCode(req, http.StatusOK)
	defer resp.Body.Close()

	assert.Equal(t, "application/json", resp.Header.Get("Content-Type"))

	b, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	assert.Contains(t, string(b), `"resource":"https://example.com/.well-known/mercure"`)
	assert.Contains(t, string(b), `"authorization_servers":["https://as.example.com"]`)
}

// The protocol requires rejecting requests exceeding the body-size limit with
// a 413 status code.
func TestMaxRequestBodySize(t *testing.T) {
	tester := caddytest.NewTester(t)
	tester.InitServer(`
	{
		skip_install_trust
		admin localhost:2999
		http_port     9080
		https_port    9443
	}
	localhost:9080 {
		route {
			mercure {
				issuer https://example.com {
					publisher {
						jwt !ChangeMe!
					}
					subscriber {
						jwt !ChangeMe!
					}
				}
				resource_identifier https://example.com/.well-known/mercure
				max_request_body_size 1KB
				transport local
			}

			respond 404
		}
	}
	`, "caddyfile")

	body := url.Values{"topic": {"https://example.com/foo/1"}, "data": {strings.Repeat("x", 2048)}}
	req, err := http.NewRequest(http.MethodPost, "http://localhost:9080/.well-known/mercure", strings.NewReader(body.Encode()))
	require.NoError(t, err)
	req.Header.Add("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Add("Authorization", bearerPrefix+publisherJWT)

	resp := tester.AssertResponseCode(req, http.StatusRequestEntityTooLarge)
	require.NoError(t, resp.Body.Close())
}

// On a catch-all site block, public_urls rejects an unlisted origin with 421;
// an allowed origin reaches the hub, which derives its identity from that host.
func TestPublicURLs(t *testing.T) {
	tester := caddytest.NewTester(t)
	tester.InitServer(`
	{
		skip_install_trust
		admin localhost:2999
		http_port     9080
		https_port    9443
	}
	:9080 {
		route {
			mercure {
				issuer https://as.example.com {
					publisher {
						jwt !ChangeMe!
					}
					subscriber {
						jwt !ChangeMe!
					}
				}
				public_urls http://good.example.com
			}

			respond 404
		}
	}
	`, "caddyfile")

	metadataPath := "http://localhost:9080/.well-known/oauth-protected-resource/.well-known/mercure"

	req, _ := http.NewRequest(http.MethodGet, metadataPath, nil)
	req.Host = "bad.example.com"
	resp := tester.AssertResponseCode(req, http.StatusMisdirectedRequest)
	require.NoError(t, resp.Body.Close())

	req, _ = http.NewRequest(http.MethodGet, metadataPath, nil)
	req.Host = "good.example.com"
	resp = tester.AssertResponseCode(req, http.StatusOK)

	defer resp.Body.Close()

	b, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	assert.Contains(t, string(b), `"resource":"http://good.example.com/.well-known/mercure"`)
}

// TestPlaygroundRootAndForwarding covers ServeHTTP's playground-gated
// forwarding of requests under PlaygroundURLPrefix to the hub instead of the
// site's own routes, and checks that the site root always stays the site's.
func TestPlaygroundRootAndForwarding(t *testing.T) {
	const caddyfileTemplate = `
	{
		skip_install_trust
		admin localhost:2999
		http_port     9080
		https_port    9443
	}
	:9080 {
		route {
			mercure {
				%s
				issuer https://as.example.com {
					publisher {
						jwt !ChangeMe!
					}
					subscriber {
						jwt !ChangeMe!
					}
				}
				transport local
			}

			respond * "fallback"
		}
	}
	`

	t.Run("playground leaves the site root to the site", func(t *testing.T) {
		tester := caddytest.NewTester(t)
		tester.InitServer(fmt.Sprintf(caddyfileTemplate, "playground"), "caddyfile")

		req, err := http.NewRequest(http.MethodGet, "http://localhost:9080/", nil)
		require.NoError(t, err)

		resp, _ := tester.AssertResponse(req, http.StatusOK, "fallback")
		require.NoError(t, resp.Body.Close())
	})

	t.Run("playground echo endpoints are forwarded to the hub", func(t *testing.T) {
		tester := caddytest.NewTester(t)
		tester.InitServer(fmt.Sprintf(caddyfileTemplate, "playground"), "caddyfile")

		req, err := http.NewRequest(http.MethodGet, "http://localhost:9080/playground/foo.jsonld", nil)
		require.NoError(t, err)

		resp := tester.AssertResponseCode(req, http.StatusOK)
		assert.Equal(t, "application/ld+json", resp.Header.Get("Content-Type"))
		require.NoError(t, resp.Body.Close())
	})

	t.Run("without playground its URL prefix falls through to the site", func(t *testing.T) {
		tester := caddytest.NewTester(t)
		tester.InitServer(fmt.Sprintf(caddyfileTemplate, "debugger"), "caddyfile")

		req, err := http.NewRequest(http.MethodGet, "http://localhost:9080/playground/foo.jsonld", nil)
		require.NoError(t, err)

		resp, _ := tester.AssertResponse(req, http.StatusOK, "fallback")
		require.NoError(t, resp.Body.Close())
	})
}

func TestAllowNoPublish(t *testing.T) {
	AllowNoPublish = true

	t.Cleanup(func() {
		AllowNoPublish = false
	})

	tester := caddytest.NewTester(t)
	tester.InitServer(`
	{
		skip_install_trust
		admin localhost:2999
		http_port     9080
		https_port    9443
	}
	localhost:9080 {
		route {
			mercure {
				issuer https://example.com {
					subscriber {
						jwt !ChangeMe!
					}
				}
				resource_identifier https://example.com/.well-known/mercure
			}

			respond 404
		}
	}
	`, "caddyfile")

	req, _ := http.NewRequest(http.MethodPost, "http://localhost:9080/.well-known/mercure", nil)
	r := tester.AssertResponseCode(req, http.StatusMethodNotAllowed)
	require.NoError(t, r.Body.Close())
}

func TestBoltConfig(t *testing.T) {
	t.Cleanup(func() {
		require.NoError(t, os.Remove("test.db"))
	})

	tester := caddytest.NewTester(t)
	tester.InitServer(`
{
	skip_install_trust
	admin localhost:2999
	http_port     9080
	https_port    9443
}

localhost:9080 {
	route {
		mercure {
			anonymous
			issuer https://example.com {
				publisher {
					jwt !ChangeMe!
				}
			}
			resource_identifier https://example.com/.well-known/mercure
			transport bolt {
				path test.db
				bucket_name foo
				size 20
				cleanup_frequency 0.2
			}
		}

		respond 404
	}
}`, "caddyfile")

	assert.FileExists(t, "test.db")
}

func TestAdaptBoltConfig(t *testing.T) {
	caddytest.AssertAdapt(t, `http://

mercure {
	publisher_jwt !ChangeMe!
	transport bolt {
		path test.db
		bucket_name foo
		size 20
		cleanup_frequency 0.2
	}
}
`, "caddyfile", `{
	"apps": {
		"http": {
			"servers": {
				"srv0": {
					"listen": [
						":80"
					],
					"routes": [
						{
							"handle": [
								{
									"handler": "mercure",
									"publisher_jwt": {
										"key": "!ChangeMe!"
									},
									"transport": {
										"bucket_name": "foo",
										"cleanup_frequency": 0.2,
										"name": "bolt",
										"path": "test.db",
										"size": 20
									}
								}
							]
						}
					]
				}
			}
		}
	}
}`)
}

func TestAdaptLocalConfig(t *testing.T) {
	caddytest.AssertAdapt(t, `http://

mercure {
	publisher_jwt !ChangeMe!
	transport local
}
`, "caddyfile", `{
	"apps": {
		"http": {
			"servers": {
				"srv0": {
					"listen": [
						":80"
					],
					"routes": [
						{
							"handle": [
								{
									"handler": "mercure",
									"publisher_jwt": {
										"key": "!ChangeMe!"
									},
									"transport": {
										"name": "local"
									}
								}
							]
						}
					]
				}
			}
		}
	}
}`)
}

func TestNewJWKSetKeyfunc(t *testing.T) {
	jwksPath, err := filepath.Abs("testdata/RS256.jwks.json")
	require.NoError(t, err)

	t.Run("file URL with empty host", func(t *testing.T) {
		k, err := newJWKSetKeyfunc(t.Context(), slog.New(slog.DiscardHandler), "file://"+jwksPath)
		require.NoError(t, err)
		assert.NotNil(t, k)
	})

	t.Run("file URL with localhost host", func(t *testing.T) {
		k, err := newJWKSetKeyfunc(t.Context(), slog.New(slog.DiscardHandler), "file://localhost"+jwksPath)
		require.NoError(t, err)
		assert.NotNil(t, k)
	})

	t.Run("file URL with rejected host", func(t *testing.T) {
		_, err := newJWKSetKeyfunc(t.Context(), slog.New(slog.DiscardHandler), "file://example.com"+jwksPath)
		require.Error(t, err)
		assert.Contains(t, err.Error(), `"example.com"`)
	})

	t.Run("relative file URL", func(t *testing.T) {
		for _, rawURL := range []string{"file:jwks.json", "file:./jwks.json", "file://./jwks.json"} {
			_, err := newJWKSetKeyfunc(t.Context(), slog.New(slog.DiscardHandler), rawURL)
			require.Error(t, err, rawURL)
			assert.Contains(t, err.Error(), fmt.Sprintf("%q; the supported form is file:///absolute/path", rawURL))
		}
	})

	t.Run("missing file", func(t *testing.T) {
		_, err := newJWKSetKeyfunc(t.Context(), slog.New(slog.DiscardHandler), "file://"+filepath.Join(t.TempDir(), "absent.json"))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to read JWK Set file")
	})

	t.Run("invalid JWK Set JSON", func(t *testing.T) {
		bad := filepath.Join(t.TempDir(), "bad.json")
		require.NoError(t, os.WriteFile(bad, []byte("not json"), 0o600))

		_, err := newJWKSetKeyfunc(t.Context(), slog.New(slog.DiscardHandler), "file://"+bad)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to parse JWK Set file")
	})

	t.Run("JWK Set file with no key", func(t *testing.T) {
		empty := filepath.Join(t.TempDir(), "empty.json")
		require.NoError(t, os.WriteFile(empty, []byte(`{"keys":[]}`), 0o600))

		_, err := newJWKSetKeyfunc(t.Context(), slog.New(slog.DiscardHandler), "file://"+empty)
		require.ErrorIs(t, err, errEmptyJWKSet)
	})
}

// newRSAKey returns a fresh RSA key to sign test tokens.
func newRSAKey(t *testing.T) *rsa.PrivateKey {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	return key
}

// rsaJWK returns the public key of key as a JWK with key ID kid, alg RS256 and use sig.
func rsaJWK(t *testing.T, kid string, key *rsa.PrivateKey) jwkset.JWKMarshal {
	t.Helper()

	j, err := jwkset.NewJWKFromKey(key.Public(), jwkset.JWKOptions{
		Metadata: jwkset.JWKMetadataOptions{KID: kid, ALG: jwkset.AlgRS256, USE: jwkset.UseSig},
	})
	require.NoError(t, err)

	return j.Marshal()
}

// jwkSetJSON returns keys encoded as a JWK Set.
func jwkSetJSON(t *testing.T, keys ...jwkset.JWKMarshal) []byte {
	t.Helper()

	b, err := json.Marshal(map[string]any{"keys": keys})
	require.NoError(t, err)

	return b
}

// A token's kid must name a key in the JWK Set. An unknown kid, or one naming
// a key that did not sign the token, is rejected and never verified with
// another key. An empty kid is rejected here because every key in these sets
// has a kid: jwkset matches an empty kid to a key without one. Only a token
// without a kid is tried against every key whose alg matches the token's or is
// unset.
func TestNewJWKSetKeyfuncValidatesKid(t *testing.T) {
	keyA, keyB, unlisted := newRSAKey(t), newRSAKey(t), newRSAKey(t)

	const noKid = "<no kid header>"

	type tokenCase struct {
		name     string
		signer   *rsa.PrivateKey
		kid      string // noKid omits the header.
		accepted bool
		notFound bool // The rejection wraps jwkset.ErrKeyNotFound.
	}

	sets := []struct {
		name  string
		keys  []jwkset.JWKMarshal
		cases []tokenCase
	}{
		{
			// With a lone key, a kid that names no key is still rejected. Some JWKS
			// libraries verify with the lone key whatever the kid says.
			name: "one key",
			keys: []jwkset.JWKMarshal{rsaJWK(t, "A", keyA)},
			cases: []tokenCase{
				{name: "unknown kid", signer: keyA, kid: "ZZZ", notFound: true},
				{name: "empty kid", signer: keyA, kid: "", notFound: true},
			},
		},
		{
			name: "two keys",
			keys: []jwkset.JWKMarshal{rsaJWK(t, "A", keyA), rsaJWK(t, "B", keyB)},
			cases: []tokenCase{
				{name: "kid A, signed by A", signer: keyA, kid: "A", accepted: true},
				{name: "kid B, signed by B", signer: keyB, kid: "B", accepted: true},
				{name: "unknown kid", signer: keyA, kid: "ZZZ", notFound: true},
				{name: "empty kid", signer: keyA, kid: "", notFound: true},
				{name: "kid B, signed by A", signer: keyA, kid: "B"},
				{name: "no kid, signed by A", signer: keyA, kid: noKid, accepted: true},
				{name: "no kid, signed by B", signer: keyB, kid: noKid, accepted: true},
				{name: "no kid, signed by an unlisted key", signer: unlisted, kid: noKid},
			},
		},
	}

	loaders := []struct {
		name string
		url  func(t *testing.T, jwks []byte) string
	}{
		{"file", func(t *testing.T, jwks []byte) string {
			t.Helper()

			path := filepath.Join(t.TempDir(), "jwks.json")
			require.NoError(t, os.WriteFile(path, jwks, 0o600))

			return "file://" + path
		}},
		{"http", func(t *testing.T, jwks []byte) string {
			t.Helper()

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write(jwks)
			}))
			t.Cleanup(srv.Close)

			return srv.URL
		}},
	}

	for _, loader := range loaders {
		t.Run(loader.name, func(t *testing.T) {
			for _, set := range sets {
				t.Run(set.name, func(t *testing.T) {
					jwks := jwkSetJSON(t, set.keys...)

					for _, tc := range set.cases {
						t.Run(tc.name, func(t *testing.T) {
							// A fresh keyfunc per case: over HTTP, an unknown kid triggers a refetch,
							// which the keyfunc allows at once and then once every 5 minutes. A later
							// unknown kid that would wait more than 1 minute for the next refetch fails
							// at once with the rate limiter's error instead of jwkset.ErrKeyNotFound.
							k, err := newJWKSetKeyfunc(t.Context(), slog.New(slog.DiscardHandler), loader.url(t, jwks))
							require.NoError(t, err)

							token := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{})
							if tc.kid != noKid {
								token.Header["kid"] = tc.kid
							}

							signed, err := token.SignedString(tc.signer)
							require.NoError(t, err)

							_, err = jwt.Parse(signed, k.Keyfunc)
							if tc.accepted {
								require.NoError(t, err)

								return
							}

							require.Error(t, err)
							assert.Equal(t, tc.notFound, errors.Is(err, jwkset.ErrKeyNotFound))
						})
					}
				})
			}
		})
	}
}

// A key the identity provider adds to an HTTP JWK Set after the hub loads the
// set is accepted without waiting for the next scheduled refresh. A token
// signed with the new key carries an unknown kid, which triggers a refetch. A
// token with a known kid triggers no refetch.
func TestNewJWKSetKeyfuncAcceptsAddedKey(t *testing.T) {
	keyA, keyB := newRSAKey(t), newRSAKey(t)

	var (
		served   atomic.Pointer[[]byte]
		requests atomic.Int32
	)

	served.Store(new(jwkSetJSON(t, rsaJWK(t, "A", keyA))))

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)

		_, _ = w.Write(*served.Load())
	}))
	t.Cleanup(srv.Close)

	k, err := newJWKSetKeyfunc(t.Context(), slog.New(slog.DiscardHandler), srv.URL)
	require.NoError(t, err)
	require.Equal(t, int32(1), requests.Load(), "loading must fetch the set once")

	served.Store(new(jwkSetJSON(t, rsaJWK(t, "A", keyA), rsaJWK(t, "B", keyB))))

	verify := func(kid string, key *rsa.PrivateKey) error {
		token := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{})
		token.Header["kid"] = kid

		signed, err := token.SignedString(key)
		require.NoError(t, err)

		_, err = jwt.Parse(signed, k.Keyfunc)

		return err
	}

	require.NoError(t, verify("B", keyB))
	require.Equal(t, int32(2), requests.Load(), "the unknown kid must trigger one refetch")

	require.NoError(t, verify("A", keyA))
	assert.Equal(t, int32(2), requests.Load(), "a known kid must not trigger a refetch")
}

// A JWK Set URL whose first fetch fails, or yields no key, must fail
// Provision instead of starting a hub that rejects every token.
func TestJWKSFirstFetchFailureFailsProvision(t *testing.T) {
	t.Run("subscriber", func(t *testing.T) {
		assertJWKSFirstFetchFailureFailsProvision(t, "subscriber", func(url string) string {
			return fmt.Sprintf(`"issuers":[{"identifier":"https://example.com","publisher":{"jwt":{"key":"test-publisher-key","alg":"HS256"}},"subscriber":{"jwks_uri":%q}}]`, url)
		})
	})

	t.Run("publisher", func(t *testing.T) {
		assertJWKSFirstFetchFailureFailsProvision(t, "publisher", func(url string) string {
			return fmt.Sprintf(`"issuers":[{"identifier":"https://example.com","publisher":{"jwks_uri":%q}}]`, url)
		})
	})
}

// assertJWKSFirstFetchFailureFailsProvision validates a hub whose role
// ("publisher" or "subscriber") JWK Set is served by a local server:
// provisioning succeeds when the server answers 200 with a valid set, and
// fails on a 500 or on a 200 whose body holds no key. verifier returns the
// hub's JSON verifier fields for a JWK Set URL.
func assertJWKSFirstFetchFailureFailsProvision(t *testing.T, role string, verifier func(url string) string) {
	t.Helper()

	jwks, err := os.ReadFile("testdata/RS256.jwks.json")
	require.NoError(t, err)

	validate := func(status int, body []byte) error {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(status)
			_, _ = w.Write(body)
		}))
		defer srv.Close()

		raw := fmt.Sprintf(`{"admin":{"disabled":true,"config":{"persist":false}},"apps":{"http":{"servers":{"srv0":{"listen":["127.0.0.1:0"],"automatic_https":{"disable":true},"routes":[{"handle":[{"handler":"mercure","name":"jwks","anonymous":true,"transport":{"name":"local"},%s}]}]}}}}}`, verifier(srv.URL))

		var cfg caddy.Config
		require.NoError(t, json.Unmarshal([]byte(raw), &cfg))

		return caddy.Validate(&cfg)
	}

	require.NoError(t, validate(http.StatusOK, jwks), "the same config with a reachable JWK Set must provision")
	// The fetch failure itself, not only the empty set it would leave, must
	// reach the operator.
	err = validate(http.StatusInternalServerError, jwks)
	require.ErrorContains(t, err, "failed to retrieve "+role+" JWK Set")
	require.ErrorContains(t, err, "invalid HTTP status code: 500")

	for _, body := range []string{`{}`, `{"keys":[]}`, `{"error":"server_error"}`} {
		t.Run("200 "+body, func(t *testing.T) {
			err := validate(http.StatusOK, []byte(body))
			require.ErrorContains(t, err, "failed to retrieve "+role+" JWK Set")
			require.ErrorContains(t, err, errEmptyJWKSet.Error())
		})
	}
}

// keyfunc refreshes a JWK Set every hour unless told otherwise; the hub asks
// for 5 minutes.
func TestJWKSOverride(t *testing.T) {
	t.Parallel()

	o := jwksOverride(slog.New(slog.DiscardHandler), &url.URL{Scheme: "https", Host: "example.com", Path: "/jwks"})

	assert.Equal(t, 5*time.Minute, o.RefreshInterval)
	assert.Equal(t, 10*time.Second, o.HTTPTimeout)
	require.NotNil(t, o.NoErrorReturnFirstHTTPReq)
	assert.False(t, *o.NoErrorReturnFirstHTTPReq)
}

// A failed refresh is logged through the hub's logger at Error, with the URL,
// rather than through slog.Default.
func TestJWKSRefreshFailureLoggedAtError(t *testing.T) {
	jwks, err := os.ReadFile("testdata/RS256.jwks.json")
	require.NoError(t, err)

	var requests atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			_, _ = w.Write(jwks)

			return
		}

		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)

	var buf bytes.Buffer

	m := &Mercure{logger: slog.New(slog.NewJSONHandler(&buf, nil))}

	v, err := m.buildVerifier(t.Context(), VerifierConfig{JWKSURL: srv.URL + "/jwks"}, "subscriber")
	require.NoError(t, err)

	kf, ok := v.(mercure.KeyFunc)
	require.True(t, ok)

	// An unknown kid makes keyfunc refetch the set, which now fails.
	_, err = kf.Keyfunc(&jwt.Token{Header: map[string]any{"kid": "unknown", "alg": "RS256"}, Method: jwt.SigningMethodRS256})
	require.Error(t, err)
	require.Equal(t, int32(2), requests.Load(), "the unknown kid must trigger a refetch")

	var entry map[string]any
	require.NoError(t, json.Unmarshal(buf.Bytes(), &entry), "exactly one log line expected, got %q", buf.String())
	assert.Equal(t, "ERROR", entry["level"])
	assert.Equal(t, srv.URL+"/jwks", entry["jwks_url"])
}

// A refresh cut short because the config is being unloaded (its context
// cancelled) is not logged as a failure.
func TestJWKSRefreshCancelledOnUnloadNotLogged(t *testing.T) {
	jwks, err := os.ReadFile("testdata/RS256.jwks.json")
	require.NoError(t, err)

	var requests atomic.Int32

	refetching := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			_, _ = w.Write(jwks)

			return
		}

		// Hold the refetch until the client gives up.
		close(refetching)
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)

	var buf bytes.Buffer

	m := &Mercure{logger: slog.New(slog.NewJSONHandler(&buf, nil))}

	// configCtx stands for the Provision context, cancelled when Caddy unloads
	// the config.
	configCtx, unload := context.WithCancel(t.Context())
	defer unload()

	v, err := m.buildVerifier(configCtx, VerifierConfig{JWKSURL: srv.URL + "/jwks"}, "subscriber")
	require.NoError(t, err)

	kf, ok := v.(mercure.KeyFunc)
	require.True(t, ok)

	done := make(chan error, 1)

	go func() {
		_, err := kf.Keyfunc(&jwt.Token{Header: map[string]any{"kid": "unknown", "alg": "RS256"}, Method: jwt.SigningMethodRS256})
		done <- err
	}()

	<-refetching
	unload()
	require.Error(t, <-done)

	assert.Empty(t, buf.String(), "a refresh cancelled by the unload must not be logged")
}

var errRefreshFailed = errors.New("connection reset")

// The handler skips only cancellation, seen in the error or in its context;
// any other failure, a timeout included, is logged, with the URL's password
// redacted.
func TestJWKSRefreshErrorHandler(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		ctx    string // "live", "cancelled" or "expired"
		err    error
		logged bool
	}{
		"cancelled error":   {"live", fmt.Errorf("refresh: %w", context.Canceled), false},
		"cancelled context": {"cancelled", errRefreshFailed, false},
		"timed out":         {"expired", fmt.Errorf("refresh: %w", context.DeadlineExceeded), true},
		"failed":            {"live", errRefreshFailed, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()

			switch tc.ctx {
			case "cancelled":
				c, cancel := context.WithCancel(ctx)
				cancel()

				ctx = c
			case "expired":
				c, cancel := context.WithDeadline(ctx, time.Now())
				t.Cleanup(cancel)
				<-c.Done()

				ctx = c
			}

			var buf bytes.Buffer

			u, err := url.Parse("https://user:secret@example.com/jwks")
			require.NoError(t, err)

			// Pass the URL as configured, as keyfunc does.
			handler := jwksOverride(slog.New(slog.NewJSONHandler(&buf, nil)), u).RefreshErrorHandlerFunc(u.String())
			handler(ctx, tc.err)

			if !tc.logged {
				assert.Empty(t, buf.String())

				return
			}

			assert.Contains(t, buf.String(), `"level":"ERROR"`)
			assert.Contains(t, buf.String(), `"jwks_url":"https://user:xxxxx@example.com/jwks"`)
			assert.NotContains(t, buf.String(), "secret")
		})
	}
}

func TestNewJWKSetKeyfuncDoesNotFollowRedirects(t *testing.T) {
	t.Parallel()

	var targetRequests atomic.Int32

	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		targetRequests.Add(1)

		_, _ = w.Write([]byte(`{"keys":[]}`))
	}))
	t.Cleanup(target.Close)

	for _, status := range []int{http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			t.Parallel()

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, target.URL, status)
			}))
			t.Cleanup(server.Close)
			ctx, cancel := context.WithCancel(t.Context())

			defer cancel()
			// Keyfunc can defer an initial fetch error until verification, but
			// it must never send a request to the redirect destination.
			_, _ = newJWKSetKeyfunc(ctx, slog.New(slog.DiscardHandler), server.URL)

			assert.Zero(t, targetRequests.Load())
		})
	}
}

func TestRefuseJWKSetRedirectNamesTarget(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/jwks/", http.StatusMovedPermanently)
	}))
	t.Cleanup(server.Close)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+"/jwks", nil)
	require.NoError(t, err)

	resp, err := (&http.Client{CheckRedirect: refuseJWKSetRedirect}).Do(req)
	if resp != nil {
		_ = resp.Body.Close()
	}

	require.ErrorIs(t, err, errJWKSetRedirect)
	assert.ErrorContains(t, err, server.URL+"/jwks/")
}

// A redirect on the first fetch fails the verifier, naming the refused target,
// rather than starting a hub without keys.
func TestBuildVerifierFailsOnJWKSetRedirect(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/elsewhere", http.StatusFound)
	}))
	t.Cleanup(server.Close)

	m := &Mercure{logger: slog.New(slog.DiscardHandler)}
	ctx, cancel := context.WithCancel(t.Context())

	defer cancel()

	_, err := m.buildVerifier(ctx, VerifierConfig{JWKSURL: server.URL}, "publisher")
	require.ErrorIs(t, err, errJWKSetRedirect)
	require.ErrorContains(t, err, "failed to retrieve publisher JWK Set")
	require.ErrorContains(t, err, server.URL+"/elsewhere")
}

func TestNewJWKSetKeyfuncFetchesDirectHTTPResource(t *testing.T) {
	t.Parallel()

	var requests atomic.Int32

	data, err := os.ReadFile("testdata/RS256.jwks.json")
	require.NoError(t, err)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)

		_, _ = w.Write(data)
	}))
	t.Cleanup(server.Close)
	k, err := newJWKSetKeyfunc(t.Context(), slog.New(slog.DiscardHandler), server.URL)
	require.NoError(t, err)
	assert.NotNil(t, k)
	assert.Positive(t, requests.Load())
}

// TestMultiIssuerPublish exercises per-issuer key binding through the Caddy
// module: two issuers with distinct keys, each verified only with its own key.
func TestMultiIssuerPublish(t *testing.T) {
	tester := caddytest.NewTester(t)
	tester.InitServer(`
	{
		skip_install_trust
		admin localhost:2999
		http_port     9080
		https_port    9443
	}
	localhost:9080 {
		route {
			mercure {
				anonymous
				issuer https://a.example {
					publisher {
						jwt key-a
					}
				}
				issuer https://b.example {
					publisher {
						jwt key-b
					}
				}
				resource_identifier https://example.com/.well-known/mercure
				transport local
			}

			respond 404
		}
	}
	`, "caddyfile")

	mint := func(key []byte, iss string) string {
		token := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
			"iss":                   iss,
			"aud":                   caddyResourceIdentifier,
			"exp":                   time.Now().Add(time.Hour).Unix(),
			"authorization_details": []map[string]any{actionDetail("publish", topicMatch())},
		})
		token.Header["typ"] = "at+jwt"

		s, err := token.SignedString(key)
		require.NoError(t, err)

		return s
	}

	publish := func(tokenStr string) *http.Request {
		body := url.Values{"topic": {"https://example.com/foo"}, "data": {"hi"}}
		req, err := http.NewRequest(http.MethodPost, "http://localhost:9080/.well-known/mercure", strings.NewReader(body.Encode()))
		require.NoError(t, err)
		req.Header.Add("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Add("Authorization", bearerPrefix+tokenStr)

		return req
	}

	// Issuer A signed with key A is accepted.
	resp := tester.AssertResponseCode(publish(mint([]byte("key-a"), "https://a.example")), http.StatusOK)
	require.NoError(t, resp.Body.Close())

	// Issuer A signed with key B is rejected: keys are not pooled across issuers.
	resp = tester.AssertResponseCode(publish(mint([]byte("key-b"), "https://a.example")), http.StatusUnauthorized)
	require.NoError(t, resp.Body.Close())
}

func TestNormalizeJWTPEMKeyRejectsHMAC(t *testing.T) {
	t.Parallel()

	const pem = "-----BEGIN PUBLIC KEY-----\nMIIBIjANBgkq\n-----END PUBLIC KEY-----"

	for _, tc := range []struct {
		name    string
		key     string
		alg     string
		wantAlg string
		wantErr error
	}{
		{name: "raw secret without algorithm defaults to HS256", key: "!ChangeMe!", wantAlg: defaultJWTAlgorithm},
		{name: "raw secret keeps an explicit algorithm", key: "!ChangeMe!", alg: "HS512", wantAlg: "HS512"},
		{name: "PEM key with an asymmetric algorithm", key: pem, alg: "RS256", wantAlg: "RS256"},
		{name: "PEM key without an algorithm", key: pem, wantErr: errPEMKeyMissingAlgorithm},
		{name: "PEM key after a preamble without an algorithm", key: "Bag Attributes\n" + pem, wantErr: errPEMKeyMissingAlgorithm},
		// Left alone here; the verifier refuses it, one check below.
		{name: "PEM key with an HMAC algorithm", key: pem, alg: defaultJWTAlgorithm, wantAlg: defaultJWTAlgorithm},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			c := &JWTConfig{Key: tc.key, Alg: tc.alg}

			err := normalizeJWT(caddy.NewReplacer(), c, "", "publisher")
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				assert.ErrorContains(t, err, "publisher")

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tc.wantAlg, c.Alg)
		})
	}
}

// normalizeJWT passes the pair through, so the verifier is the only check — which
// is what covers a Go embedder configuring it directly.
func TestPEMKeyWithHMACAlgorithmRefusedByVerifier(t *testing.T) {
	t.Parallel()

	c := &JWTConfig{Key: "-----BEGIN PUBLIC KEY-----\nMIIBIjANBgkq\n-----END PUBLIC KEY-----", Alg: defaultJWTAlgorithm}
	require.NoError(t, normalizeJWT(caddy.NewReplacer(), c, "", "publisher"))

	_, err := mercure.NewHub(t.Context(), mercure.WithIssuers([]mercure.Issuer{{
		Identifier: "https://example.com",
		Publisher:  mercure.Static{Key: []byte(c.Key), Algorithm: c.Alg},
	}}))
	require.ErrorIs(t, err, mercure.ErrPEMKeyHMACAlgorithm)
	assert.ErrorContains(t, err, "publisher")
}

// An unset MERCURE_*_JWT_ALG placeholder must not silently turn a PEM key into
// an HMAC secret: the shipped Caddyfile pairs both as placeholders.
func TestNormalizeJWTPEMKeyWithUnsetAlgPlaceholder(t *testing.T) {
	c := &JWTConfig{Key: "-----BEGIN PUBLIC KEY-----\nMIIBIjANBgkq\n-----END PUBLIC KEY-----", Alg: "{env.MERCURE_TEST_UNSET_ALG}"}

	err := normalizeJWT(caddy.NewReplacer(), c, "", "subscriber")
	require.ErrorIs(t, err, errPEMKeyMissingAlgorithm)
	assert.ErrorContains(t, err, "subscriber")
}

func TestUnmarshalCaddyfileRejectsUnknownDirective(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		block   string
		wantErr string
	}{
		{name: "typo of a boolean directive", block: "anonymus", wantErr: `unknown mercure directive "anonymus"`},
		{name: "typo of cors_origins", block: "cors_origin *", wantErr: `unknown mercure directive "cors_origin"`},
		{name: "typo of publish_origins", block: "publish_origin *", wantErr: `unknown mercure directive "publish_origin"`},
		{name: "wholly unknown directive", block: "totally_bogus foo bar", wantErr: `unknown mercure directive "totally_bogus"`},
		// A typo in a security directive that parsed cleanly would fail open.
		{name: "typo of require_claim_header", block: "requre_claim_header groups Group-ID", wantErr: `unknown mercure directive "requre_claim_header"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			d := caddyfile.NewTestDispenser("mercure {\n\t" + tc.block + "\n}")

			require.ErrorContains(t, new(Mercure).UnmarshalCaddyfile(d), tc.wantErr)
		})
	}
}

func TestUnmarshalCaddyfileAcceptsKnownDirectives(t *testing.T) {
	t.Parallel()

	d := caddyfile.NewTestDispenser(`mercure {
		name test
		anonymous
		playground
		debugger
		subscriptions
		write_timeout 1m
		drain_timeout 30s
		dispatch_timeout 5s
		heartbeat 40s
		max_request_body_size 1MB
		cookie_name mercure_access_token
		cors_origins *
		publish_origins *
		public_urls https://example.com
		resource_identifier https://example.com/.well-known/mercure
		topic_matcher_cache 10
		subscriber_list_cache_size 10
		protocol_version_compatibility 8
		issuer https://example.com {
			authorization_server
			publisher {
				jwt !ChangeMe!
			}
			subscriber {
				jwt !ChangeMe!
			}
		}
	}`)

	m := new(Mercure)
	require.NoError(t, m.UnmarshalCaddyfile(d))
	assert.True(t, m.Anonymous)
	assert.Equal(t, []string{"*"}, m.CORSOrigins)
	assert.Len(t, m.Issuers, 1)
	require.NotNil(t, m.DrainTimeout)
	assert.Equal(t, caddy.Duration(30*time.Second), *m.DrainTimeout)
}

func TestNegativeDrainTimeoutRejected(t *testing.T) {
	t.Run("caddyfile", func(t *testing.T) {
		d := caddyfile.NewTestDispenser("mercure {\n\tdrain_timeout -1s\n}")

		require.ErrorContains(t, new(Mercure).UnmarshalCaddyfile(d), "drain_timeout must be >= 0")
	})

	t.Run("json", func(t *testing.T) {
		var cfg caddy.Config
		require.NoError(t, json.Unmarshal([]byte(`{"admin":{"disabled":true},"apps":{"http":{"servers":{"srv":{"listen":["127.0.0.1:0"],"automatic_https":{"disable":true},"routes":[{"handle":[{"handler":"mercure","name":"negative_drain","anonymous":true,"drain_timeout":"-1s","transport":{"name":"local"},"issuers":[{"identifier":"https://example.com","publisher":{"jwt":{"key":"test-publisher-key","alg":"HS256"}}}]}]}]}}}}}`), &cfg))

		require.ErrorContains(t, caddy.Validate(&cfg), mercure.ErrNegativeDrainTimeout.Error())
	})
}

func TestShouldDrainOnStopping(t *testing.T) {
	t.Parallel()

	drain := caddy.Duration(5 * time.Minute)
	zero := caddy.Duration(0)

	for _, tc := range []struct {
		name    string
		exiting bool
		drain   *caddy.Duration
		want    bool
	}{
		{name: "real termination with drain timeout drains", exiting: true, drain: &drain, want: true},
		{name: "config reload never drains", exiting: false, drain: &drain, want: false},
		{name: "termination without drain timeout cancels", exiting: true, drain: nil, want: false},
		{name: "termination with zero drain timeout cancels", exiting: true, drain: &zero, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tc.want, shouldDrainOnStopping(tc.exiting, tc.drain))
		})
	}
}

func TestApplyPlaygroundDefaults(t *testing.T) {
	t.Parallel()

	t.Run("fills unset dev settings", func(t *testing.T) {
		t.Parallel()

		m := Mercure{Playground: true}
		m.applyPlaygroundDefaults()

		assert.True(t, m.Anonymous)
		assert.True(t, m.Subscriptions)
		assert.Equal(t, "mercure_access_token", m.CookieName)
		assert.Equal(t, []string{"*"}, m.CORSOrigins)
		assert.Equal(t, []string{"*"}, m.PublishOrigins)
		require.NotNil(t, m.DrainTimeout)
		assert.Equal(t, caddy.Duration(time.Second), *m.DrainTimeout)
	})

	t.Run("keeps explicit settings", func(t *testing.T) {
		t.Parallel()

		noDrain := caddy.Duration(0)
		m := Mercure{
			Playground:     true,
			CookieName:     "__Host-token",
			CORSOrigins:    []string{"https://example.com"},
			PublishOrigins: []string{"https://example.com"},
			DrainTimeout:   &noDrain,
		}
		m.applyPlaygroundDefaults()

		assert.Equal(t, "__Host-token", m.CookieName)
		assert.Equal(t, []string{"https://example.com"}, m.CORSOrigins)
		assert.Equal(t, []string{"https://example.com"}, m.PublishOrigins)
		assert.Equal(t, &noDrain, m.DrainTimeout)
	})

	t.Run("no-op without playground", func(t *testing.T) {
		t.Parallel()

		m := Mercure{}
		m.applyPlaygroundDefaults()

		assert.False(t, m.Anonymous)
		assert.False(t, m.Subscriptions)
		assert.Empty(t, m.CookieName)
		assert.Nil(t, m.CORSOrigins)
		assert.Nil(t, m.PublishOrigins)
		assert.Nil(t, m.DrainTimeout)
	})
}

func TestLogDrainWait(t *testing.T) {
	t.Parallel()

	noWriteTimeout := caddy.Duration(0)

	for _, tc := range []struct {
		name         string
		writeTimeout *caddy.Duration
		want         string
	}{
		{name: "default write timeout", want: "write_timeout=10m0s"},
		{name: "write timeout disabled closes subscribers at once", writeTimeout: &noWriteTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var buf bytes.Buffer

			m := Mercure{WriteTimeout: tc.writeTimeout, logger: slog.New(slog.NewTextHandler(&buf, nil))}
			m.logDrainWait(t.Context())

			if tc.want == "" {
				assert.Empty(t, buf.String())

				return
			}

			assert.Contains(t, buf.String(), "interrupt again to force quit")
			assert.Contains(t, buf.String(), tc.want)
		})
	}
}

func TestPopulateJWTConfigDefaultsPlaygroundKey(t *testing.T) {
	t.Parallel()

	ctx := caddy.Context{Context: context.Background()}
	discardLogger := slog.New(slog.DiscardHandler)

	t.Run("defaults both roles when nothing is configured", func(t *testing.T) {
		t.Parallel()

		m := &Mercure{
			Playground: true,
			Issuers:    []IssuerConfig{{Identifier: "https://localhost"}},
			logger:     discardLogger,
		}
		require.NoError(t, m.populateJWTConfig(ctx))

		want := JWTConfig{Key: devKeyFallback, Alg: defaultJWTAlgorithm}
		assert.Equal(t, want, m.Issuers[0].Publisher.JWT)
		assert.Equal(t, want, m.Issuers[0].Subscriber.JWT)
	})

	t.Run("an explicit key on either role prevents defaulting", func(t *testing.T) {
		t.Parallel()

		m := &Mercure{
			Playground: true,
			Anonymous:  true, // sidesteps the unrelated missing-subscriber error
			Issuers: []IssuerConfig{{
				Identifier: "https://localhost",
				Publisher:  VerifierConfig{JWT: JWTConfig{Key: "custom-key"}},
			}},
			logger: discardLogger,
		}
		require.NoError(t, m.populateJWTConfig(ctx))

		assert.Equal(t, "custom-key", m.Issuers[0].Publisher.JWT.Key)
		assert.Empty(t, m.Issuers[0].Subscriber.JWT.Key)
	})

	t.Run("no-op without playground", func(t *testing.T) {
		t.Parallel()

		m := &Mercure{Issuers: []IssuerConfig{{Identifier: "https://localhost"}}, logger: discardLogger}
		require.ErrorIs(t, m.populateJWTConfig(ctx), errMissingVerifier)
		assert.Empty(t, m.Issuers[0].Publisher.JWT.Key)
	})

	t.Run("does not guess among several issuers", func(t *testing.T) {
		t.Parallel()

		m := &Mercure{
			Playground: true,
			Issuers: []IssuerConfig{
				{Identifier: "https://a.example.com"},
				{Identifier: "https://b.example.com"},
			},
			logger: discardLogger,
		}
		require.ErrorIs(t, m.populateJWTConfig(ctx), errMissingVerifier)
		assert.Empty(t, m.Issuers[0].Publisher.JWT.Key)
		assert.Empty(t, m.Issuers[1].Publisher.JWT.Key)
	})
}

// Compatibility mode relaxes access-token validation, so a leftover deprecated
// JWT directive must not switch it on by itself.
func TestLegacyJWTDirectivesRequireExplicitCompatibility(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name          string
		mercure       *Mercure
		wantRejection bool
	}{
		{
			name:          "legacy publisher key without compatibility mode",
			mercure:       &Mercure{PublisherJWT: JWTConfig{Key: "!ChangeMe!"}},
			wantRejection: true,
		},
		{
			name:          "legacy subscriber JWK Set without compatibility mode",
			mercure:       &Mercure{SubscriberJWKSURL: "https://example.com/jwks.json"},
			wantRejection: true,
		},
		{
			name:    "legacy publisher key with compatibility mode",
			mercure: &Mercure{PublisherJWT: JWTConfig{Key: "!ChangeMe!"}, ProtocolVersionCompatibility: 8},
		},
		{
			name: "issuer block only",
			mercure: &Mercure{Issuers: []IssuerConfig{{
				Identifier: "https://example.com",
				Publisher:  VerifierConfig{JWT: JWTConfig{Key: "!ChangeMe!"}},
			}}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			err := tc.mercure.checkLegacyVerifiers()
			if !tc.wantRejection {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, errLegacyVerifiersNeedCompatibility)
		})
	}
}

func TestPopulateJWTConfigWarnsAboutWellKnownKey(t *testing.T) {
	t.Parallel()

	for _, playground := range []bool{false, true} {
		var logs bytes.Buffer

		m := &Mercure{
			Playground: playground,
			Issuers: []IssuerConfig{{
				Identifier: "https://localhost",
				Publisher:  VerifierConfig{JWT: JWTConfig{Key: devKeyFallback}},
				Subscriber: VerifierConfig{JWT: JWTConfig{Key: "a-random-subscriber-key-of-32-bytes"}},
			}},
			logger: slog.New(slog.NewTextHandler(&logs, nil)),
		}

		require.NoError(t, m.populateJWTConfig(caddy.Context{Context: context.Background()}))
		assert.Equal(t, !playground, strings.Contains(logs.String(), "development secret"))
	}
}

func TestSubscriptionLimitsCaddyfile(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		args     string
		expected *mercure.SubscriptionLimits
	}{
		{"10 2 3", &mercure.SubscriptionLimits{Total: 10, PerToken: 2, PerClient: 3}},
		{"0 0 0", &mercure.SubscriptionLimits{}},
		{"10 2", nil},
		{"10 -1 3", nil},
		{"10 two 3", nil},
		{"10 2 3 4", nil},
	} {
		t.Run(tc.args, func(t *testing.T) {
			t.Parallel()

			m := new(Mercure)

			err := m.UnmarshalCaddyfile(caddyfile.NewTestDispenser("mercure {\n subscription_limits " + tc.args + "\n}"))
			if tc.expected == nil {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tc.expected, m.SubscriptionLimits)
		})
	}
}

func TestSubscriptionLimitsPartialJSON(t *testing.T) {
	t.Parallel()

	var m Mercure

	require.NoError(t, json.Unmarshal([]byte(`{"subscription_limits":{"total":5000}}`), &m))
	assert.Equal(t, &mercure.SubscriptionLimits{Total: 5000}, m.SubscriptionLimits)
}

func TestSubscriptionLimitsUseCaddyClientIP(t *testing.T) {
	for _, tc := range []struct {
		name, trustedProxies string
		otherClientStatus    int
	}{
		// Behind a trusted proxy, the forwarded address identifies each client.
		{"trusted proxy", "127.0.0.1/32 ::1/128", http.StatusOK},
		// From an untrusted peer, spoofed forwarded addresses are ignored.
		{"untrusted peer", "192.0.2.0/24", http.StatusTooManyRequests},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tester := caddytest.NewTester(t)
			tester.InitServer(fmt.Sprintf(`
			{
				skip_install_trust
				admin localhost:2999
				http_port     9080
				https_port    9443
				servers {
					trusted_proxies static %s
					client_ip_headers X-Forwarded-For
				}
			}

			localhost:9080 {
				route {
					mercure {
						anonymous
						issuer https://example.com {
							publisher {
								jwt !ChangeMe!
							}
						}
						resource_identifier https://example.com/.well-known/mercure
						subscription_limits 0 0 1
						transport local
					}

					respond 404
				}
			}
			`, tc.trustedProxies), "caddyfile")

			subscribe := func(xff string, status int) {
				ctx, cancel := context.WithCancel(t.Context())
				t.Cleanup(cancel)

				req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://localhost:9080/.well-known/mercure?match=https%3A%2F%2Fexample.com%2Ffoo", nil)
				require.NoError(t, err)
				req.Header.Set("X-Forwarded-For", xff)

				resp := tester.AssertResponseCode(req, status)

				t.Cleanup(func() { _ = resp.Body.Close() })
			}

			subscribe("203.0.113.1", http.StatusOK)
			subscribe("203.0.113.1", http.StatusTooManyRequests)
			subscribe("203.0.113.2", tc.otherClientStatus)
		})
	}
}

func TestForwardedOriginFromTrustedProxies(t *testing.T) {
	for _, tc := range []struct {
		name, trustedProxies string
		status               int
	}{
		// Behind a trusted proxy, the forwarded origin is the expected audience.
		{"trusted proxy", "127.0.0.1/32 ::1/128", http.StatusOK},
		// From an untrusted peer, spoofed forwarded headers are ignored.
		{"untrusted peer", "192.0.2.0/24", http.StatusUnauthorized},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tester := caddytest.NewTester(t)
			tester.InitServer(fmt.Sprintf(`
			{
				skip_install_trust
				admin localhost:2999
				http_port     9080
				https_port    9443
				servers {
					trusted_proxies static %s
				}
			}

			localhost:9080 {
				route {
					mercure {
						anonymous
						issuer https://example.com {
							publisher {
								jwt !ChangeMe!
							}
						}
						transport local
					}

					respond 404
				}
			}
			`, tc.trustedProxies), "caddyfile")

			body := url.Values{"topic": {"https://example.com/foo"}, "data": {"bar"}}
			req, err := http.NewRequest(http.MethodPost, "http://localhost:9080/.well-known/mercure", strings.NewReader(body.Encode()))
			require.NoError(t, err)
			req.Header.Add("Content-Type", "application/x-www-form-urlencoded")
			req.Header.Add("Authorization", bearerPrefix+publisherJWT)
			req.Header.Add("X-Forwarded-Proto", "https")
			req.Header.Add("X-Forwarded-Host", "example.com")

			resp := tester.AssertResponseCode(req, tc.status)
			require.NoError(t, resp.Body.Close())
		})
	}
}

func TestForwardedOrigin(t *testing.T) {
	for _, tc := range []struct {
		name, proto, host, wantScheme, wantHost string
	}{
		{"no headers", "", "", "http", "hub:80"},
		{"forwarded", "HTTPS", "example.com:8443", "https", "example.com:8443"},
		{"first of a list", "https, http", "example.com, hub", "https", "example.com"},
		{"invalid proto", "ftp", "", "http", "hub:80"},
		{"host with a path", "", "evil.com/x", "http", "hub:80"},
		{"host with userinfo", "", "user@evil.com", "http", "hub:80"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := http.Header{}
			if tc.proto != "" {
				h.Set("X-Forwarded-Proto", tc.proto)
			}

			if tc.host != "" {
				h.Set("X-Forwarded-Host", tc.host)
			}

			scheme, host := forwardedOrigin(h, "http", "hub:80")
			assert.Equal(t, tc.wantScheme, scheme)
			assert.Equal(t, tc.wantHost, host)
		})
	}
}

func TestForwardedOriginMetadata(t *testing.T) {
	for _, tc := range []struct {
		name, directive, forwardedHost string
		status                         int
		resource                       string
	}{
		{"allowed public URL", "public_urls https://good.example.com", "good.example.com", http.StatusOK, "https://good.example.com/.well-known/mercure"},
		{"disallowed public URL", "public_urls https://good.example.com", "bad.example.com", http.StatusMisdirectedRequest, ""},
		{"pinned resource identifier", "resource_identifier https://pinned.example.com/.well-known/mercure", "good.example.com", http.StatusOK, "https://pinned.example.com/.well-known/mercure"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tester := caddytest.NewTester(t)
			tester.InitServer(fmt.Sprintf(`
			{
				skip_install_trust
				admin localhost:2999
				http_port     9080
				https_port    9443
				servers {
					trusted_proxies static 127.0.0.1/32 ::1/128
				}
			}
			:9080 {
				route {
					mercure {
						issuer https://as.example.com {
							publisher {
								jwt !ChangeMe!
							}
							subscriber {
								jwt !ChangeMe!
							}
						}
						%s
					}

					respond 404
				}
			}
			`, tc.directive), "caddyfile")

			req, _ := http.NewRequest(http.MethodGet, "http://localhost:9080/.well-known/oauth-protected-resource/.well-known/mercure", nil)
			req.Header.Set("X-Forwarded-Proto", "https")
			req.Header.Set("X-Forwarded-Host", tc.forwardedHost)

			resp := tester.AssertResponseCode(req, tc.status)
			defer resp.Body.Close()

			if tc.resource == "" {
				return
			}

			b, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			assert.Contains(t, string(b), `"resource":"`+tc.resource+`"`)
		})
	}
}
