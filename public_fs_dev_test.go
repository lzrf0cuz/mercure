//go:build dev_ui

package mercure

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDevUIDiskChanges(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("MERCURE_PUBLIC_DIR", dir)
	index := filepath.Join(dir, "index.html")
	require.NoError(t, os.WriteFile(index, []byte("first"), 0o600))

	hub := createAnonymousDummy(t, WithDebugger())
	for _, body := range []string{"first", "edited without rebuilding"} {
		require.NoError(t, os.WriteFile(index, []byte(body), 0o600))

		w := httptest.NewRecorder()
		hub.ServeHTTP(w, httptest.NewRequest(http.MethodGet, defaultDebugURL, nil))
		assert.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, body, w.Body.String())
	}
}

func TestDevUIMissingDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "missing")
	t.Setenv("MERCURE_PUBLIC_DIR", dir)

	var log bytes.Buffer

	logger := slog.New(slog.NewTextHandler(&log, nil))
	handler := http.FileServer(http.FS(publicFS(logger)))
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	assert.Equal(t, http.StatusNotFound, w.Code)
	assert.Contains(t, log.String(), "MERCURE_PUBLIC_DIR not accessible")
}

// The fixture gate refuses case variants of the fixtures directory on any
// host: the directories exist under these names, so a case-sensitive
// filesystem would serve them too.
func TestDevUIFixturesGateIgnoresCase(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("MERCURE_PUBLIC_DIR", dir)

	files := map[string]string{
		"FIXTURES/jwks.json":        "jwks",
		"Fixtures/private-jwk.json": "private",
		"index.html":                "ui",
	}
	for name, body := range files {
		require.NoError(t, os.MkdirAll(filepath.Join(dir, filepath.Dir(name)), 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600))
	}

	hub := createAnonymousDummy(t, WithDebugger())

	w := httptest.NewRecorder()
	hub.ServeHTTP(w, httptest.NewRequest(http.MethodGet, defaultDebugURL, nil))
	require.Equal(t, http.StatusOK, w.Code, "the UI must be served from the temporary directory")
	assert.Equal(t, "ui", w.Body.String(), "the response must be the temporary directory's index")

	for _, path := range []string{"FIXTURES/jwks.json", "Fixtures/private-jwk.json"} {
		w := httptest.NewRecorder()
		hub.ServeHTTP(w, httptest.NewRequest(http.MethodGet, defaultDebugURL+path, nil))
		assert.Equal(t, http.StatusNotFound, w.Code, "%s must not be served", path)
	}
}
