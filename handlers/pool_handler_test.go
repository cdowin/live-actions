package handlers

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func getPool(t *testing.T, h *PoolHandler) PoolResponse {
	t.Helper()
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.GET("/api/pool", h.Get())
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/pool", nil))
	require.Equal(t, http.StatusOK, w.Code)
	var resp PoolResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	return resp
}

func TestPoolDisabledWithoutPath(t *testing.T) {
	resp := getPool(t, NewPoolHandler(""))
	assert.False(t, resp.Enabled)
	assert.Empty(t, resp.Hosts)
}

func TestPoolMissingSnapshot(t *testing.T) {
	resp := getPool(t, NewPoolHandler(filepath.Join(t.TempDir(), "pool.json")))
	assert.True(t, resp.Enabled)
	assert.Contains(t, resp.Error, "no snapshot yet")
	assert.NotNil(t, resp.Hosts)
}

func TestPoolReadsSnapshotAndAge(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pool.json")
	collected := time.Date(2026, 11, 29, 17, 0, 0, 0, time.UTC)
	snap := PoolSnapshot{CollectedAt: collected, Hosts: []PoolHost{{
		Name: "Intel", OK: true, CPUs: 8, MemBytes: 10 << 30, ReservedCPUs: 4, ReservedMemBytes: 8 << 30,
		Containers: []PoolContainer{{Name: "ci-job-loom-1", Repo: "loom", Lane: "default", CPULimit: 2}},
		Dispatch:   []string{"loom: started"},
	}}}
	body, _ := json.Marshal(snap)
	require.NoError(t, os.WriteFile(path, body, 0o600))

	h := NewPoolHandler(path)
	h.now = func() time.Time { return collected.Add(12 * time.Second) }
	resp := getPool(t, h)
	assert.Empty(t, resp.Error)
	assert.InDelta(t, 12, resp.AgeSeconds, 0.01)
	require.Len(t, resp.Hosts, 1)
	assert.Equal(t, "loom", resp.Hosts[0].Containers[0].Repo)
}

func TestPoolRejectsBadSnapshots(t *testing.T) {
	for name, body := range map[string]string{
		"not json":        "{nope",
		"no collected_at": `{"hosts":[]}`,
		"too large":       `{"collected_at":"2026-11-29T17:00:00Z","hosts":[{"name":"` + strings.Repeat("x", maxPoolSnapshotBytes) + `"}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "pool.json")
			require.NoError(t, os.WriteFile(path, []byte(body), 0o600))
			resp := getPool(t, NewPoolHandler(path))
			assert.NotEmpty(t, resp.Error)
			assert.Empty(t, resp.Hosts)
		})
	}
}
