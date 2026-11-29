package handlers

import (
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"os"
	"time"

	"github.com/gin-gonic/gin"
)

// maxPoolSnapshotBytes caps how much of the snapshot file is read.
const maxPoolSnapshotBytes = 1 << 20

// PoolContainer is one job container on a runner host.
type PoolContainer struct {
	Name          string  `json:"name"`
	Repo          string  `json:"repo"`
	Lane          string  `json:"lane"`
	StartedAt     string  `json:"started_at"`
	CPUPercent    float64 `json:"cpu_percent"`
	MemUsedBytes  int64   `json:"mem_used_bytes"`
	CPULimit      float64 `json:"cpu_limit"`
	MemLimitBytes int64   `json:"mem_limit_bytes"`
}

// PoolHost is one self-hosted runner machine.
type PoolHost struct {
	Name             string          `json:"name"`
	OK               bool            `json:"ok"`
	Error            string          `json:"error,omitempty"`
	CPUs             float64         `json:"cpus"`
	MemBytes         int64           `json:"mem_bytes"`
	ReservedCPUs     float64         `json:"reserved_cpus"`
	ReservedMemBytes int64           `json:"reserved_mem_bytes"`
	Containers       []PoolContainer `json:"containers"`
	Dispatch         []string        `json:"dispatch"`
}

// PoolSnapshot is the file the collector writes.
type PoolSnapshot struct {
	CollectedAt time.Time  `json:"collected_at"`
	Hosts       []PoolHost `json:"hosts"`
}

// PoolResponse is what GET /api/pool returns.
type PoolResponse struct {
	Enabled     bool       `json:"enabled"`
	Error       string     `json:"error,omitempty"`
	CollectedAt *time.Time `json:"collected_at,omitempty"`
	AgeSeconds  float64    `json:"age_seconds"`
	Hosts       []PoolHost `json:"hosts"`
}

// PoolHandler serves the runner-host snapshot written by scripts/pool_collector.py.
type PoolHandler struct {
	path string
	now  func() time.Time
}

func NewPoolHandler(path string) *PoolHandler {
	return &PoolHandler{path: path, now: time.Now}
}

func (h *PoolHandler) Get() gin.HandlerFunc {
	return func(c *gin.Context) {
		c.JSON(http.StatusOK, h.read())
	}
}

func (h *PoolHandler) read() PoolResponse {
	resp := PoolResponse{Enabled: h.path != "", Hosts: []PoolHost{}}
	if !resp.Enabled {
		return resp
	}
	f, err := os.Open(h.path)
	if errors.Is(err, fs.ErrNotExist) {
		resp.Error = "no snapshot yet: is the pool collector running?"
		return resp
	}
	if err != nil {
		resp.Error = "pool snapshot unreadable"
		return resp
	}
	defer f.Close()

	var snap PoolSnapshot
	if err := json.NewDecoder(io.LimitReader(f, maxPoolSnapshotBytes)).Decode(&snap); err != nil {
		resp.Error = "pool snapshot is not valid JSON"
		return resp
	}
	if snap.CollectedAt.IsZero() {
		resp.Error = "pool snapshot has no collected_at"
		return resp
	}
	resp.CollectedAt = &snap.CollectedAt
	resp.AgeSeconds = h.now().Sub(snap.CollectedAt).Seconds()
	if snap.Hosts != nil {
		resp.Hosts = snap.Hosts
	}
	return resp
}
