package ghws

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/gateixeira/live-actions/pkg/logger"
	"go.uber.org/zap"
)

// Ledger records the API URL of every relay hook this process creates, so a
// later start can delete hooks a crash, OOM kill or SIGKILL left behind.
// GitHub gives relay hooks no name of their own ("cli"), so a hook's URL in this
// file is the only safe proof that we made it.
type Ledger struct {
	mu   sync.Mutex
	path string
}

// NewLedger returns a ledger stored at path. The file is created on first Add.
func NewLedger(path string) *Ledger { return &Ledger{path: path} }

func (l *Ledger) load() (map[string]struct{}, error) {
	set := map[string]struct{}{}
	b, err := os.ReadFile(l.path)
	if errors.Is(err, fs.ErrNotExist) {
		return set, nil
	}
	if err != nil {
		return nil, err
	}
	var urls []string
	if err := json.Unmarshal(b, &urls); err != nil {
		return nil, err
	}
	for _, u := range urls {
		set[u] = struct{}{}
	}
	return set, nil
}

func (l *Ledger) save(set map[string]struct{}) error {
	urls := make([]string, 0, len(set))
	for u := range set {
		urls = append(urls, u)
	}
	sort.Strings(urls)
	b, _ := json.Marshal(urls)
	tmp, err := os.CreateTemp(filepath.Dir(l.path), ".relay-hooks-")
	if err != nil {
		return err
	}
	if _, err := tmp.Write(b); err != nil {
		tmp.Close()
		os.Remove(tmp.Name())
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmp.Name())
		return err
	}
	return os.Rename(tmp.Name(), l.path)
}

func (l *Ledger) update(fn func(map[string]struct{})) error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	set, err := l.load()
	if err != nil {
		return err
	}
	fn(set)
	return l.save(set)
}

// Add records a hook URL.
func (l *Ledger) Add(url string) error {
	return l.update(func(s map[string]struct{}) { s[url] = struct{}{} })
}

// Remove forgets a hook URL.
func (l *Ledger) Remove(url string) error {
	return l.update(func(s map[string]struct{}) { delete(s, url) })
}

// URLs lists the recorded hook URLs.
func (l *Ledger) URLs() ([]string, error) {
	if l == nil {
		return nil, nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	set, err := l.load()
	if err != nil {
		return nil, err
	}
	urls := make([]string, 0, len(set))
	for u := range set {
		urls = append(urls, u)
	}
	sort.Strings(urls)
	return urls, nil
}

// SweepLeftoverHooks deletes every hook in the ledger and returns how many are
// gone. Only URLs under apiBase are touched, so an edited ledger cannot send
// the token to another host. A 404 counts as gone. Failures stay in the ledger
// for the next start and are logged.
func SweepLeftoverHooks(ctx context.Context, cfg Config, ledger *Ledger, client *http.Client) int {
	if cfg.Host == "" {
		cfg.Host = "github.com"
	}
	return sweepWithBase(ctx, cfg, cfg.apiBase(), ledger, client)
}

func sweepWithBase(ctx context.Context, cfg Config, apiBase string, ledger *Ledger, client *http.Client) int {
	urls, err := ledger.URLs()
	if err != nil {
		logger.Logger.Warn("Relay hook ledger unreadable; leftover hooks not swept", zap.Error(err))
		return 0
	}
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	base := apiBase + "/"
	gone := 0
	for _, u := range urls {
		if !strings.HasPrefix(u, base) {
			logger.Logger.Warn("Ignoring relay hook ledger entry outside the API host", zap.String("url", u))
			_ = ledger.Remove(u)
			continue
		}
		if deleteHookURL(ctx, client, cfg.Token, u) {
			_ = ledger.Remove(u)
			gone++
		}
	}
	if len(urls) > 0 {
		logger.Logger.Info("Swept relay hooks left by an earlier run",
			zap.Int("found", len(urls)), zap.Int("deleted", gone))
	}
	return gone
}

// deleteHookURL deletes one hook and reports whether it is gone (2xx or 404).
func deleteHookURL(ctx context.Context, client *http.Client, token, url string) bool {
	dctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(dctx, http.MethodDelete, url, nil)
	if err != nil {
		logger.Logger.Warn("Delete relay hook: bad request", zap.String("url", url), zap.Error(err))
		return false
	}
	setAPIHeaders(req, token)
	resp, err := client.Do(req)
	if err != nil {
		logger.Logger.Warn("Delete relay hook failed", zap.String("url", url), zap.Error(err))
		return false
	}
	resp.Body.Close()
	if resp.StatusCode/100 == 2 || resp.StatusCode == http.StatusNotFound {
		return true
	}
	logger.Logger.Warn("Delete relay hook refused", zap.String("url", url), zap.Int("status", resp.StatusCode))
	return false
}
