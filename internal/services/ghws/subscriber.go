// Package ghws implements a WebSocket-based webhook transport for live-actions.
//
// It mirrors the protocol used by https://github.com/cli/gh-webhook:
//
//  1. Create a webhook on a repo or org via the REST API with name="cli"
//     and active=false. The response includes a one-time ws_url.
//  2. Dial that ws_url over TLS with Authorization: <token>.
//  3. Activate the webhook so GitHub starts emitting deliveries.
//  4. Read JSON frames of the form {"Header": http.Header, "Body": []byte}
//     from the relay, hand the body off to the local Ingester, and write
//     back a JSON ack frame describing the outcome.
//  5. On disconnect (CloseAbnormalClosure / network error) redial with
//     exponential backoff up to maxBackoff.
//
// The relay endpoint is GitHub-managed and undocumented; this transport is
// best suited to development or to single-instance deployments behind NAT
// where a public HTTP endpoint isn't available. Production-scale ingest
// should still use the HTTP path.
package ghws

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/gateixeira/live-actions/pkg/metrics"
	"github.com/gorilla/websocket"
	"go.uber.org/zap"
)

// Ingester is the seam between this transport and the rest of the system.
// In production it is satisfied by *handlers.WebhookHandler.Ingest, but the
// package itself only depends on the function signature so it can be tested
// against a fake.
type Ingester interface {
	Ingest(eventType, deliveryID string, body []byte) IngestResult
}

// IngestResult mirrors handlers.IngestResult to avoid an import cycle.
type IngestResult struct {
	Status  int
	Message string
}

// Config describes a single relay subscription. Either Repo or Org must be
// non-empty; the rest have sensible defaults.
type Config struct {
	// Token is a GitHub PAT or OAuth token with admin:repo_hook (Repo) or
	// admin:org_hook (Org) scope.
	Token string
	// Host is the GitHub API host. Use "github.com" for github.com, or a
	// GHES hostname.
	Host string
	// Repo is "owner/repo". Mutually exclusive with Org and Enterprise.
	Repo string
	// Org is "org-name". Mutually exclusive with Repo and Enterprise.
	Org string
	// Enterprise is the enterprise slug. Mutually exclusive with Repo and
	// Org. Note: GitHub's relay support for enterprise-level hooks is not
	// exercised by the upstream `gh webhook` CLI, so behaviour here is
	// best-effort and may require an account that has the relay feature
	// enabled at the enterprise level.
	Enterprise string
	// Events are the webhook event types to subscribe to. Use ["*"] for all.
	Events []string
	// Secret is the webhook signing secret. When set, every relay frame must
	// carry a matching X-Hub-Signature-256 or it is rejected, the same check
	// the HTTP endpoint applies.
	Secret string
}

const (
	// maxFrameBytes caps one relay frame. GitHub caps payloads at 25 MB and
	// the relay base64-encodes the body, so 40 MB leaves room for that.
	maxFrameBytes = 40 << 20
	// pingEvery and readTimeout keep a dead socket from hanging forever:
	// a ping goes out every pingEvery, and the read fails if neither a frame
	// nor a pong arrives within readTimeout.
	pingEvery   = 30 * time.Second
	readTimeout = 90 * time.Second
)

// Validate returns an error if the configuration is unusable.
func (c *Config) Validate() error {
	if c.Token == "" {
		return errors.New("GitHub token is required")
	}
	set := 0
	if c.Repo != "" {
		set++
	}
	if c.Org != "" {
		set++
	}
	if c.Enterprise != "" {
		set++
	}
	if set == 0 {
		return errors.New("one of Repo, Org, or Enterprise is required")
	}
	if set > 1 {
		return errors.New("only one of Repo, Org, or Enterprise may be set")
	}
	if len(c.Events) == 0 {
		return errors.New("at least one event type is required")
	}
	if c.Host == "" {
		c.Host = "github.com"
	}
	return nil
}

// apiBase returns the REST API base for the configured host. Tests can
// override this by setting Subscriber.apiBaseOverride.
func (s *Subscriber) apiBase() string {
	if s.apiBaseOverride != "" {
		return s.apiBaseOverride
	}
	return s.cfg.apiBase()
}

// apiBase returns the REST API base for the configured host. Three shapes
// are supported:
//
//   - github.com           → https://api.github.com           (public GitHub)
//   - <customer>.ghe.com   → https://api.<customer>.ghe.com   (Enterprise Cloud with data residency)
//   - everything else      → https://<host>/api/v3            (GitHub Enterprise Server)
func (c *Config) apiBase() string {
	switch {
	case c.Host == "github.com":
		return "https://api.github.com"
	case strings.HasSuffix(c.Host, ".ghe.com"):
		return "https://api." + c.Host
	default:
		return "https://" + c.Host + "/api/v3"
	}
}

// Subscriber owns the lifecycle of one relay subscription.
type Subscriber struct {
	cfg      Config
	ingester Ingester

	httpClient *http.Client
	dialer     *websocket.Dialer

	// apiBaseOverride, when non-empty, replaces the GitHub REST base URL.
	// Tests use this to point at an httptest server.
	apiBaseOverride string

	// Tunable retry/backoff knobs for tests.
	initialBackoff time.Duration
	maxBackoff     time.Duration

	// ledger, when set, records each hook so a later start can sweep it.
	ledger *Ledger

	pingEvery   time.Duration
	readTimeout time.Duration
}

// SetLedger records every hook this subscriber creates in l.
func (s *Subscriber) SetLedger(l *Ledger) { s.ledger = l }

// NewSubscriber returns a ready-to-Run subscriber. cfg is validated and
// normalised; an error is returned only if cfg is invalid.
func NewSubscriber(cfg Config, ingester Ingester) (*Subscriber, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &Subscriber{
		cfg:            cfg,
		ingester:       ingester,
		httpClient:     &http.Client{Timeout: 30 * time.Second},
		dialer:         websocket.DefaultDialer,
		initialBackoff: 1 * time.Second,
		maxBackoff:     60 * time.Second,
		pingEvery:      pingEvery,
		readTimeout:    readTimeout,
	}, nil
}

// Run blocks until ctx is cancelled. It creates a hook, opens the WebSocket,
// reads frames, and dispatches them to Ingester. On disconnect it retries
// with exponential backoff. Each redial creates a fresh hook (the relay
// ws_url is single-use) and the previous hook is best-effort deleted.
func (s *Subscriber) Run(ctx context.Context) error {
	backoff := s.initialBackoff
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		err := s.runOnce(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil {
			// runOnce only returns nil on a clean close; treat as exit.
			return nil
		}

		logger.Logger.Warn("WebSocket subscriber disconnected; will retry",
			zap.Duration("backoff", backoff),
			zap.Error(err))

		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		backoff *= 2
		if backoff > s.maxBackoff {
			backoff = s.maxBackoff
		}
	}
}

// runOnce performs a single create-hook → dial → read-loop cycle. It returns
// nil only on a websocket.CloseNormalClosure; any other condition is wrapped
// and returned for the caller to back off and retry.
func (s *Subscriber) runOnce(ctx context.Context) error {
	hook, err := s.createHook(ctx)
	if err != nil {
		return fmt.Errorf("create hook: %w", err)
	}
	if err := s.ledger.Add(hook.URL); err != nil {
		logger.Logger.Warn("Could not record relay hook; a crash would leave it behind",
			zap.String("repo", s.cfg.Repo), zap.Error(err))
	}
	defer s.deleteHook(context.Background(), hook)

	conn, _, err := s.dialer.DialContext(ctx, hook.WsURL, http.Header{
		"Authorization": []string{s.cfg.Token},
	})
	if err != nil {
		return fmt.Errorf("dial relay: %w", err)
	}
	defer conn.Close()

	if err := s.activateHook(ctx, hook); err != nil {
		return fmt.Errorf("activate hook: %w", err)
	}

	logger.Logger.Info("WebSocket subscriber connected to GitHub relay",
		zap.String("repo", s.cfg.Repo),
		zap.String("org", s.cfg.Org),
		zap.String("enterprise", s.cfg.Enterprise),
		zap.Int("hook_id", hook.ID))

	conn.SetReadLimit(maxFrameBytes)
	extend := func() { _ = conn.SetReadDeadline(time.Now().Add(s.readTimeout)) }
	extend()
	conn.SetPongHandler(func(string) error { extend(); return nil })

	// Tear the connection down when ctx is cancelled, and ping so a silent
	// relay is noticed. WriteControl is safe alongside WriteJSON.
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		ping := time.NewTicker(s.pingEvery)
		defer ping.Stop()
		for {
			select {
			case <-ctx.Done():
				_ = conn.Close()
				return
			case <-stop:
				return
			case <-ping.C:
				_ = conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(10*time.Second))
			}
		}
	}()

	for {
		var frame wsFrame
		if err := conn.ReadJSON(&frame); err != nil {
			if websocket.IsCloseError(err, websocket.CloseNormalClosure) {
				return nil
			}
			return fmt.Errorf("read frame: %w", err)
		}
		extend()

		header := http.Header(frame.Header)
		eventType := header.Get("X-GitHub-Event")
		deliveryID := header.Get("X-GitHub-Delivery")
		var result IngestResult
		if s.cfg.Secret != "" && !validSignature(s.cfg.Secret, frame.Body, header.Get("X-Hub-Signature-256")) {
			logger.Logger.Warn("Rejected relay delivery with a missing or bad signature",
				zap.String("repo", s.cfg.Repo), zap.String("delivery_id", deliveryID))
			result = IngestResult{Status: http.StatusUnauthorized, Message: "invalid signature"}
		} else {
			result = s.ingester.Ingest(eventType, deliveryID, frame.Body)
		}

		metrics.GetRegistry().WebhookEventsTotal.
			WithLabelValues(eventType, "ws_"+wsOutcome(result.Status)).Inc()

		ack := wsAck{
			Status: result.Status,
			Body:   []byte(result.Message),
		}
		if err := conn.WriteJSON(ack); err != nil {
			return fmt.Errorf("write ack: %w", err)
		}
	}
}

// wsFrame matches the JSON shape pushed down by the relay. The relay encodes
// http.Header as a map[string][]string, which decodes cleanly into this type.
type wsFrame struct {
	Header map[string][]string `json:"Header"`
	Body   []byte              `json:"Body"`
}

// wsAck is what we write back per frame. The relay forwards Status to GitHub
// so deliveries appear in the repo's hook log with the right status code.
type wsAck struct {
	Status int                 `json:"Status"`
	Header map[string][]string `json:"Header,omitempty"`
	Body   []byte              `json:"Body,omitempty"`
}

// validSignature checks GitHub's "sha256=<hex>" HMAC of body in constant time.
func validSignature(secret string, body []byte, header string) bool {
	got, ok := strings.CutPrefix(header, "sha256=")
	if !ok {
		return false
	}
	sig, err := hex.DecodeString(got)
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return hmac.Equal(sig, mac.Sum(nil))
}

func wsOutcome(status int) string {
	switch {
	case status >= 200 && status < 300:
		return "accepted"
	case status == http.StatusServiceUnavailable:
		return "queue_full"
	default:
		return "rejected"
	}
}

// hookResponse is the subset of the create-hook response we need.
type hookResponse struct {
	ID    int    `json:"id"`
	URL   string `json:"url"`
	WsURL string `json:"ws_url"`
}

// hookConfig is the JSON sub-object for the GitHub hook config.
type hookConfig struct {
	ContentType string `json:"content_type"`
	InsecureSSL string `json:"insecure_ssl"`
	URL         string `json:"url,omitempty"`
	Secret      string `json:"secret,omitempty"`
}

type createHookRequest struct {
	Name   string     `json:"name"`
	Events []string   `json:"events"`
	Active bool       `json:"active"`
	Config hookConfig `json:"config"`
}

func (s *Subscriber) hookPath() string {
	switch {
	case s.cfg.Enterprise != "":
		return "/enterprises/" + s.cfg.Enterprise + "/hooks"
	case s.cfg.Org != "":
		return "/orgs/" + s.cfg.Org + "/hooks"
	default:
		return "/repos/" + s.cfg.Repo + "/hooks"
	}
}

// createHook posts a new dev webhook and returns the relay coordinates.
// The hook is created with active=false so we can finish wiring up the
// WebSocket before GitHub starts delivering.
func (s *Subscriber) createHook(ctx context.Context) (*hookResponse, error) {
	body, _ := json.Marshal(createHookRequest{
		Name:   "cli",
		Events: s.cfg.Events,
		Active: false,
		Config: hookConfig{
			ContentType: "json",
			InsecureSSL: "0",
			Secret:      s.cfg.Secret,
		},
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		s.apiBase()+s.hookPath(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	s.applyAuth(req)
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		b, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("create hook: %s: %s", resp.Status, strings.TrimSpace(string(b)))
	}
	var hr hookResponse
	if err := json.NewDecoder(resp.Body).Decode(&hr); err != nil {
		return nil, fmt.Errorf("decode hook response: %w", err)
	}
	if hr.WsURL == "" {
		return nil, errors.New("create hook: response missing ws_url; the relay feature may not be enabled for this account")
	}
	return &hr, nil
}

// activateHook flips the hook's active flag once the WebSocket is connected.
func (s *Subscriber) activateHook(ctx context.Context, hook *hookResponse) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, hook.URL,
		strings.NewReader(`{"active": true}`))
	if err != nil {
		return err
	}
	s.applyAuth(req)
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("activate hook: %s: %s", resp.Status, strings.TrimSpace(string(b)))
	}
	return nil
}

// deleteHook removes the hook and, once it is gone, its ledger entry. A hook
// that could not be deleted stays in the ledger for the next start to sweep.
func (s *Subscriber) deleteHook(ctx context.Context, hook *hookResponse) {
	if hook == nil || hook.URL == "" {
		return
	}
	if deleteHookURL(ctx, s.httpClient, s.cfg.Token, hook.URL) {
		_ = s.ledger.Remove(hook.URL)
	}
}

func (s *Subscriber) applyAuth(req *http.Request) { setAPIHeaders(req, s.cfg.Token) }

// setAPIHeaders sets REST auth. REST calls need the "Bearer" prefix; the
// WebSocket dial uses the bare token because that is what the relay expects.
func setAPIHeaders(req *http.Request, token string) {
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
}
