package ghws

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func sign(secret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func TestValidSignature(t *testing.T) {
	t.Parallel()
	body := []byte(`{"action":"queued"}`)
	if !validSignature("s3cret", body, sign("s3cret", body)) {
		t.Error("a correct signature was rejected")
	}
	for name, header := range map[string]string{
		"missing":      "",
		"wrong secret": sign("other", body),
		"sha1 only":    "sha1=abc",
		"not hex":      "sha256=zz",
		"other body":   sign("s3cret", []byte("{}")),
	} {
		if validSignature("s3cret", body, header) {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestLedgerAddRemove(t *testing.T) {
	t.Parallel()
	l := NewLedger(filepath.Join(t.TempDir(), "relay-hooks.json"))
	if urls, err := l.URLs(); err != nil || len(urls) != 0 {
		t.Fatalf("empty ledger = %v, %v", urls, err)
	}
	_ = l.Add("https://api.github.com/repos/o/a/hooks/1")
	_ = l.Add("https://api.github.com/repos/o/b/hooks/2")
	_ = l.Remove("https://api.github.com/repos/o/a/hooks/1")
	urls, _ := NewLedger(l.path).URLs() // a fresh reader sees the file
	if len(urls) != 1 || urls[0] != "https://api.github.com/repos/o/b/hooks/2" {
		t.Fatalf("URLs = %v", urls)
	}
	var nilLedger *Ledger
	if err := nilLedger.Add("x"); err != nil {
		t.Errorf("nil ledger Add = %v", err)
	}
}

func TestSweepLeftoverHooks(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete || r.Header.Get("Authorization") != "Bearer tok" {
			http.Error(w, "bad", http.StatusBadRequest)
			return
		}
		switch r.URL.Path {
		case "/repos/o/r/hooks/5":
			w.WriteHeader(http.StatusNoContent)
		case "/repos/o/r/hooks/6":
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	l := NewLedger(filepath.Join(t.TempDir(), "relay-hooks.json"))
	for _, u := range []string{srv.URL + "/repos/o/r/hooks/5", srv.URL + "/repos/o/r/hooks/6",
		srv.URL + "/repos/o/r/hooks/7", "https://evil.example/repos/o/r/hooks/8"} {
		_ = l.Add(u)
	}
	// apiBase for a GHES-style host is https://<host>/api/v3, so point the
	// config at the test server through a host whose base matches its URL.
	cfg := Config{Token: "tok"}
	gone := sweepWithBase(context.Background(), cfg, srv.URL, l, srv.Client())
	if gone != 2 {
		t.Errorf("deleted %d, want 2 (204 and 404)", gone)
	}
	urls, _ := l.URLs()
	if len(urls) != 1 || urls[0] != srv.URL+"/repos/o/r/hooks/7" {
		t.Errorf("ledger after sweep = %v, want only the hook that failed", urls)
	}
}

// TestSubscriber_RelaySignaturesAndLedger checks a relay frame without a
// valid signature is refused with 401 and never ingested, a signed one is
// ingested, and the hook is in the ledger while connected and gone after.
func TestSubscriber_RelaySignaturesAndLedger(t *testing.T) {
	t.Parallel()
	const secret = "s3cret"
	ledgerPath := filepath.Join(t.TempDir(), "relay-hooks.json")
	activated := make(chan struct{})
	acks := make(chan wsAck, 2)
	var srvURL string

	mux := http.NewServeMux()
	mux.HandleFunc("/repos/o/r/hooks", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id": 9, "url": srvURL + "/repos/o/r/hooks/9", "ws_url": "ws" + srvURL[len("http"):] + "/ws"})
	})
	mux.HandleFunc("/repos/o/r/hooks/9", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPatch {
			close(activated)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		c, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		<-activated
		if b, _ := os.ReadFile(ledgerPath); len(b) < 3 {
			t.Errorf("hook not in the ledger while connected: %q", b)
		}
		body := []byte(`{"action":"queued"}`)
		for _, sig := range []string{"", sign(secret, body)} {
			h := map[string][]string{"X-Github-Event": {"workflow_job"}, "X-Github-Delivery": {"d"}}
			if sig != "" {
				h["X-Hub-Signature-256"] = []string{sig}
			}
			_ = c.WriteJSON(wsFrame{Header: h, Body: body})
			var ack wsAck
			if err := c.ReadJSON(&ack); err != nil {
				t.Errorf("read ack: %v", err)
				return
			}
			acks <- ack
		}
		_ = c.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	srvURL = srv.URL

	ing := &fakeIngester{result: IngestResult{Status: 202, Message: "ok"}}
	sub, err := NewSubscriber(Config{Token: "tok", Repo: "o/r", Events: []string{"workflow_job"}, Secret: secret}, ing)
	if err != nil {
		t.Fatal(err)
	}
	sub.apiBaseOverride = srv.URL
	sub.httpClient = srv.Client()
	sub.SetLedger(NewLedger(ledgerPath))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := sub.Run(ctx); err != nil {
		t.Fatalf("Run = %v", err)
	}
	if a := <-acks; a.Status != http.StatusUnauthorized {
		t.Errorf("unsigned frame ack = %d, want 401", a.Status)
	}
	if a := <-acks; a.Status != 202 {
		t.Errorf("signed frame ack = %d, want 202", a.Status)
	}
	if len(ing.calls) != 1 {
		t.Errorf("ingested %d frames, want 1 (the signed one)", len(ing.calls))
	}
	if urls, _ := NewLedger(ledgerPath).URLs(); len(urls) != 0 {
		t.Errorf("ledger after clean close = %v, want empty", urls)
	}
}

// TestSubscriber_ReadTimeout checks a relay that goes silent and ignores
// pings makes runOnce fail instead of hanging forever.
func TestSubscriber_ReadTimeout(t *testing.T) {
	t.Parallel()
	var srvURL string
	mux := http.NewServeMux()
	mux.HandleFunc("/repos/o/r/hooks", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id": 3, "url": srvURL + "/repos/o/r/hooks/3", "ws_url": "ws" + srvURL[len("http"):] + "/ws"})
	})
	mux.HandleFunc("/repos/o/r/hooks/3", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		c, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		time.Sleep(2 * time.Second) // never reads, so never answers a ping
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	srvURL = srv.URL

	sub, _ := NewSubscriber(Config{Token: "tok", Repo: "o/r", Events: []string{"*"}}, &fakeIngester{})
	sub.apiBaseOverride = srv.URL
	sub.httpClient = srv.Client()
	sub.pingEvery = 50 * time.Millisecond
	sub.readTimeout = 200 * time.Millisecond

	start := time.Now()
	err := sub.runOnce(context.Background())
	if err == nil {
		t.Fatal("runOnce returned nil on a silent relay")
	}
	if time.Since(start) > 1500*time.Millisecond {
		t.Errorf("runOnce took %v; the read deadline did not fire", time.Since(start))
	}
}
