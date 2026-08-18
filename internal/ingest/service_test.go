package ingest_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/convin/webhook-ingest/internal/store"
	"github.com/convin/webhook-ingest/internal/testutil"
)

// eventJSON builds a well-formed call-completion payload.
func eventJSON(eventID, callID, accountID string) string {
	return fmt.Sprintf(`{
	  "event_id":      %q,
	  "call_id":       %q,
	  "account_id":    %q,
	  "status":        "completed",
	  "duration_sec":  143,
	  "recording_url": "https://recordings.example.com/%s.wav",
	  "occurred_at":   "2026-08-13T09:12:00Z"
	}`, eventID, callID, accountID, callID)
}

func post(t *testing.T, url, body string) *http.Response {
	t.Helper()
	resp, err := http.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func waitProcessed(t *testing.T, st *store.Store, callID string) {
	t.Helper()
	testutil.WaitRecordingProcessed(t, st, callID)
}

func getStats(t *testing.T, baseURL, accountID string) (callCount, duration int64) {
	t.Helper()
	resp, err := http.Get(baseURL + "/accounts/" + accountID + "/stats")
	if err != nil {
		t.Fatalf("get stats: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("stats status %d, want 200", resp.StatusCode)
	}
	var body struct {
		CallCount        int64 `json:"call_count"`
		TotalDurationSec int64 `json:"total_duration_sec"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	return body.CallCount, body.TotalDurationSec
}

func eventCount(t *testing.T, st *store.Store, eventID string) int {
	t.Helper()
	var n int
	row := st.Pool().QueryRow(context.Background(),
		`SELECT count(*) FROM events WHERE event_id = $1`, eventID)
	if err := row.Scan(&n); err != nil {
		t.Fatalf("scan event count: %v", err)
	}
	return n
}

func TestWebhookStoresEventAndCall(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	body := eventJSON(eventID, callID, accountID)
	if resp := post(t, srv.URL+"/webhooks/calls", body); resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}

	exists, err := st.EventExists(ctx, eventID)
	if err != nil {
		t.Fatalf("EventExists: %v", err)
	}
	if !exists {
		t.Fatal("expected the event to be stored")
	}

	var gotAccount string
	row := st.Pool().QueryRow(ctx, `SELECT account_id FROM calls WHERE call_id = $1`, callID)
	if err := row.Scan(&gotAccount); err != nil {
		t.Fatalf("expected a call record for %s: %v", callID, err)
	}
	if gotAccount != accountID {
		t.Fatalf("call belongs to %q, want %q", gotAccount, accountID)
	}
}

func TestDuplicateDeliveryIsIgnored(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	body := eventJSON(eventID, callID, accountID)
	for i := 0; i < 3; i++ {
		if resp := post(t, srv.URL+"/webhooks/calls", body); resp.StatusCode != http.StatusOK {
			t.Fatalf("delivery %d: got %d, want 200", i, resp.StatusCode)
		}
	}

	if n := eventCount(t, st, eventID); n != 1 {
		t.Fatalf("stored %d copies of %s, want 1", n, eventID)
	}

	got, err := st.AccountStats(ctx, accountID)
	if err != nil {
		t.Fatalf("AccountStats: %v", err)
	}
	if got.CallCount != 1 || got.TotalDurationSec != 143 {
		t.Fatalf("durable stats %+v, want CallCount=1 TotalDurationSec=143", got)
	}

	count, duration := getStats(t, srv.URL, accountID)
	if count != 1 || duration != 143 {
		t.Fatalf("cached stats call_count=%d duration=%d, want 1/143", count, duration)
	}
}

func TestConcurrentDuplicateDeliveryIsIdempotent(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)

	body := eventJSON(eventID, callID, accountID)
	const n = 20
	var wg sync.WaitGroup
	codes := make([]int, n)
	errCh := make(chan error, n)
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func(i int) {
			defer wg.Done()
			resp, err := http.Post(srv.URL+"/webhooks/calls", "application/json", strings.NewReader(body))
			if err != nil {
				errCh <- err
				return
			}
			codes[i] = resp.StatusCode
			_ = resp.Body.Close()
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("post: %v", err)
	}

	for i, code := range codes {
		if code != http.StatusOK {
			t.Fatalf("delivery %d: got %d, want 200", i, code)
		}
	}
	if got := eventCount(t, st, eventID); got != 1 {
		t.Fatalf("stored %d copies of %s, want 1", got, eventID)
	}

	got, err := st.AccountStats(context.Background(), accountID)
	if err != nil {
		t.Fatalf("AccountStats: %v", err)
	}
	if got.CallCount != 1 || got.TotalDurationSec != 143 {
		t.Fatalf("durable stats %+v, want CallCount=1 TotalDurationSec=143", got)
	}

	count, duration := getStats(t, srv.URL, accountID)
	if count != 1 || duration != 143 {
		t.Fatalf("cached stats call_count=%d duration=%d, want 1/143", count, duration)
	}
}

func TestRecordingMarkedProcessed(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)

	body := eventJSON(eventID, callID, accountID)
	if resp := post(t, srv.URL+"/webhooks/calls", body); resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}
	waitProcessed(t, st, callID)
}

func TestShutdownWaitsForRecording(t *testing.T) {
	env := testutil.NewEnv(t)
	eventID, callID, accountID := testutil.IDs(t, env.Store)

	body := eventJSON(eventID, callID, accountID)
	if resp := post(t, env.Server.URL+"/webhooks/calls", body); resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := env.Service.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}

	var processed bool
	row := env.Store.Pool().QueryRow(context.Background(),
		`SELECT recording_processed FROM calls WHERE call_id = $1`, callID)
	if err := row.Scan(&processed); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if !processed {
		t.Fatal("expected recording to be processed after shutdown")
	}
}

func TestRecoverUnprocessedRecordings(t *testing.T) {
	env := testutil.NewEnv(t)
	_, callID, accountID := testutil.IDs(t, env.Store)
	ctx := context.Background()

	err := env.Store.UpsertCall(ctx, store.Event{
		CallID: callID, AccountID: accountID, Status: "completed",
		DurationSec: 10, RecordingURL: "https://example.com/" + callID + ".wav",
	})
	if err != nil {
		t.Fatalf("UpsertCall: %v", err)
	}

	if err := env.Service.RecoverAccount(ctx, accountID); err != nil {
		t.Fatalf("RecoverAccount: %v", err)
	}
	waitProcessed(t, env.Store, callID)
}

func TestStatsSurviveCacheMissAfterRestart(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)

	body := eventJSON(eventID, callID, accountID)
	if resp := post(t, srv.URL+"/webhooks/calls", body); resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}

	srv2, _ := testutil.NewServer(t)
	count, duration := getStats(t, srv2.URL, accountID)
	if count != 1 || duration != 143 {
		t.Fatalf("stats after restart call_count=%d duration=%d, want 1/143", count, duration)
	}
}
