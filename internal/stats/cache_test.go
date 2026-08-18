package stats_test

import (
	"sync"
	"testing"

	"github.com/convin/webhook-ingest/internal/stats"
)

func TestCacheRecordAccumulates(t *testing.T) {
	c := stats.NewCache()

	c.Record("acc_1", 30)
	c.Record("acc_1", 12)
	c.Record("acc_2", 5)

	got := c.Get("acc_1")
	if got.CallCount != 2 || got.TotalDurationSec != 42 {
		t.Fatalf("acc_1: got %+v, want CallCount=2 TotalDurationSec=42", got)
	}

	other := c.Get("acc_2")
	if other.CallCount != 1 || other.TotalDurationSec != 5 {
		t.Fatalf("acc_2: got %+v, want CallCount=1 TotalDurationSec=5", other)
	}
}

func TestCacheGetUnknownAccountIsZero(t *testing.T) {
	c := stats.NewCache()
	if got := c.Get("nobody"); got.CallCount != 0 || got.TotalDurationSec != 0 {
		t.Fatalf("got %+v, want zero value", got)
	}
	if _, ok := c.Lookup("nobody"); ok {
		t.Fatal("Lookup should miss for an unknown account")
	}
}

func TestCacheRecordConcurrent(t *testing.T) {
	c := stats.NewCache()
	const n = 100
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			c.Record("acc", 1)
		}()
	}
	wg.Wait()

	got := c.Get("acc")
	if got.CallCount != n || got.TotalDurationSec != n {
		t.Fatalf("got %+v, want CallCount=%d TotalDurationSec=%d", got, n, n)
	}
}

func TestCacheSeedIfAbsentDoesNotOverwrite(t *testing.T) {
	c := stats.NewCache()
	c.Record("acc", 10)
	c.SeedIfAbsent("acc", stats.AccountStats{CallCount: 99, TotalDurationSec: 99})

	got := c.Get("acc")
	if got.CallCount != 1 || got.TotalDurationSec != 10 {
		t.Fatalf("got %+v, want the in-memory value to win", got)
	}
}

func TestCacheReplaceIfNewerRejectsStale(t *testing.T) {
	c := stats.NewCache()
	c.ReplaceIfNewer("acc", stats.AccountStats{CallCount: 2, TotalDurationSec: 20})
	c.ReplaceIfNewer("acc", stats.AccountStats{CallCount: 1, TotalDurationSec: 5})

	got := c.Get("acc")
	if got.CallCount != 2 || got.TotalDurationSec != 20 {
		t.Fatalf("got %+v, want the newer snapshot", got)
	}
}
