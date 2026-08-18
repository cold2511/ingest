// Package ingest accepts call-completion webhooks and processes them.
package ingest

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/convin/webhook-ingest/internal/stats"
	"github.com/convin/webhook-ingest/internal/store"
)

// recordingWork stands in for downloading and transcoding a recording.
const recordingWork = 50 * time.Millisecond

// recordingTimeout bounds a single recording job so a stuck download cannot
// block shutdown forever.
const recordingTimeout = 5 * time.Second

// Service ingests webhook deliveries.
type Service struct {
	store *store.Store
	cache *stats.Cache
	rdb   *redis.Client
	log   *slog.Logger
	wg    sync.WaitGroup
}

// New builds a Service.
func New(s *store.Store, c *stats.Cache, rdb *redis.Client, log *slog.Logger) *Service {
	return &Service{store: s, cache: c, rdb: rdb, log: log}
}

// Stats returns totals for an account, hydrating the in-memory cache from
// Postgres on a miss so a restart does not report zeros.
func (s *Service) Stats(ctx context.Context, accountID string) (stats.AccountStats, error) {
	if st, ok := s.cache.Lookup(accountID); ok {
		return st, nil
	}
	db, err := s.store.AccountStats(ctx, accountID)
	if err != nil {
		return stats.AccountStats{}, err
	}
	st := stats.AccountStats{
		CallCount:        db.CallCount,
		TotalDurationSec: db.TotalDurationSec,
	}
	if st.CallCount == 0 && st.TotalDurationSec == 0 {
		return st, nil
	}
	s.cache.SeedIfAbsent(accountID, st)
	if got, ok := s.cache.Lookup(accountID); ok {
		return got, nil
	}
	return st, nil
}

// Ingest stores a delivery and kicks off processing. Processing runs
// asynchronously so the provider gets a fast acknowledgement.
func (s *Service) Ingest(ctx context.Context, evt Event) error {
	payload, err := json.Marshal(evt)
	if err != nil {
		return err
	}

	rec := store.Event{
		EventID:      evt.EventID,
		CallID:       evt.CallID,
		AccountID:    evt.AccountID,
		Status:       evt.Status,
		DurationSec:  evt.DurationSec,
		RecordingURL: evt.RecordingURL,
		OccurredAt:   evt.OccurredAt,
		Payload:      payload,
	}

	inserted, err := s.store.ApplyEvent(ctx, rec)
	if err != nil {
		return err
	}
	if !inserted {
		s.log.Info("duplicate delivery ignored", "event_id", evt.EventID)
		return nil
	}

	db, err := s.store.AccountStats(ctx, rec.AccountID)
	if err != nil {
		return err
	}
	s.cache.ReplaceIfNewer(rec.AccountID, stats.AccountStats{
		CallCount:        db.CallCount,
		TotalDurationSec: db.TotalDurationSec,
	})

	if rec.RecordingURL != "" {
		s.enqueueRecording(rec)
	}

	return nil
}

// Recover resumes recording work that was still pending when a previous
// process exited. Safe to call more than once.
func (s *Service) Recover(ctx context.Context) error {
	return s.recoverPending(ctx, "")
}

// RecoverAccount resumes pending recording work for one account. Tests use
// this so parallel packages sharing the database do not steal each other's rows.
func (s *Service) RecoverAccount(ctx context.Context, accountID string) error {
	return s.recoverPending(ctx, accountID)
}

func (s *Service) recoverPending(ctx context.Context, accountID string) error {
	pending, err := s.store.UnprocessedRecordings(ctx)
	if err != nil {
		return err
	}
	n := 0
	for _, rec := range pending {
		if accountID != "" && rec.AccountID != accountID {
			continue
		}
		s.enqueueRecording(rec)
		n++
	}
	if n > 0 {
		s.log.Info("recovered unprocessed recordings", "count", n)
	}
	return nil
}

// Shutdown waits for in-flight recording work to finish, or until ctx ends.
func (s *Service) Shutdown(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Service) enqueueRecording(rec store.Event) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		ctx, cancel := context.WithTimeout(context.Background(), recordingTimeout)
		defer cancel()
		if err := s.processRecording(ctx, rec); err != nil {
			s.log.Error("process recording",
				"call_id", rec.CallID,
				"event_id", rec.EventID,
				"err", err)
		}
	}()
}

// processRecording downloads and transcodes the call recording, then marks
// the call as done.
func (s *Service) processRecording(ctx context.Context, rec store.Event) error {
	time.Sleep(recordingWork)
	return s.store.MarkRecordingProcessed(ctx, rec.CallID)
}
