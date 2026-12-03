package idempotency

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

type Store struct {
	rdb *redis.Client
}

func NewStore(rdb *redis.Client) *Store { return &Store{rdb: rdb} }

func (s *Store) IsProcessed(ctx context.Context, jobID string) (bool, error) {
	n, err := s.rdb.Exists(ctx, "job:done:"+jobID).Result()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

func (s *Store) MarkProcessed(ctx context.Context, jobID string, ttl time.Duration) error {
	return s.rdb.Set(ctx, "job:done:"+jobID, "1", ttl).Err()
}
