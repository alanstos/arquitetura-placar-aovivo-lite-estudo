// Package fanout publishes every event to Redis Pub/Sub, where the WebServer
// listens to push it to browsers over SSE.
package fanout

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/livestate"
)

// publishOnce runs atomically inside Redis: it publishes the event only if its
// sequence is newer than the last one published for the match.
//
//	KEYS[1] = last published sequence of the match
//	ARGV[1] = sequence, ARGV[2] = event JSON, ARGV[3..] = channels
var publishOnce = redis.NewScript(`
local last = tonumber(redis.call('GET', KEYS[1]) or '0')
if tonumber(ARGV[1]) <= last then
  return 0
end
redis.call('SET', KEYS[1], ARGV[1])
for i = 3, #ARGV do
  redis.call('PUBLISH', ARGV[i], ARGV[2])
end
return 1
`)

// Publisher is the handler of the "redis-pubsub" role.
type Publisher struct {
	rdb *redis.Client
}

// New creates the publisher.
func New(rdb *redis.Client) *Publisher {
	return &Publisher{rdb: rdb}
}

// Handle publishes the canonical event JSON on the match channel and on the
// global channel.
//
// Pub/Sub is fire-and-forget: a message sent while nobody listens is lost, and
// that is fine because a client always starts from the snapshot. Duplicates
// are filtered by the script above; clients also ignore sequences they have.
func (p *Publisher) Handle(ctx context.Context, e events.Event) (bool, error) {
	value, err := events.Marshal(e)
	if err != nil {
		return false, err
	}
	n, err := publishOnce.Run(ctx, p.rdb,
		[]string{livestate.FanoutSequenceKey(e.MatchID)},
		e.Sequence, value, livestate.MatchChannel(e.MatchID), livestate.AllMatchesChannel,
	).Int()
	if err != nil {
		return false, fmt.Errorf("publish: %w", err)
	}
	return n == 1, nil
}
