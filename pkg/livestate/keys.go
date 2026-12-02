// Package livestate defines the live data kept in Redis: the per-match snapshot,
// the Redis key names and the Pub/Sub channel names.
//
// It is a read contract between the consumers (writers) and the WebServer
// (reader), so it lives in pkg/ next to the event contract. It has no Redis
// dependency: only types, pure functions and names.
package livestate

// SnapshotKey is the Redis key (string, JSON) holding the snapshot of a match.
func SnapshotKey(matchID string) string { return "match:" + matchID + ":snapshot" }

// LiveMatchesKey is the Redis set with the IDs of matches in progress.
const LiveMatchesKey = "matches:live"

// FanoutSequenceKey is the Redis key with the last sequence published to Pub/Sub
// for a match. The fan-out consumer uses it to avoid republishing duplicates.
func FanoutSequenceKey(matchID string) string { return "match:" + matchID + ":fanout_seq" }

// MatchChannel is the Pub/Sub channel with every event of one match (used by SSE).
func MatchChannel(matchID string) string { return "match:" + matchID }

// AllMatchesChannel is the Pub/Sub channel with every event of every match
// (used to refresh the match list).
const AllMatchesChannel = "matches"
