package events

import (
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"strconv"
)

// Namespaces for UUID v5 generation. They are arbitrary but must NEVER change,
// otherwise the same match would get a different ID after a restart.
var (
	matchNamespace = mustParseUUID("6f1c2a4e-3b7d-4c9a-9e1f-0a5b8c7d2e41")
	eventNamespace = mustParseUUID("b3e8d6a1-52c4-4f0e-8a7b-91d2c3e4f5a6")
)

// MatchID returns the application match ID for a provider match.
// It is a UUID v5 (SHA-1, name-based): deterministic, so re-ingesting the same
// provider data yields the same ID, and opaque, so it never looks sequential.
func MatchID(provider, externalID string) string {
	return uuidV5(matchNamespace, provider+":"+externalID)
}

// EventID returns the deterministic ID of the event at sequence in a match.
func EventID(matchID string, sequence int64) string {
	return uuidV5(eventNamespace, matchID+":"+strconv.FormatInt(sequence, 10))
}

// uuidV5 implements RFC 9562 section 5.5. Written by hand (instead of importing
// a UUID library) to keep the shared contract free of dependencies.
func uuidV5(namespace [16]byte, name string) string {
	h := sha1.New()
	h.Write(namespace[:])
	h.Write([]byte(name))
	sum := h.Sum(nil)

	var u [16]byte
	copy(u[:], sum[:16])
	u[6] = (u[6] & 0x0f) | 0x50 // version 5
	u[8] = (u[8] & 0x3f) | 0x80 // RFC 4122 / 9562 variant
	return formatUUID(u)
}

func formatUUID(u [16]byte) string {
	var buf [36]byte
	hex.Encode(buf[0:8], u[0:4])
	buf[8] = '-'
	hex.Encode(buf[9:13], u[4:6])
	buf[13] = '-'
	hex.Encode(buf[14:18], u[6:8])
	buf[18] = '-'
	hex.Encode(buf[19:23], u[8:10])
	buf[23] = '-'
	hex.Encode(buf[24:36], u[10:16])
	return string(buf[:])
}

func parseUUID(s string) ([16]byte, error) {
	var u [16]byte
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return u, fmt.Errorf("invalid UUID %q", s)
	}
	hexStr := s[0:8] + s[9:13] + s[14:18] + s[19:23] + s[24:36]
	if _, err := hex.Decode(u[:], []byte(hexStr)); err != nil {
		return u, fmt.Errorf("invalid UUID %q: %w", s, err)
	}
	return u, nil
}

func isUUID(s string) bool {
	_, err := parseUUID(s)
	return err == nil
}

func mustParseUUID(s string) [16]byte {
	u, err := parseUUID(s)
	if err != nil {
		panic(err)
	}
	return u
}

// IsUUID reports whether s is a UUID in canonical text form.
// Services use it to reject malformed match IDs (e.g. sequential numbers).
func IsUUID(s string) bool {
	return isUUID(s)
}
