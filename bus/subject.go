// Package bus holds the shared message-bus subject conventions.
package bus

import (
	"errors"
	"fmt"
	"strings"
)

// Subject prefixes. Events for a signal go to EventPrefix + "." + token and
// decode failures to FailPrefix + "." + token.
const (
	EventPrefix = "cel"
	FailPrefix  = "cel_fail"
	// SpeedPrefix is the prefix of per-vehicle speed readings of a signal's
	// roadside sensors.
	SpeedPrefix = "speed"
)

// Stream wildcards covering every signal's event and failure subjects.
const (
	EventWildcard = EventPrefix + ".>"
	FailWildcard  = FailPrefix + ".>"
	SpeedWildcard = SpeedPrefix + ".>"
)

// ErrEmptySignalID reports a subject requested for an empty signal ID.
var ErrEmptySignalID = errors.New("bus: empty signal id")

const upperHex = "0123456789ABCDEF"

// SubjectToken encodes a signal ID as a single subject token. Bytes in
// A-Z, a-z, 0-9, '_' and '-' are kept; every other byte of the UTF-8
// encoding, '%' included, becomes %XX with two uppercase hex digits. The ID
// is opaque and never parsed as a number.
func SubjectToken(id string) (string, error) {
	if id == "" {
		return "", ErrEmptySignalID
	}
	var b strings.Builder
	b.Grow(len(id))
	for i := 0; i < len(id); i++ {
		c := id[i]
		if keepByte(c) {
			b.WriteByte(c)
			continue
		}
		b.WriteByte('%')
		b.WriteByte(upperHex[c>>4])
		b.WriteByte(upperHex[c&0x0F])
	}
	return b.String(), nil
}

// EventSubject returns the event subject for a signal ID.
func EventSubject(id string) (string, error) {
	return subject(EventPrefix, id)
}

// FailSubject returns the decode-failure subject for a signal ID.
func FailSubject(id string) (string, error) {
	return subject(FailPrefix, id)
}

// SpeedSubject returns the speed reading subject for a signal ID.
func SpeedSubject(id string) (string, error) {
	return subject(SpeedPrefix, id)
}

func subject(prefix, id string) (string, error) {
	token, err := SubjectToken(id)
	if err != nil {
		return "", fmt.Errorf("%s subject: %w", prefix, err)
	}
	return prefix + "." + token, nil
}

func keepByte(c byte) bool {
	return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
		(c >= '0' && c <= '9') || c == '_' || c == '-'
}
