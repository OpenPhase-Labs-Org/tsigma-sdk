package bus

// ASSUMPTIONS:
// - SubjectToken(id string) (string, error) builds the encoded subject token.
// - EventSubject(id string) (string, error) returns "cel." + token.
// - FailSubject(id string) (string, error) returns "cel_fail." + token.
// - ErrEmptySignalID is the sentinel for an empty signal ID; every function
//   returns an error that satisfies errors.Is(err, ErrEmptySignalID).
// - On error the returned string is empty.
// - Every ASCII byte 0x00-0x7F outside A-Z, a-z, 0-9, '_' and '-' becomes
//   %XX with two uppercase hex digits (checked exhaustively below).

import (
	"errors"
	"fmt"
	"testing"
)

func TestSubjectTokenVectors(t *testing.T) {
	cases := []struct {
		name string
		id   string
		want string
	}{
		{"digits", "7115", "7115"},
		{"kept punctuation", "ab-CD_9", "ab-CD_9"},
		{"space and dot", "Main St.12", "Main%20St%2E12"},
		{"nats wildcards", "A*B>C", "A%2AB%3EC"},
		{"percent", "50%", "50%25"},
		{"multibyte en dash", "Peachtree\u2013Ln", "Peachtree%E2%80%93Ln"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := SubjectToken(tc.id)
			if err != nil {
				t.Fatalf("SubjectToken(%q) error = %v, want nil", tc.id, err)
			}
			if got != tc.want {
				t.Fatalf("SubjectToken(%q) = %q, want %q", tc.id, got, tc.want)
			}
		})
	}
}

func TestSubjectTokenEveryASCIIByte(t *testing.T) {
	for b := 0; b < 0x80; b++ {
		c := byte(b)
		id := string([]byte{c})
		keep := (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
			(c >= '0' && c <= '9') || c == '_' || c == '-'
		want := id
		if !keep {
			want = fmt.Sprintf("%%%02X", c)
		}
		got, err := SubjectToken(id)
		if err != nil {
			t.Fatalf("SubjectToken(byte 0x%02X) error = %v, want nil", c, err)
		}
		if got != want {
			t.Fatalf("SubjectToken(byte 0x%02X) = %q, want %q", c, got, want)
		}
	}
}

func TestSubjectTokenLeadingZeros(t *testing.T) {
	padded, err := SubjectToken("000013")
	if err != nil {
		t.Fatalf("SubjectToken(000013) error = %v, want nil", err)
	}
	plain, err := SubjectToken("13")
	if err != nil {
		t.Fatalf("SubjectToken(13) error = %v, want nil", err)
	}
	if padded != "000013" {
		t.Fatalf("SubjectToken(000013) = %q, want %q", padded, "000013")
	}
	if plain != "13" {
		t.Fatalf("SubjectToken(13) = %q, want %q", plain, "13")
	}
	if padded == plain {
		t.Fatalf("000013 and 13 gave the same token %q", padded)
	}
}

func TestSubjectTokenUUIDUnchanged(t *testing.T) {
	const id = "81392567-c98a-4558-c5da-1af1cab98774"
	got, err := SubjectToken(id)
	if err != nil {
		t.Fatalf("SubjectToken(%q) error = %v, want nil", id, err)
	}
	if got != id {
		t.Fatalf("SubjectToken(%q) = %q, want unchanged", id, got)
	}
}

func TestSubjectTokenPreservesCase(t *testing.T) {
	upper, err := SubjectToken("Ab")
	if err != nil {
		t.Fatalf("SubjectToken(Ab) error = %v, want nil", err)
	}
	lower, err := SubjectToken("ab")
	if err != nil {
		t.Fatalf("SubjectToken(ab) error = %v, want nil", err)
	}
	if upper != "Ab" {
		t.Fatalf("SubjectToken(Ab) = %q, want %q", upper, "Ab")
	}
	if lower != "ab" {
		t.Fatalf("SubjectToken(ab) = %q, want %q", lower, "ab")
	}
	if upper == lower {
		t.Fatalf("Ab and ab gave the same token %q", upper)
	}
}

func TestEventSubjectFormat(t *testing.T) {
	cases := []struct {
		id   string
		want string
	}{
		{"7115", "cel.7115"},
		{"000013", "cel.000013"},
		{"Main St.12", "cel.Main%20St%2E12"},
		{"A*B>C", "cel.A%2AB%3EC"},
		{"Peachtree\u2013Ln", "cel.Peachtree%E2%80%93Ln"},
	}
	for _, tc := range cases {
		t.Run(tc.id, func(t *testing.T) {
			got, err := EventSubject(tc.id)
			if err != nil {
				t.Fatalf("EventSubject(%q) error = %v, want nil", tc.id, err)
			}
			if got != tc.want {
				t.Fatalf("EventSubject(%q) = %q, want %q", tc.id, got, tc.want)
			}
		})
	}
}

func TestFailSubjectFormat(t *testing.T) {
	cases := []struct {
		id   string
		want string
	}{
		{"7115", "cel_fail.7115"},
		{"000013", "cel_fail.000013"},
		{"Main St.12", "cel_fail.Main%20St%2E12"},
		{"50%", "cel_fail.50%25"},
		{"Peachtree\u2013Ln", "cel_fail.Peachtree%E2%80%93Ln"},
	}
	for _, tc := range cases {
		t.Run(tc.id, func(t *testing.T) {
			got, err := FailSubject(tc.id)
			if err != nil {
				t.Fatalf("FailSubject(%q) error = %v, want nil", tc.id, err)
			}
			if got != tc.want {
				t.Fatalf("FailSubject(%q) = %q, want %q", tc.id, got, tc.want)
			}
		})
	}
}

func TestSubjectTokenEmptyIDErrors(t *testing.T) {
	got, err := SubjectToken("")
	if !errors.Is(err, ErrEmptySignalID) {
		t.Fatalf("SubjectToken(\"\") error = %v, want ErrEmptySignalID", err)
	}
	if got != "" {
		t.Fatalf("SubjectToken(\"\") = %q, want empty on error", got)
	}
}

func TestEventSubjectEmptyIDErrors(t *testing.T) {
	got, err := EventSubject("")
	if !errors.Is(err, ErrEmptySignalID) {
		t.Fatalf("EventSubject(\"\") error = %v, want ErrEmptySignalID", err)
	}
	if got != "" {
		t.Fatalf("EventSubject(\"\") = %q, want empty on error", got)
	}
}

func TestFailSubjectEmptyIDErrors(t *testing.T) {
	got, err := FailSubject("")
	if !errors.Is(err, ErrEmptySignalID) {
		t.Fatalf("FailSubject(\"\") error = %v, want ErrEmptySignalID", err)
	}
	if got != "" {
		t.Fatalf("FailSubject(\"\") = %q, want empty on error", got)
	}
}

func TestSpeedSubjectFormat(t *testing.T) {
	if SpeedPrefix != "speed" || SpeedWildcard != "speed.>" {
		t.Fatalf("SpeedPrefix = %q, SpeedWildcard = %q", SpeedPrefix, SpeedWildcard)
	}
	for id, want := range map[string]string{"7115": "speed.7115", "Main St.12": "speed.Main%20St%2E12", "A*B>C": "speed.A%2AB%3EC"} {
		got, err := SpeedSubject(id)
		if err != nil || got != want {
			t.Errorf("SpeedSubject(%q) = %q, %v; want %q", id, got, err, want)
		}
		ev, err := EventSubject(id)
		if err != nil || ev[len(EventPrefix):] != got[len(SpeedPrefix):] {
			t.Errorf("speed and event subjects of %q use different tokens: %q %q", id, got, ev)
		}
	}
	got, err := SpeedSubject("")
	if !errors.Is(err, ErrEmptySignalID) || got != "" {
		t.Fatalf("SpeedSubject(\"\") = %q, %v; want ErrEmptySignalID", got, err)
	}
}
