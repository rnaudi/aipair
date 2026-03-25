// session.go — Room creation, slug generation, password, and participant tracking.
//
// Sessions are identified by a 3-word slug (adjective-adjective-noun) and
// protected by a 6-digit numeric PIN. Both are designed to be verbal-friendly
// so developers can share them over a call.
package session

import (
	"crypto/subtle"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"
)

// Participant represents a connected user in a session.
type Participant struct {
	Name     string
	JoinedAt time.Time
}

// Session represents a shared coding room.
type Session struct {
	Slug     string
	Password string

	mu           sync.Mutex
	participants []*Participant
	createdAt    time.Time
}

// NewSession creates a new session with a random slug and password.
func NewSession() *Session {
	return &Session{
		Slug:      generateSlug(),
		Password:  generatePassword(),
		createdAt: time.Now(),
	}
}

// CheckPassword returns true if the given password matches the session.
// Uses constant-time comparison to prevent timing side-channel attacks.
func (s *Session) CheckPassword(password string) bool {
	return subtle.ConstantTimeCompare([]byte(s.Password), []byte(password)) == 1
}

// AddParticipant adds a named participant to the session.
func (s *Session) AddParticipant(name string) *Participant {
	s.mu.Lock()
	defer s.mu.Unlock()

	p := &Participant{
		Name:     name,
		JoinedAt: time.Now(),
	}
	s.participants = append(s.participants, p)
	return p
}

// RemoveParticipant removes a participant by name.
func (s *Session) RemoveParticipant(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for i, p := range s.participants {
		if p.Name == name {
			s.participants = append(s.participants[:i], s.participants[i+1:]...)
			return
		}
	}
}

// Participants returns a copy of the current participant list.
func (s *Session) Participants() []Participant {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]Participant, len(s.participants))
	for i, p := range s.participants {
		out[i] = *p
	}
	return out
}

// ParticipantCount returns the number of connected participants.
func (s *Session) ParticipantCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.participants)
}

// generateSlug creates a random adjective-adjective-noun slug.
func generateSlug() string {
	adj1 := adjectives[rand.IntN(len(adjectives))]
	adj2 := adjectives[rand.IntN(len(adjectives))]
	noun := nouns[rand.IntN(len(nouns))]
	return fmt.Sprintf("%s-%s-%s", adj1, adj2, noun)
}

// generatePassword creates a random 6-digit PIN.
func generatePassword() string {
	return fmt.Sprintf("%06d", rand.IntN(1000000))
}
