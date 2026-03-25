// session_test.go — Tests for session creation, password, and participant tracking.
package session

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestNewSessionSlugFormat(t *testing.T) {
	t.Parallel()

	s := NewSession()

	parts := strings.Split(s.Slug, "-")
	assert.Equal(t, 3, len(parts), "slug should be three words separated by dashes: %s", s.Slug)
	for _, part := range parts {
		assert.NotEmpty(t, part, "slug part should not be empty")
	}
}

func TestNewSessionPasswordFormat(t *testing.T) {
	t.Parallel()

	s := NewSession()

	assert.Len(t, s.Password, 6, "password should be 6 digits")
	for _, c := range s.Password {
		assert.True(t, c >= '0' && c <= '9', "password should only contain digits, got %c", c)
	}
}

func TestNewSessionUniqueness(t *testing.T) {
	t.Parallel()

	// Two sessions should almost certainly have different slugs.
	s1 := NewSession()
	s2 := NewSession()
	assert.NotEqual(t, s1.Slug, s2.Slug, "two sessions should have different slugs (extremely unlikely collision)")
}

func TestCheckPassword(t *testing.T) {
	t.Parallel()

	s := NewSession()

	assert.True(t, s.CheckPassword(s.Password))
	assert.False(t, s.CheckPassword("wrong"))
	assert.False(t, s.CheckPassword(""))
}

func TestAddRemoveParticipant(t *testing.T) {
	t.Parallel()

	s := NewSession()

	p := s.AddParticipant("alice")
	assert.Equal(t, "alice", p.Name)
	assert.False(t, p.JoinedAt.IsZero())
	assert.Equal(t, 1, s.ParticipantCount())

	s.AddParticipant("bob")
	assert.Equal(t, 2, s.ParticipantCount())

	participants := s.Participants()
	assert.Len(t, participants, 2)
	assert.Equal(t, "alice", participants[0].Name)
	assert.Equal(t, "bob", participants[1].Name)

	s.RemoveParticipant("alice")
	assert.Equal(t, 1, s.ParticipantCount())

	participants = s.Participants()
	assert.Len(t, participants, 1)
	assert.Equal(t, "bob", participants[0].Name)
}

func TestRemoveNonexistentParticipant(t *testing.T) {
	t.Parallel()

	s := NewSession()
	s.AddParticipant("alice")

	// Removing someone who isn't there should be a no-op.
	s.RemoveParticipant("ghost")
	assert.Equal(t, 1, s.ParticipantCount())
}

func TestParticipantsReturnsCopy(t *testing.T) {
	t.Parallel()

	s := NewSession()
	s.AddParticipant("alice")

	p1 := s.Participants()
	p1[0].Name = "modified"

	// The original should be unchanged.
	p2 := s.Participants()
	assert.Equal(t, "alice", p2[0].Name)
}
