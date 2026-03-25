package netutil

import (
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestLANIP_ReturnsValidIPv4(t *testing.T) {
	t.Parallel()

	ip := LANIP()
	parsed := net.ParseIP(ip)
	assert.NotNil(t, parsed, "LANIP() returned unparseable IP: %s", ip)
	assert.NotNil(t, parsed.To4(), "LANIP() should return IPv4, got: %s", ip)
}

func TestLANIP_ReturnsPrivateOrLoopback(t *testing.T) {
	t.Parallel()

	ip := net.ParseIP(LANIP())
	assert.True(t, ip.IsPrivate() || ip.IsLoopback(),
		"LANIP() should return a private or loopback address, got: %s", ip)
}

func TestLANIP_NotUnspecified(t *testing.T) {
	t.Parallel()

	ip := LANIP()
	assert.NotEqual(t, "0.0.0.0", ip, "LANIP() must not return the unspecified address")
}
