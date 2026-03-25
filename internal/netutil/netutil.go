// netutil.go — LAN network interface detection.
//
// aipair is a LAN-only tool. LANIP discovers the machine's
// private IPv4 address so the banner can print a copy-pasteable
// join command for colleagues on the same network.
package netutil

import "net"

// LANIP returns the first non-loopback, private IPv4 address found
// on the machine's network interfaces. Falls back to "127.0.0.1" if
// no suitable interface is found (e.g. offline, no LAN adapter).
func LANIP() string {
	ifaces, err := net.Interfaces()
	if err != nil {
		return "127.0.0.1"
	}

	for _, iface := range ifaces {
		if iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		if iface.Flags&net.FlagUp == 0 {
			continue
		}

		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}

		for _, addr := range addrs {
			ipNet, ok := addr.(*net.IPNet)
			if !ok {
				continue
			}

			ip := ipNet.IP.To4()
			if ip == nil {
				continue // skip IPv6
			}
			if !ip.IsPrivate() {
				continue
			}

			return ip.String()
		}
	}

	return "127.0.0.1"
}
