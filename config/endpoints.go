package config

import (
	"fmt"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
)

// NormalizeEndpoints prepares the fallback addresses and checks that every
// WSSMux route override belongs to one of the configured endpoints.
func (c *ClientConfig) NormalizeEndpoints() error {
	return c.normalizeEndpoints(false)
}

// NormalizeEditedEndpoints keeps overrides attached to endpoints after an
// address edit and drops overrides for addresses the user removed.
func (c *ClientConfig) NormalizeEditedEndpoints() error {
	return c.normalizeEndpoints(true)
}

func (c *ClientConfig) normalizeEndpoints(dropRemovedRoutes bool) error {
	backups := c.FallbackAddrs
	if len(backups) > 0 {
		clean, err := NormalizeFallbackAddrs(c.RemoteAddr, backups)
		if err != nil {
			return fmt.Errorf("[client] fallback_addrs: %w", err)
		}
		backups = clean
	}
	routes, err := wssMuxRoutesForEndpoints(c.RemoteAddr, backups, c.WSSMuxRoutes, dropRemovedRoutes)
	if err != nil {
		return err
	}
	c.FallbackAddrs, c.WSSMuxRoutes = backups, routes
	return nil
}

func wssMuxRoutesForEndpoints(primary string, backups []string, routes map[string]WSSMuxRoute, dropRemoved bool) (map[string]WSSMuxRoute, error) {
	if len(routes) == 0 {
		return routes, nil
	}
	primary = strings.TrimSpace(primary)
	primaryKey, err := normalizeEndpoint(primary, "")
	if err != nil {
		return nil, fmt.Errorf("client wssmux_routes: invalid remote_addr: %w", err)
	}

	matched := make(map[string]WSSMuxRoute, len(routes))
	for addr, route := range routes {
		endpoint, err := normalizeEndpoint(addr, "")
		if err != nil || (endpoint != primaryKey && !slices.Contains(backups, endpoint)) {
			if dropRemoved {
				continue
			}
			return nil, fmt.Errorf("client wssmux_routes endpoint %q must match remote_addr or a fallback_addrs entry", addr)
		}
		if endpoint == primaryKey {
			// The engine trims the primary address and uses its spelling
			// for dialing. Backup addresses are already normalized.
			endpoint = primary
		}
		if route.EdgeIP != "" && net.ParseIP(route.EdgeIP) == nil {
			return nil, fmt.Errorf("client wssmux_routes endpoint %q requires a literal edge_ip", addr)
		}
		if route.ServerName != "" && net.ParseIP(route.ServerName) == nil &&
			strings.ContainsAny(route.ServerName, ":/[]@?# \t\r\n") {
			return nil, fmt.Errorf("client wssmux_routes endpoint %q requires a TLS hostname or IP", addr)
		}
		if previous, ok := matched[endpoint]; ok && previous != route {
			return nil, fmt.Errorf("client wssmux_routes has conflicting overrides for endpoint %q", endpoint)
		}
		matched[endpoint] = route
	}
	return matched, nil
}

// NormalizeFallbackAddrs accepts hosts, IPv4 and bracketed or bare IPv6,
// inherits the primary port, and removes duplicates including the primary.
func NormalizeFallbackAddrs(primary string, backups []string) ([]string, error) {
	_, port, err := net.SplitHostPort(strings.TrimSpace(primary))
	if err != nil {
		return nil, fmt.Errorf("primary address needs host:port: %w", err)
	}
	main, err := normalizeEndpoint(primary, port)
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{main: true}
	var out []string
	for _, addr := range backups {
		if strings.TrimSpace(addr) == "" {
			continue
		}
		full, err := normalizeEndpoint(addr, port)
		if err != nil {
			return nil, err
		}
		if !seen[full] {
			seen[full] = true
			out = append(out, full)
		}
	}
	return out, nil
}

func normalizeEndpoint(addr, defaultPort string) (string, error) {
	raw := strings.TrimSpace(addr)
	host, port, err := net.SplitHostPort(raw)
	if err != nil {
		host, port = raw, defaultPort
		if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
			host = host[1 : len(host)-1]
		}
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return "", fmt.Errorf("invalid port in address %q", raw)
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		host = ip.Unmap().String()
	} else {
		if host == "" || strings.ContainsAny(host, " \t\r\n:/[]\\") {
			return "", fmt.Errorf("invalid server address %q (IPv6 with a port must use [IPv6]:port)", raw)
		}
		host = strings.ToLower(host)
	}
	return net.JoinHostPort(host, strconv.Itoa(n)), nil
}
