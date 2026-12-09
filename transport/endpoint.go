package transport

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
)

// ParseEndpoint parses scheme://host:port[/path]. Ports are numeric and IPv6
// literals use brackets. A zero port lets the listener choose an available port.
func ParseEndpoint(endpoint string) (*url.URL, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme == "" || u.User != nil || u.Host == "" || u.ForceQuery || u.RawQuery != "" || strings.Contains(endpoint, "#") {
		return nil, errors.New("transport: expected scheme://host:port[/path]")
	}
	host, port, err := net.SplitHostPort(u.Host)
	if err != nil || host == "" {
		return nil, errors.New("transport: endpoint requires a host and port")
	}
	if _, err := strconv.ParseUint(port, 10, 16); err != nil {
		return nil, errors.New("transport: invalid endpoint port")
	}
	return u, nil
}

// Registry resolves endpoints to registered drivers. Its zero value is ready for use.
type Registry struct {
	mu      sync.RWMutex
	drivers map[string]Driver
}

var schemePattern = regexp.MustCompile(`^[a-z][a-z0-9+.\-]*$`)

// Register adds a driver under its lowercase URL scheme.
func (r *Registry) Register(driver Driver) error {
	if driver == nil {
		return errors.New("transport: nil driver")
	}
	scheme := driver.Scheme()
	if !schemePattern.MatchString(scheme) {
		return fmt.Errorf("transport: invalid driver scheme %q", scheme)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.drivers[scheme]; exists {
		return fmt.Errorf("transport: driver already registered for %q", scheme)
	}
	if r.drivers == nil {
		r.drivers = make(map[string]Driver)
	}
	r.drivers[scheme] = driver
	return nil
}

// Lookup selects the driver for an endpoint.
func (r *Registry) Lookup(endpoint string) (Driver, error) {
	u, err := ParseEndpoint(endpoint)
	if err != nil {
		return nil, err
	}
	r.mu.RLock()
	driver := r.drivers[u.Scheme]
	r.mu.RUnlock()
	if driver == nil {
		return nil, fmt.Errorf("transport: no driver registered for %q", u.Scheme)
	}
	return driver, nil
}
