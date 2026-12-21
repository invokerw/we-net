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

// ParseEndpoint 解析格式为 scheme://host:port[/path] 的端点地址。
// 端口必须为数字，IPv6 地址须用方括号括起。端口为 0 时，由监听器选择可用端口。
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

// Registry 根据端点地址查找已注册的驱动，零值可直接使用。
type Registry struct {
	mu      sync.RWMutex
	drivers map[string]Driver
}

var schemePattern = regexp.MustCompile(`^[a-z][a-z0-9+.\-]*$`)

// Register 以驱动的小写 URL 协议名注册驱动。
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

// Lookup 查找端点对应的驱动。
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
