package main

import (
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync"
)

// Read once, before measurement. A restricted environment can still report
// architecture, logical CPU count and the Go runtime version.
var machineInfo = sync.OnceValues(func() (string, string) {
	read := func(name string, args ...string) string {
		b, _ := exec.Command(name, args...).Output()
		return strings.TrimSpace(string(b))
	}
	switch runtime.GOOS {
	case "darwin":
		return read("/usr/sbin/sysctl", "-n", "machdep.cpu.brand_string"), read("/usr/bin/sw_vers", "-productVersion")
	case "linux":
		data, _ := os.ReadFile("/proc/cpuinfo")
		var model string
		for line := range strings.SplitSeq(string(data), "\n") {
			key, val, ok := strings.Cut(line, ":")
			if ok && (strings.TrimSpace(key) == "model name" || strings.TrimSpace(key) == "Hardware") {
				model = strings.TrimSpace(val)
				break
			}
		}
		version, _ := os.ReadFile("/proc/sys/kernel/osrelease")
		return model, strings.TrimSpace(string(version))
	case "windows":
		return os.Getenv("PROCESSOR_IDENTIFIER"), os.Getenv("OS")
	}
	return "", ""
})
