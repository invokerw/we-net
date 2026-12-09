package main

import "syscall"

func processCPU() float64 {
	h, err := syscall.GetCurrentProcess()
	if err != nil {
		return 0
	}
	var start, end, kernel, user syscall.Filetime
	if syscall.GetProcessTimes(h, &start, &end, &kernel, &user) != nil {
		return 0
	}
	ticks := func(f syscall.Filetime) uint64 { return uint64(f.HighDateTime)<<32 | uint64(f.LowDateTime) }
	return float64(ticks(kernel)+ticks(user)) / 1e7
}
