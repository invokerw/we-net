package main

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestRun(t *testing.T) {
	var out strings.Builder
	args := []string{"-conns", "1,3", "-size", "8,64", "-n", "7", "-warmup", "2", "-count", "2"}
	if err := run(t.Context(), args, &out); err != nil {
		t.Fatal(err)
	}
	// 轮次合并后，每组配置只有一行。7 个请求不能被 3 条连接整除。
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 4+24 {
		t.Fatalf("unexpected report:\n%s", out.String())
	}
	rows := lines[4:]
	for _, conns := range []string{"1", "3"} {
		for _, size := range []string{"8", "64"} {
			for _, scheme := range []string{"TCP", "WS", "KCP"} {
				for _, layer := range []string{"transport", "we-net"} {
					prefix := "| " + layer + " | " + scheme + " | " + conns + " | " + size + " |"
					if !strings.HasPrefix(rows[0], prefix) || strings.Count(rows[0], "|") != 11 {
						t.Fatalf("unexpected row %q, want prefix %q", rows[0], prefix)
					}
					rows = rows[1:]
				}
			}
		}
	}
}

func TestSingleLayer(t *testing.T) {
	for _, tc := range []struct{ layer, scheme, size string }{
		{"transport", "tcp", "65535"},
		{"transport", "kcp", "8"},
		{"we-net", "ws", "8192"},
	} {
		t.Run(tc.layer+"/"+tc.scheme, func(t *testing.T) {
			var out strings.Builder
			args := []string{"-layer", tc.layer, "-transport", tc.scheme, "-conns", "2", "-size", tc.size, "-n", "2", "-warmup", "0"}
			if err := run(t.Context(), args, &out); err != nil {
				t.Fatal(err)
			}
			lines := strings.Split(strings.TrimSpace(out.String()), "\n")
			prefix := "| " + tc.layer + " | " + strings.ToUpper(tc.scheme) + " | 2 | " + tc.size + " |"
			if len(lines) != 5 || !strings.HasPrefix(lines[4], prefix) {
				t.Fatalf("unexpected report:\n%s", out.String())
			}
		})
	}
}

func TestInvalidArguments(t *testing.T) {
	for _, args := range [][]string{
		{"-layer", "invalid"}, {"-layer", "transport", "-size", "65536"}, {"-layer", "we-net", "-size", "8193"},
		{"-transport", "udp"}, {"-conns", "1,0"}, {"-conns", "bad"},
		{"-size", "8,7"}, {"-size", "8193"}, {"-size", "64,"},
		{"-conns", "3", "-n", "2"}, {"-count", "0"}, {"-warmup", "-1"}, {"extra"},
	} {
		var out strings.Builder
		if err := run(t.Context(), args, &out); err == nil || out.Len() != 0 {
			t.Errorf("args %q: err=%v, output=%q", args, err, out.String())
		}
	}
}

func TestCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := run(ctx, nil, io.Discard); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want canceled", err)
	}
}

func TestMedian(t *testing.T) {
	if median([]float64{10, 1, 4}) != 4 || median([]float64{10, 1, 5, 4}) != 4.5 {
		t.Fatal("unexpected median")
	}
}
