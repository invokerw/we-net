package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"time"
)

// Control and measurement records are application messages, carried by the
// same logical session as the traffic under test.
const (
	startMsg byte = iota + 1
	readyMsg
	uploadMsg
	echoMsg
	pushMsg
	finishMsg
	resultMsg
	probeMsg
	sampleMsg
	loginMsg
)
const benchVersion = 3
const headerBytes = 21
const maxPayload = 60 * 1024

// The first application record identifies the run and role. Player zero is
// the monitor. This consistency check assumes a trusted benchmark network.
type benchLogin struct {
	run    uint64
	player uint32
}

func (l benchLogin) encode() []byte {
	b := binary.BigEndian.AppendUint64([]byte{loginMsg, benchVersion}, l.run)
	return binary.BigEndian.AppendUint32(b, l.player)
}

func decodeLogin(b []byte) (benchLogin, bool) {
	if len(b) != 14 || b[0] != loginMsg || b[1] != benchVersion {
		return benchLogin{}, false
	}
	return benchLogin{binary.BigEndian.Uint64(b[2:]), binary.BigEndian.Uint32(b[10:])}, true
}

type workload struct {
	Run         uint64        `json:"run"`
	Player      uint32        `json:"player"`
	Scenario    string        `json:"scenario"`
	Duration    time.Duration `json:"duration_ns"`
	Rate        int           `json:"rate"`
	Payload     int           `json:"payload"`
	Batch       int           `json:"batch"`
	UploadBurst int           `json:"upload_burst,omitempty"`
	EchoBatch   int           `json:"echo_batch,omitempty"`
	Seed        uint64        `json:"seed"`
	Pattern     string        `json:"pattern"`
	Compression string        `json:"compression"`
}

func (w workload) validate() error {
	switch w.Scenario {
	case "echo", "push", "resume", "slow", "compress", "mixed":
	default:
		return fmt.Errorf("unknown scenario %q", w.Scenario)
	}
	if w.Duration <= 0 || w.Duration > 24*time.Hour || w.Rate < 0 || w.Rate > 1_000_000 {
		return errors.New("duration must be in (0,24h] and rate in [0,1000000]")
	}
	if w.Payload < headerBytes || w.Payload > maxPayload || w.Batch < 1 || w.Batch > 16 {
		return fmt.Errorf("payload must be %d..%d bytes and batch 1..16", headerBytes, maxPayload)
	}
	if w.UploadBurst != 0 && (w.UploadBurst < w.Batch || w.UploadBurst > 16) {
		return errors.New("upload-burst must be 0 or in [batch,16]")
	}
	if w.EchoBatch < 0 || w.EchoBatch > 16 {
		return errors.New("echo-batch must be in [0,16]")
	}
	if w.Pattern != "repeated" && w.Pattern != "random" && w.Pattern != "mixed" {
		return errors.New("pattern must be repeated, random or mixed")
	}
	if w.Compression != "none" && w.Compression != "lz4" {
		return errors.New("compression must be none or lz4")
	}
	return nil
}
func (w workload) hasPush() bool   { return w.Scenario == "push" || w.Scenario == "mixed" }
func (w workload) hasUpload() bool { return w.Scenario != "push" }
func (w workload) count() uint64 {
	// The first message is due at zero. Multiply seconds and remainder separately.
	seconds, rest := w.Duration/time.Second, w.Duration%time.Second
	return uint64(seconds)*uint64(w.Rate) + (uint64(rest)*uint64(w.Rate)+999999999)/1000000000
}
func (w workload) offset(seq uint64) time.Duration {
	rate := uint64(w.Rate)
	n := seq - 1
	return time.Duration(n/rate)*time.Second + time.Duration(n%rate)*time.Second/time.Duration(rate)
}
func mix(x uint64) uint64 {
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}
func (w workload) fill(dst []byte, seq uint64, kind byte) {
	dst[0] = kind
	binary.BigEndian.PutUint64(dst[1:], w.Run)
	binary.BigEndian.PutUint32(dst[9:], w.Player)
	binary.BigEndian.PutUint64(dst[13:], seq)
	if kind == echoMsg {
		kind = uploadMsg // Echo retains the upload payload and changes only its type.
	}
	body := dst[headerBytes:]
	state := mix(w.Seed ^ uint64(w.Player)<<32 ^ seq ^ uint64(kind)<<56)
	if w.Pattern == "repeated" || (w.Pattern == "mixed" && seq%2 == 0) {
		for i := range body {
			body[i] = byte(state)
		}
		return
	}
	for len(body) >= 8 {
		state += 0x9e3779b97f4a7c15
		binary.LittleEndian.PutUint64(body, mix(state))
		body = body[8:]
	}
	v := mix(state + 0x9e3779b97f4a7c15)
	for i := range body {
		body[i] = byte(v)
		v >>= 8
	}
}
func (w workload) message(seq uint64, kind byte) []byte {
	b := make([]byte, w.Payload)
	w.fill(b, seq, kind)
	return b
}

// Normal streams retain just a contiguous prefix. Only misordered sequences
// need extra bookkeeping, bounded by the sender's advertised workload.
type audit struct {
	Received     uint64 `json:"received"`
	Gaps         uint64 `json:"gaps"`
	Duplicates   uint64 `json:"duplicates"`
	Reordered    uint64 `json:"out_of_order"`
	Corrupt      uint64 `json:"invalid_content"`
	Unique       uint64 `json:"unique"`
	prefix, high uint64
	pending      map[uint64]bool
}
type issue struct {
	Player    uint32 `json:"player"`
	Direction string `json:"direction"`
	Sequence  uint64 `json:"sequence"`
	Detail    string `json:"detail"`
}

func (a *audit) check(w workload, payload, scratch []byte, kind byte, dir string) *issue {
	a.Received++
	seq := a.prefix + 1
	bad := func(detail string) *issue { return &issue{w.Player, dir, seq, detail} }
	if len(payload) != w.Payload {
		a.Corrupt++
		return bad("payload length")
	}
	seq = binary.BigEndian.Uint64(payload[13:])
	if seq == 0 || seq > w.count() {
		a.Corrupt++
		return bad("sequence outside planned range")
	}
	w.fill(scratch, seq, kind)
	if !bytes.Equal(payload, scratch) {
		a.Corrupt++
		return bad("payload content or identity")
	}
	if seq <= a.prefix || a.pending[seq] {
		a.Duplicates++
		return bad("duplicate")
	}
	var problem *issue
	if seq > a.high+1 {
		a.Gaps += seq - a.high - 1
		problem = &issue{w.Player, dir, a.high + 1, "gap"}
	} else if seq < a.high {
		a.Reordered++
		problem = bad("out of order")
	}
	a.Unique++
	a.high = max(a.high, seq)
	if seq == a.prefix+1 {
		a.prefix++
		for a.pending[a.prefix+1] {
			delete(a.pending, a.prefix+1)
			a.prefix++
		}
	} else {
		if a.pending == nil {
			a.pending = make(map[uint64]bool)
		}
		a.pending[seq] = true
	}
	return problem
}
