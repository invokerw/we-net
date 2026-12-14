// Command wenetbench drives instrumented game clients against a matching benchmark server.
package main

import (
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/invokerw/we-net/server"
	"github.com/invokerw/we-net/session"
)

const defaultEndpoint = "tcp://127.0.0.1:7000"

func defaultRun() runConfig {
	return runConfig{Endpoint: defaultEndpoint, Scenario: "echo", Clients: 1, Ramp: 0, Duration: 10 * time.Second, Rate: 20, Payload: 256, Batch: 1, Seed: 42, Every: 15 * time.Second, SlowPause: 2 * time.Second, ReceiveSlots: session.DefaultLimits().ReceiveMessages, Drain: 15 * time.Second, ConnectTimeout: 10 * time.Second}
}
func readKey(path string) (ed25519.PublicKey, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	raw, err := hex.DecodeString(strings.TrimSpace(string(b)))
	if err != nil {
		return nil, err
	}
	if len(raw) != ed25519.PublicKeySize {
		return nil, errors.New("invalid Ed25519 public key")
	}
	return ed25519.PublicKey(raw), nil
}
func command(ctx context.Context, args []string, out, stderr io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: wenetbench serve|run [options]")
	}
	f := flag.NewFlagSet(args[0], flag.ContinueOnError)
	f.SetOutput(stderr)
	switch args[0] {
	case "serve":
		c := serveConfig{limits: server.DefaultLimits()}
		f.Func("listen", "listen endpoint (repeatable)", func(ep string) error { c.listen = append(c.listen, ep); return nil })
		f.StringVar(&c.publicOut, "public-key-out", "bench.pub", "write hex Ed25519 public key to this file")
		f.IntVar(&c.limits.ConnectionsPerIP, "max-conns-per-ip", c.limits.ConnectionsPerIP, "connections per IP")
		f.IntVar(&c.limits.HandshakesPerIP, "max-handshakes-per-ip", c.limits.HandshakesPerIP, "concurrent handshakes per IP")
		f.StringVar(&c.cert, "tls-cert", "", "WSS certificate PEM")
		f.StringVar(&c.key, "tls-key", "", "WSS private key PEM")
		if err := f.Parse(args[1:]); err != nil {
			return err
		}
		if f.NArg() != 0 {
			return fmt.Errorf("unexpected argument %q", f.Arg(0))
		}
		if len(c.listen) == 0 {
			c.listen = []string{defaultEndpoint}
		}
		return serve(ctx, c, nil, out)
	case "run":
		c := defaultRun()
		var keyPath, jsonPath string
		f.StringVar(&c.Endpoint, "endpoint", c.Endpoint, "server endpoint for login and recovery")
		f.StringVar(&keyPath, "server-key", "", "enable strict mode with the server's hex Ed25519 public key file")
		f.StringVar(&jsonPath, "json", "-", "JSON report file, or - for stdout")
		f.StringVar(&c.Scenario, "scenario", c.Scenario, "echo, push, resume, slow, compress or mixed")
		f.IntVar(&c.Clients, "clients", c.Clients, "number of players")
		f.DurationVar(&c.Ramp, "ramp", c.Ramp, "connection ramp before steady traffic")
		f.DurationVar(&c.Duration, "duration", c.Duration, "steady traffic duration")
		f.IntVar(&c.Rate, "rate", c.Rate, "messages per player per second per originating direction (0 for idle)")
		f.IntVar(&c.Payload, "payload", c.Payload, "application payload bytes including the 21-byte identity")
		f.IntVar(&c.Batch, "batch", c.Batch, "maximum messages per SendBatch (1..16); default burst and echo size")
		f.IntVar(&c.UploadBurst, "upload-burst", 0, "scheduled uploads released together (batch..16, 0 follows batch)")
		f.IntVar(&c.EchoBatch, "echo-batch", 0, "maximum uploads received and echoed together (1..16, 0 follows batch)")
		f.Uint64Var(&c.Seed, "seed", c.Seed, "workload and reconnect timing seed")
		f.StringVar(&c.Pattern, "pattern", "", "random, repeated or mixed")
		f.StringVar(&c.Compression, "compression", "", "none or lz4")
		f.DurationVar(&c.Every, "disconnect-every", c.Every, "interval between physical link cuts")
		f.DurationVar(&c.SlowPause, "slow-pause", c.SlowPause, "initial consumer pause in slow or mixed")
		f.IntVar(&c.ReceiveSlots, "recv-slots", c.ReceiveSlots, "player receive queue messages (slow defaults to 8)")
		f.DurationVar(&c.Drain, "drain", c.Drain, "deadline after steady traffic to finish delivery and ACKs")
		f.DurationVar(&c.ConnectTimeout, "connect-timeout", c.ConnectTimeout, "timeout for a connection or control exchange")
		if err := f.Parse(args[1:]); err != nil {
			return err
		}
		if f.NArg() != 0 {
			return fmt.Errorf("unexpected argument %q", f.Arg(0))
		}
		c.Endpoint = strings.TrimSpace(c.Endpoint)
		explicit := make(map[string]bool)
		f.Visit(func(o *flag.Flag) { explicit[o.Name] = true })
		if c.Scenario == "slow" && !explicit["recv-slots"] {
			c.ReceiveSlots = 8
		}
		if (c.Scenario == "compress" || c.Scenario == "mixed") && !explicit["payload"] {
			c.Payload = 2048
		}
		if c.Pattern == "" {
			c.Pattern = "random"
			switch c.Scenario {
			case "compress":
				c.Pattern = "repeated"
			case "mixed":
				c.Pattern = "mixed"
			}
		}
		if c.Compression == "" {
			c.Compression = "none"
			if c.Scenario == "compress" || c.Scenario == "mixed" {
				c.Compression = "lz4"
			}
		}
		if err := c.validate(); err != nil {
			return err
		}
		var key ed25519.PublicKey
		if explicit["server-key"] {
			var err error
			key, err = readKey(keyPath)
			if err != nil {
				return err
			}
		}
		r, runErr := runBench(ctx, c, key)
		data, err := json.MarshalIndent(r, "", "  ")
		if err != nil {
			return err
		}
		data = append(data, '\n')
		if jsonPath == "-" {
			_, err = out.Write(data)
		} else {
			err = os.WriteFile(jsonPath, data, 0644)
		}
		if err != nil {
			return errors.Join(runErr, err)
		}
		return runErr
	default:
		return fmt.Errorf("unknown command %q (want serve or run)", args[0])
	}
}
func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := command(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
