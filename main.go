// Command pillion is a Cloud Run sidecar that passively captures HTTP/1.1
// requests on the shared network namespace and replays them (fire-and-forget)
// to a lab target. It rides along with the app and repeats the trip.
//
// Live shadow, requests only, drop-on-overflow.
//
// It does NOT touch the app container: it sniffs the shared netns.
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/google/gopacket"
	"github.com/google/gopacket/layers"
	"github.com/google/gopacket/pcap"
	"github.com/google/gopacket/reassembly"
)

// captureReadTimeout bounds how long a single libpcap read blocks. It must be
// finite (not pcap.BlockForever) so the handle's mutex is released periodically
// and Close() can't deadlock on shutdown. It also caps how long the capture
// goroutine takes to notice Close(); 1s is well inside any shutdown grace.
const captureReadTimeout = time.Second

// Config is read from env so the sidecar is drop-in via Cloud Run env vars.
type Config struct {
	Iface     string        // interface to capture on, e.g. "eth0"
	BPF       string        // BPF filter, e.g. "tcp port 8080"
	SnapLen   int32         // must exceed largest request body
	LabURL    string        // base URL of lab target, e.g. "https://lab.example.com"
	QueueSize int           // bounded forward queue; full => drop
	Workers   int           // concurrent forwarders
	FlushIdle time.Duration // flush half-open/idle flows older than this
}

func configFromEnv() Config {
	return Config{
		Iface:     envOr("PCAP_IFACE", "eth0"),
		BPF:       envOr("PCAP_BPF", "tcp port 8080"),
		SnapLen:   int32(envIntOr("PCAP_SNAPLEN", 262144)),
		LabURL:    envOr("LAB_URL", ""),
		QueueSize: envIntOr("FORWARD_QUEUE", 1024),
		Workers:   envIntOr("FORWARD_WORKERS", 8),
		FlushIdle: time.Duration(envIntOr("FLUSH_IDLE_SECS", 30)) * time.Second,
	}
}

func main() {
	cfg := configFromEnv()
	if cfg.LabURL == "" {
		log.Fatal("LAB_URL is required")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	fwd := NewForwarder(cfg.LabURL, cfg.QueueSize, cfg.Workers)
	fwd.Start(ctx)

	// Health gate: the startup probe (and thus the app's dependsOn) waits for
	// this port to accept connections. We open it only once capture is live,
	// so the app never receives traffic before pillion is sniffing.
	ready := make(chan struct{})
	go serveHealth(ctx, envOr("PILLION_HC_PORT", "12345"), ready)

	if err := runCapture(ctx, cfg, fwd, ready); err != nil {
		log.Printf("capture stopped: %v", err)
	}

	// Brief drain of in-flight requests on shutdown. Live shadow tolerates loss,
	// but draining the last few costs nothing.
	drainCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	fwd.Shutdown(drainCtx)

	log.Printf("pillion: shut down (sent=%d failed=%d dropped=%d)",
		fwd.Sent(), fwd.Failed(), fwd.Dropped())
}

// runCapture opens the live device and feeds packets to the reassembler.
// Separated from the assembler/forwarder so those can be unit-tested without
// any network access (see assembler_test.go).
func runCapture(ctx context.Context, cfg Config, fwd *Forwarder, ready chan struct{}) error {
	// Use a finite read timeout, NOT pcap.BlockForever. With BlockForever the
	// reader goroutine parks inside libpcap holding the handle's mutex, so the
	// deferred handle.Close() on shutdown deadlocks waiting for that mutex and
	// the process hangs until it's SIGKILLed. A finite timeout makes the reader
	// release the mutex periodically so Close() can proceed; real packets still
	// return immediately and timeouts are absorbed by gopacket's packet source.
	handle, err := pcap.OpenLive(cfg.Iface, cfg.SnapLen, false /*promisc*/, captureReadTimeout)
	if err != nil {
		return err
	}
	defer handle.Close()
	if cfg.BPF != "" {
		if err := handle.SetBPFFilter(cfg.BPF); err != nil {
			return err
		}
	}

	factory := NewHTTPStreamFactory(fwd)
	pool := reassembly.NewStreamPool(factory)
	asm := reassembly.NewAssembler(pool)

	// Capture is live: the BPF filter is set and the packet source is open.
	// Signal the health server so the startup probe passes and the app starts.
	close(ready)

	src := gopacket.NewPacketSource(handle, handle.LinkType())
	packets := src.Packets()
	ticker := time.NewTicker(cfg.FlushIdle)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			asm.FlushAll()
			return nil
		case <-ticker.C:
			// Surface stuck/idle flows and bound assembler memory.
			asm.FlushCloseOlderThan(time.Now().Add(-cfg.FlushIdle))
		case pkt, ok := <-packets:
			if !ok {
				asm.FlushAll()
				return nil
			}
			tcp, ok := pkt.TransportLayer().(*layers.TCP)
			if !ok {
				continue
			}
			net := pkt.NetworkLayer()
			if net == nil {
				continue
			}
			c := pkt.Metadata().Timestamp
			asm.AssembleWithContext(
				net.NetworkFlow(),
				tcp,
				&assemblerCtx{ts: c},
			)
		}
	}
}

// assemblerCtx carries capture timestamps into reassembly callbacks.
type assemblerCtx struct{ ts time.Time }

func (a *assemblerCtx) GetCaptureInfo() gopacket.CaptureInfo {
	return gopacket.CaptureInfo{Timestamp: a.ts}
}

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func envIntOr(k string, d int) int {
	if v := os.Getenv(k); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return d
}
