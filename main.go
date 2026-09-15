// Command pillion is a Cloud Run sidecar that passively captures HTTP/1.1
// requests on the shared network namespace and replays them (fire-and-forget)
// to a lab target and/or a Pub/Sub topic. It rides along with the app and
// repeats the trip. With PUSH_LISTEN set it instead receives those Pub/Sub
// messages as push deliveries and replays them, so the leg that needs a route
// to the lab can run somewhere that has one.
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
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/google/gopacket"
	"github.com/google/gopacket/layers"
	"github.com/google/gopacket/pcap"
	"github.com/google/gopacket/reassembly"
)

// captureReadTimeout bounds how long a single libpcap read blocks. It must be
// finite (not pcap.BlockForever) so the handle's mutex is released periodically
// and Close() can't deadlock on shutdown. It is also the batching interval:
// the kernel hands packets over in bursts of up to this long, so it caps both
// replay latency and how much captured traffic is lost unread on SIGTERM.
const captureReadTimeout = 100 * time.Millisecond

// Config is read from env so the sidecar is drop-in via Cloud Run env vars.
type Config struct {
	Iface     string        // interface to capture on; "any" (default) works on Cloud Run gen1/gen2
	BPF       string        // BPF filter, e.g. "tcp port 8080"
	SnapLen   int32         // must exceed largest request body
	LabURL    string        // base URL of lab target, e.g. "https://lab.example.com"
	LabAud    string        // if set, replays carry a GCP ID token for this audience
	LabHdrs   string        // LAB_HEADERS: header lines set on every HTTP replay
	Topic     string        // if set, publish each captured request here as raw HTTP/1.1 bytes
	Emulator  string        // host:port of a local Pub/Sub emulator (plaintext, no auth); local testing only
	PushAddr  string        // PUSH_LISTEN: serve Pub/Sub push deliveries here instead of capturing
	QueueSize int           // bounded forward queue; full => drop
	Workers   int           // concurrent forwarders
	FlushIdle time.Duration // flush half-open/idle flows older than this
}

func configFromEnv() Config {
	return Config{
		Iface:     envOr("PCAP_IFACE", "any"),
		BPF:       envOr("PCAP_BPF", "tcp port 8080"),
		SnapLen:   int32(envIntOr("PCAP_SNAPLEN", 262144)),
		LabURL:    envOr("LAB_URL", ""),
		LabAud:    envOr("LAB_AUDIENCE", ""),
		LabHdrs:   envOr("LAB_HEADERS", ""),
		Topic:     envOr("PUBSUB_TOPIC", ""),
		Emulator:  envOr("PUBSUB_EMULATOR_HOST", ""),
		PushAddr:  envOr("PUSH_LISTEN", ""),
		QueueSize: envIntOr("FORWARD_QUEUE", 1024),
		Workers:   envIntOr("FORWARD_WORKERS", 8),
		FlushIdle: time.Duration(envIntOr("FLUSH_IDLE_SECS", 10)) * time.Second,
	}
}

func main() {
	setMemoryLimit()
	cfg := configFromEnv()
	var sinks []sender
	if cfg.LabURL != "" {
		lab := newHTTPReplayer(cfg.LabURL, cfg.LabAud)
		var err error
		if lab.extra, err = parseHeaders(cfg.LabHdrs); err != nil {
			log.Fatalf("LAB_HEADERS: %v (expected header lines like \"Name: value\", one per line)", err)
		}
		sinks = append(sinks, lab)
	}
	if cfg.Topic != "" {
		if !strings.Contains(cfg.Topic, "/topics/") {
			log.Fatal("PUBSUB_TOPIC must be projects/<project>/topics/<topic>")
		}
		sinks = append(sinks, newPubsubPublisher(cfg.Topic, cfg.Emulator))
	}
	if len(sinks) == 0 {
		log.Fatal("set LAB_URL and/or PUBSUB_TOPIC")
	}
	if cfg.PushAddr != "" && cfg.Topic != "" {
		log.Fatal("PUSH_LISTEN with PUBSUB_TOPIC would republish every message it receives; a relay's sink is LAB_URL")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	// Workers get their own context: the signal context is cancelled the moment
	// SIGTERM lands, which would fail every in-flight and queued request with
	// "context canceled" and make the drain below pointless.
	workCtx, stopWork := context.WithCancel(context.Background())
	defer stopWork()
	fwd := NewForwarder(cfg.QueueSize, cfg.Workers, sinks...)
	fwd.Start(workCtx)

	var err error
	if cfg.PushAddr != "" {
		err = servePush(ctx, cfg.PushAddr, fwd)
	} else {
		err = runCapture(ctx, cfg, fwd)
	}
	if err != nil {
		log.Printf("pillion: stopped: %v", err)
	}

	// Brief drain of in-flight requests on shutdown. Live shadow tolerates loss,
	// but draining the last few costs nothing.
	drainCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	fwd.Shutdown(drainCtx)
	stopWork()

	log.Printf("pillion: shut down (sent=%d failed=%d dropped=%d)",
		fwd.Sent(), fwd.Failed(), fwd.Dropped())
}

// runCapture opens the live device and feeds packets to the reassembler.
// Separated from the assembler/forwarder so those can be unit-tested without
// any network access (see assembler_test.go).
func runCapture(ctx context.Context, cfg Config, fwd *Forwarder) error {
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
	log.Printf("pillion: capturing %s (%q) -> %d sink(s), %d workers, queue %d",
		cfg.Iface, cfg.BPF, len(fwd.sinks), fwd.workers, cap(fwd.queue))

	factory := NewHTTPStreamFactory(fwd)
	var undecodable uint64
	// One line a minute (and one at shutdown) is what tells an operator on
	// Cloud Run whether pillion is capturing, keeping up, and staying within
	// memory. Kernel-side drops are the loss the forwarder's counters can't
	// see: a dropped packet costs the rest of that connection.
	logStats := func(label string) {
		recv, kdrop := -1, -1
		if st, err := handle.Stats(); err == nil {
			recv, kdrop = st.PacketsReceived, st.PacketsDropped
		}
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		log.Printf("pillion: %s: sent=%d failed=%d dropped=%d | packets received=%d dropped_by_kernel=%d undecodable=%d | connections abandoned after loss=%d | goroutines=%d heap=%dMiB",
			label, fwd.Sent(), fwd.Failed(), fwd.Dropped(), recv, kdrop, undecodable, factory.Gaps(), runtime.NumGoroutine(), ms.HeapInuse>>20)
	}
	defer logStats("capture stats")
	pool := reassembly.NewStreamPool(factory)
	asm := reassembly.NewAssembler(pool)

	src := gopacket.NewPacketSource(handle, handle.LinkType())
	packets := src.Packets()
	ticker := time.NewTicker(cfg.FlushIdle)
	defer ticker.Stop()
	stats := time.NewTicker(time.Minute)
	defer stats.Stop()

	for {
		select {
		case <-ctx.Done():
			asm.FlushAll()
			return nil
		case <-ticker.C:
			// Surface stuck/idle flows and bound assembler memory.
			asm.FlushCloseOlderThan(time.Now().Add(-cfg.FlushIdle))
		case <-stats.C:
			logStats("stats")
		case pkt, ok := <-packets:
			if !ok {
				asm.FlushAll()
				return nil
			}
			tcp, ok := pkt.TransportLayer().(*layers.TCP)
			if !ok {
				// With a "tcp port N" filter everything should decode; what
				// doesn't is a segment the assembler never sees, i.e. a gap.
				if undecodable++; undecodable == 1 {
					log.Printf("pillion: first undecodable packet (later ones only counted): %d bytes, %v", len(pkt.Data()), pkt.ErrorLayer())
				}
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

// setMemoryLimit tells the Go GC about the container's memory limit so the
// heap is collected well before the kernel OOM-kills the sidecar; by default
// Go lets the heap reach twice the live size, which on a 256 MiB container is
// the difference between running and "Container terminated on signal 9". A
// GOMEMLIMIT in the environment takes precedence.
func setMemoryLimit() {
	if os.Getenv("GOMEMLIMIT") != "" {
		return
	}
	for _, f := range []string{"/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"} {
		b, err := os.ReadFile(f)
		if err != nil {
			continue
		}
		n, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
		if err != nil || n <= 0 || n > 1<<50 { // "max" or an absurd value = unlimited
			return
		}
		debug.SetMemoryLimit(n / 10 * 9)
		log.Printf("pillion: container memory limit %d MiB; GC limit set to 90%% of it", n>>20)
		return
	}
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
