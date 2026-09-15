package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"runtime"
	"sync/atomic"
	"time"
)

// servePush is pillion's other way in. Instead of sniffing the wire it
// receives Pub/Sub push deliveries of what a capturing pillion published
// (raw HTTP/1.1 requests, see pubsubPublisher) and hands them to the same
// forwarder and sinks. Run it as its own Cloud Run service wherever the lab
// is reachable from: the capturing sidecar may sit in a VPC with no route
// out, while Pub/Sub is reachable through Private Google Access.
//
// Every delivery is acknowledged (204) as soon as it's queued. The shadow is
// lossy by contract, and Pub/Sub retrying into a lab that's down would only
// replay stale traffic later. Cloud Run IAM gates the endpoint: deploy with
// --no-allow-unauthenticated and give the push subscription a service account
// that may invoke the service.
func servePush(ctx context.Context, addr string, fwd *Forwarder) error {
	var received, malformed atomic.Uint64
	srv := &http.Server{
		Addr:              addr,
		Handler:           pushHandler(fwd, &received, &malformed),
		ReadHeaderTimeout: 10 * time.Second,
	}
	log.Printf("pillion: serving Pub/Sub push on %s -> %d sink(s), %d workers, queue %d",
		addr, len(fwd.sinks), fwd.workers, cap(fwd.queue))

	logStats := func(label string) {
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		log.Printf("pillion: %s: sent=%d failed=%d dropped=%d | push deliveries=%d malformed=%d | goroutines=%d heap=%dMiB",
			label, fwd.Sent(), fwd.Failed(), fwd.Dropped(), received.Load(), malformed.Load(), runtime.NumGoroutine(), ms.HeapInuse>>20)
	}
	defer logStats("push stats")

	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	stats := time.NewTicker(time.Minute)
	defer stats.Stop()
	for {
		select {
		case <-ctx.Done():
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			return srv.Shutdown(shutdownCtx)
		case <-stats.C:
			logStats("stats")
		case err := <-errc:
			if errors.Is(err, http.ErrServerClosed) {
				return nil
			}
			return err
		}
	}
}

// pushHandler decodes a Pub/Sub push envelope and submits the request inside
// it. Anything that isn't a well-formed envelope is acknowledged too; a 4xx
// would just make Pub/Sub retry it until it expires.
func pushHandler(sink RequestSink, received, malformed *atomic.Uint64) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var env struct {
			Message struct {
				Data []byte `json:"data"` // encoding/json base64-decodes it
			} `json:"message"`
		}
		err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<20)).Decode(&env)
		if err != nil || len(env.Message.Data) == 0 {
			if malformed.Add(1) == 1 {
				log.Printf("pillion: first non-envelope push delivery (later ones only counted): %s %s: %v", r.Method, r.URL.Path, err)
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		received.Add(1)
		// One message is one request as captured on the wire. extractRequests
		// buffers its body and submits it, and ignores bytes that don't parse.
		extractRequests(bytes.NewReader(env.Message.Data), sink)
		w.WriteHeader(http.StatusNoContent)
	})
}
