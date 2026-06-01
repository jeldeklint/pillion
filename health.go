package main

import (
	"context"
	"net"
	"time"
)

// serveHealth opens a TCP listener on the given port only after capture is
// live (signalled by ready closing). The Cloud Run startup probe connects to
// this port; a successful connection means pillion is sniffing, which gates
// the app container's start via dependsOn.
//
// It accepts and immediately closes connections — the probe only cares that
// the port is accepting.
func serveHealth(ctx context.Context, port string, ready <-chan struct{}) {
	select {
	case <-ready:
	case <-ctx.Done():
		return
	}

	ln, err := net.Listen("tcp", ":"+port)
	if err != nil {
		// If we can't bind the health port the probe will fail and the app
		// won't start — which is the correct, fail-closed behavior.
		return
	}
	defer ln.Close()

	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			return // listener closed on shutdown
		}
		_ = conn.SetDeadline(time.Now().Add(time.Second))
		_ = conn.Close()
	}
}
