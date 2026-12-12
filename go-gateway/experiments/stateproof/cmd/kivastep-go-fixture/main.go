//go:build linux

package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/Kiva007/KivaStep/go-gateway/experiments/stateproof"
)

func main() {
	var cfg stateproof.FixtureGatewayConfig
	flag.StringVar(&cfg.StateDir, "state-dir", "", "marked private /tmp/kivastep-stateproof-* directory")
	flag.StringVar(&cfg.Listen, "listen", "127.0.0.1:0", "IPv4 loopback listen address")
	flag.StringVar(&cfg.Mock, "mock", "", "IPv4 loopback HTTPS fixture address")
	flag.BoolVar(&cfg.EnableAudioChat, "audio-chat", false, "enable synthetic Audio Chat for the seeded test member")
	flag.BoolVar(&cfg.EnableRealtime, "realtime", false, "enable synthetic Realtime for the seeded test key")
	flag.Parse()
	if flag.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "unexpected positional arguments")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	err := stateproof.RunFixtureGateway(ctx, cfg, func(addr net.Addr) error {
		_, err := fmt.Fprintf(os.Stdout, "READY http://%s\n", addr.String())
		return err
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
