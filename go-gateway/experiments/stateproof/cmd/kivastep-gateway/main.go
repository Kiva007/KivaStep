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
	config := flag.String("config", "", "path to standby JSON configuration")
	flag.Parse()
	if flag.NArg() != 0 || *config == "" {
		fmt.Fprintln(os.Stderr, "usage: kivastep-gateway -config <standby.json>")
		os.Exit(2)
	}
	f, err := os.Open(*config)
	if err != nil {
		fmt.Fprintln(os.Stderr, "cannot open gateway configuration")
		os.Exit(2)
	}
	cfg, err := stateproof.ParseDeploymentConfig(f)
	f.Close()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := stateproof.RunDeploymentStandby(ctx, cfg, func(addr net.Addr) error {
		_, err := fmt.Fprintln(os.Stdout, "STANDBY http://"+addr.String())
		return err
	}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
