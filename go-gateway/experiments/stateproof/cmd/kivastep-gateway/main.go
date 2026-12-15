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
	config := flag.String("config", "", "path to standby or isolated fixture JSON configuration")
	checkFixed := flag.Bool("check-fixed-provider-factory", false, "construct fixed clients on installed rehearsal material without opening a listener")
	flag.Parse()
	if flag.NArg() != 0 || *config == "" {
		fmt.Fprintln(os.Stderr, "usage: kivastep-gateway -config <gateway.json>")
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
	if *checkFixed {
		if err := stateproof.CheckInstalledFixedProviderFactory(cfg); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fmt.Fprintln(os.Stdout, "FIXED_PROVIDER_FACTORY_OK chat messages quota asr tts realtime no-network")
		return
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := stateproof.RunDeploymentGateway(ctx, cfg, func(addr net.Addr) error {
		state := "READY"
		if cfg.Mode == "standby" {
			state = "STANDBY"
		}
		_, err := fmt.Fprintln(os.Stdout, state+" http://"+addr.String())
		return err
	}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
