//go:build linux

package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/experiments/stateproof"
)

func main() {
	config := flag.String("config", "", "path to gateway JSON configuration")
	snapshot := flag.String("preflight-snapshot", "", "completed private offline snapshot for release configuration preflight")
	fixed := flag.Bool("check-fixed-provider-factory", false, "construct fixed clients on installed rehearsal material without opening a listener")
	schedulerSocket:=flag.String("scheduler-socket","","private scheduled disposition Unix socket")
	schedulerCycle:=flag.String("scheduler-cycle","","stable scheduler cycle ID, reused on retry")
	schedulerPage:=flag.Int("scheduler-page-size",16,"scheduled disposition page size")
	schedulerMax:=flag.Int("scheduler-max-pages",32,"maximum scheduled pages per invocation")
	flag.Parse()
	if *schedulerSocket!="" {
		if flag.NArg()!=0||*config!=""||*snapshot!=""||*fixed{os.Exit(2)}
		ctx,stop:=signal.NotifyContext(context.Background(),os.Interrupt,syscall.SIGTERM)
		defer stop()
		report,err:=stateproof.RunScheduledCaller(ctx,*schedulerSocket,*schedulerCycle,*schedulerPage,*schedulerMax)
		if err!=nil{fmt.Fprintln(os.Stderr,err);os.Exit(1)}
		if json.NewEncoder(os.Stdout).Encode(report)!=nil{os.Exit(1)}
		if !report.Done{os.Exit(3)}
		return
	}
	if flag.NArg() != 0 || *config == "" || (*fixed && *snapshot != "") {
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
	if *fixed {
		if err := stateproof.CheckInstalledFixedProviderFactory(cfg); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fmt.Fprintln(os.Stdout, "FIXED_PROVIDER_FACTORY_OK chat messages quota asr tts realtime no-network")
		return
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *snapshot != "" {
		timeout, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		report, err := stateproof.CheckReleaseProfile(timeout, cfg, *snapshot)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
			os.Exit(1)
		}
		return
	}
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
