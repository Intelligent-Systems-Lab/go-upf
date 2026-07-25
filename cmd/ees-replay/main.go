package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"

	"github.com/free5gc/go-upf/internal/ees"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	var (
		listenAddress = flag.String("listen", "127.0.0.8:8088", "Nupf Event Exposure listen address")
		datasetPath   = flag.String("dataset", "", "Parquet file or directory to replay")
		speed         = flag.Float64("speed", 100, "logical replay speed multiplier")
		batchInterval = flag.Duration(
			"batch-interval", 0,
			"physical delay between notification windows; zero derives it from repPeriod and speed",
		)
		clockAnchorRaw = flag.String(
			"clock-anchor", "",
			"RFC3339 timestamp for the first replay window; empty uses current UTC time",
		)
		defaultPeriod = flag.Duration(
			"default-report-period", 10*time.Second,
			"fallback reporting period when the request omits repPeriod",
		)
	)
	flag.Parse()

	var clockAnchor time.Time
	if *clockAnchorRaw != "" {
		parsed, err := time.Parse(time.RFC3339Nano, *clockAnchorRaw)
		if err != nil {
			return fmt.Errorf("parse clock-anchor: %w", err)
		}
		clockAnchor = parsed
	}

	logger, err := zap.NewProduction()
	if err != nil {
		return fmt.Errorf("create logger: %w", err)
	}
	defer func() {
		if syncErr := logger.Sync(); syncErr != nil {
			fmt.Fprintln(os.Stderr, syncErr)
		}
	}()

	notifier := ees.NewNotifier(logger)
	replayer, err := ees.NewStandaloneReplayManager(ees.StandaloneReplayConfig{
		DatasetPath:   *datasetPath,
		Speed:         *speed,
		BatchInterval: *batchInterval,
		ClockAnchor:   clockAnchor,
	}, notifier, logger)
	if err != nil {
		return err
	}
	defer replayer.Close()

	store := ees.NewSubscriptionStore("replay")
	eventServer := ees.NewStandaloneServer(store, logger, replayer, *defaultPeriod)
	httpServer := &http.Server{
		Addr:              *listenAddress,
		Handler:           eventServer.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	serverErrors := make(chan error, 1)
	go func() {
		logger.Info("standalone EES replay listening",
			zap.String("listenAddress", *listenAddress),
			zap.String("datasetPath", *datasetPath),
		)
		serverErrors <- httpServer.ListenAndServe()
	}()

	signalContext, stop := signal.NotifyContext(
		context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	select {
	case <-signalContext.Done():
	case err = <-serverErrors:
		if !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("standalone EES replay server: %w", err)
		}
		return nil
	}

	shutdownContext, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err = httpServer.Shutdown(shutdownContext); err != nil {
		return fmt.Errorf("shutdown standalone EES replay server: %w", err)
	}
	return nil
}
