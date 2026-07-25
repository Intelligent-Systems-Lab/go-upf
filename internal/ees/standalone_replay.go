package ees

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/parquet-go/parquet-go"
	"go.uber.org/zap"
)

type StandaloneReplayConfig struct {
	DatasetPath   string
	Speed         float64
	BatchInterval time.Duration
	ClockAnchor   time.Time
}

type NotificationSender interface {
	NotifyContext(context.Context, *Subscription, []UsageMeasures) error
}

type StandaloneReplayManager struct {
	config   StandaloneReplayConfig
	files    []string
	notifier NotificationSender
	logger   *zap.Logger

	mu      sync.Mutex
	runs    map[string]*standaloneReplayRun
	results map[string]error
	closed  bool
}

type standaloneReplayRun struct {
	cancel context.CancelFunc
	done   chan struct{}
}

func NewStandaloneReplayManager(
	config StandaloneReplayConfig,
	notifier NotificationSender,
	logger *zap.Logger,
) (*StandaloneReplayManager, error) {
	if notifier == nil {
		return nil, errors.New("standalone replay notifier is required")
	}
	if logger == nil {
		logger = zap.NewNop()
	}
	if config.Speed <= 0 {
		return nil, errors.New("standalone replay speed must be positive")
	}
	if config.BatchInterval < 0 {
		return nil, errors.New("standalone replay batch interval must not be negative")
	}
	files, err := replayDatasetFiles(config.DatasetPath)
	if err != nil {
		return nil, err
	}
	return &StandaloneReplayManager{
		config:   config,
		files:    files,
		notifier: notifier,
		logger:   logger,
		runs:     make(map[string]*standaloneReplayRun),
		results:  make(map[string]error),
	}, nil
}

func (manager *StandaloneReplayManager) Start(subscription *Subscription) error {
	if subscription == nil || subscription.ID == "" {
		return errors.New("standalone replay subscription is invalid")
	}
	cloned := cloneReplaySubscription(subscription)
	ctx, cancel := context.WithCancel(context.Background())
	run := &standaloneReplayRun{cancel: cancel, done: make(chan struct{})}

	manager.mu.Lock()
	if manager.closed {
		manager.mu.Unlock()
		cancel()
		return errors.New("standalone replay manager is closed")
	}
	if _, exists := manager.runs[cloned.ID]; exists {
		manager.mu.Unlock()
		cancel()
		return errors.New("standalone replay already active")
	}
	delete(manager.results, cloned.ID)
	manager.runs[cloned.ID] = run
	manager.mu.Unlock()

	go manager.run(ctx, cloned, run)
	return nil
}

func (manager *StandaloneReplayManager) Stop(subscriptionID string) {
	manager.mu.Lock()
	run := manager.runs[subscriptionID]
	manager.mu.Unlock()
	if run == nil {
		return
	}
	run.cancel()
	<-run.done
}

func (manager *StandaloneReplayManager) Close() {
	manager.mu.Lock()
	if manager.closed {
		manager.mu.Unlock()
		return
	}
	manager.closed = true
	runs := make([]*standaloneReplayRun, 0, len(manager.runs))
	for _, run := range manager.runs {
		runs = append(runs, run)
	}
	manager.mu.Unlock()

	for _, run := range runs {
		run.cancel()
	}
	for _, run := range runs {
		<-run.done
	}
}

func (manager *StandaloneReplayManager) Done(subscriptionID string) (<-chan struct{}, bool) {
	manager.mu.Lock()
	defer manager.mu.Unlock()
	run, ok := manager.runs[subscriptionID]
	if ok {
		return run.done, true
	}
	if _, completed := manager.results[subscriptionID]; !completed {
		return nil, false
	}
	done := make(chan struct{})
	close(done)
	return done, true
}

func (manager *StandaloneReplayManager) Result(subscriptionID string) (error, bool) {
	manager.mu.Lock()
	defer manager.mu.Unlock()
	err, ok := manager.results[subscriptionID]
	return err, ok
}

func (manager *StandaloneReplayManager) run(
	ctx context.Context,
	subscription *Subscription,
	run *standaloneReplayRun,
) {
	var result error
	defer func() {
		manager.mu.Lock()
		if manager.runs[subscription.ID] == run {
			delete(manager.runs, subscription.ID)
		}
		manager.results[subscription.ID] = result
		close(run.done)
		manager.mu.Unlock()
	}()

	windows, err := manager.loadWindows(ctx, subscription)
	if err != nil {
		result = err
		manager.logger.Error("standalone replay dataset load failed",
			zap.String("subscriptionId", subscription.ID),
			zap.Error(err),
		)
		return
	}
	if len(windows) == 0 {
		result = errors.New("standalone replay found no matching dataset rows")
		manager.logger.Warn("standalone replay found no matching dataset rows",
			zap.String("subscriptionId", subscription.ID),
			zap.String("targetUeIP", subscription.Target.UeIPAddress),
		)
		return
	}

	pace := manager.config.BatchInterval
	if pace == 0 {
		pace = time.Duration(float64(time.Duration(subscription.PeriodSec)*time.Second) / manager.config.Speed)
		if pace < time.Millisecond {
			pace = time.Millisecond
		}
	}

	for index, measures := range windows {
		if index > 0 {
			timer := time.NewTimer(pace)
			select {
			case <-ctx.Done():
				if !timer.Stop() {
					<-timer.C
				}
				result = ctx.Err()
				return
			case <-timer.C:
			}
		}
		if err = manager.notifier.NotifyContext(ctx, subscription, measures); err != nil {
			result = fmt.Errorf("standalone replay notification failed: %w", err)
			manager.logger.Warn("standalone replay notification failed",
				zap.String("subscriptionId", subscription.ID),
				zap.Int("windowIndex", index),
				zap.Error(err),
			)
			return
		}
	}
}

func (manager *StandaloneReplayManager) loadWindows(
	ctx context.Context,
	subscription *Subscription,
) ([][]UsageMeasures, error) {
	periodSec := subscription.PeriodSec
	if periodSec <= 0 {
		return nil, errors.New("standalone replay requires a positive reporting period")
	}

	var packets []parsedPacket
	globalOffset := 0.0
	for _, filePath := range manager.files {
		rows, err := readReplayRows(ctx, filePath, subscription)
		if err != nil {
			return nil, err
		}
		if len(rows) == 0 {
			continue
		}
		sort.Slice(rows, func(i, j int) bool {
			return rows[i].Timestamp < rows[j].Timestamp
		})
		minTimestamp := rows[0].Timestamp
		maxTimestamp := rows[len(rows)-1].Timestamp
		for _, row := range rows {
			if row.Len < 0 {
				continue
			}
			packets = append(packets, parsedPacket{
				ueIP:      row.UeIP,
				timestamp: globalOffset + row.Timestamp - minTimestamp,
				pktLen:    uint64(row.Len),
				isUplink:  row.Direction == "0",
			})
		}
		globalOffset += maxTimestamp - minTimestamp + 0.001
	}
	if len(packets) == 0 {
		return nil, nil
	}

	period := float64(periodSec)
	accum := make(map[windowKey]*counterAccum)
	for _, packet := range packets {
		windowIndex := int(math.Floor(packet.timestamp / period))
		accumulatePacket(accum, windowKey{
			ueIP:        packet.ueIP,
			windowIndex: windowIndex,
		}, packet)
	}

	anchor := manager.config.ClockAnchor
	if anchor.IsZero() {
		anchor = time.Now().UTC()
	}
	windowIndices := make([]int, 0, len(accum))
	seenWindows := make(map[int]struct{})
	for key := range accum {
		if _, exists := seenWindows[key.windowIndex]; !exists {
			seenWindows[key.windowIndex] = struct{}{}
			windowIndices = append(windowIndices, key.windowIndex)
		}
	}
	sort.Ints(windowIndices)

	windows := make([][]UsageMeasures, 0, len(windowIndices))
	for _, windowIndex := range windowIndices {
		keys := make([]windowKey, 0)
		for key := range accum {
			if key.windowIndex == windowIndex {
				keys = append(keys, key)
			}
		}
		sort.Slice(keys, func(i, j int) bool {
			return keys[i].ueIP < keys[j].ueIP
		})
		measures := make([]UsageMeasures, 0, len(keys))
		for _, key := range keys {
			counter := accum[key]
			start := anchor.Add(time.Duration(windowIndex*periodSec) * time.Second)
			measure := UsageMeasures{
				Key:            SessionKey{LocalSEID: uint64(windowIndex + 1)},
				ULBytesDelta:   counter.ulBytes,
				DLBytesDelta:   counter.dlBytes,
				ULPacketsDelta: counter.ulPkts,
				DLPacketsDelta: counter.dlPkts,
				StartTime:      start,
				EndTime:        start.Add(time.Duration(periodSec) * time.Second),
				UeIpv4Addr:     key.ueIP,
			}
			computeThroughputIfPossible(&measure)
			measures = append(measures, measure)
		}
		windows = append(windows, measures)
	}
	return windows, nil
}

func readReplayRows(
	ctx context.Context,
	filePath string,
	subscription *Subscription,
) (rows []ParquetRow, resultErr error) {
	file, err := os.Open(filePath)
	if err != nil {
		return nil, fmt.Errorf("open replay dataset %s: %w", filePath, err)
	}
	defer func() {
		resultErr = errors.Join(resultErr, file.Close())
	}()

	reader := parquet.NewReader(file)
	defer func() {
		resultErr = errors.Join(resultErr, reader.Close())
	}()
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}
		var row ParquetRow
		err = reader.Read(&row)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read replay dataset %s: %w", filePath, err)
		}
		if row.UeIP == "" || !matchesSubscriptionFilter(subscription, row.UeIP) {
			continue
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func replayDatasetFiles(datasetPath string) ([]string, error) {
	if strings.TrimSpace(datasetPath) == "" {
		return nil, errors.New("standalone replay dataset path is required")
	}
	info, err := os.Stat(datasetPath)
	if err != nil {
		return nil, fmt.Errorf("stat standalone replay dataset: %w", err)
	}
	if !info.IsDir() {
		if strings.EqualFold(filepath.Ext(datasetPath), ".parquet") {
			return []string{datasetPath}, nil
		}
		return nil, errors.New("standalone replay dataset file must use .parquet extension")
	}

	entries, err := os.ReadDir(datasetPath)
	if err != nil {
		return nil, fmt.Errorf("read standalone replay dataset directory: %w", err)
	}
	files := make([]string, 0)
	for _, entry := range entries {
		if !entry.IsDir() && strings.EqualFold(filepath.Ext(entry.Name()), ".parquet") {
			files = append(files, filepath.Join(datasetPath, entry.Name()))
		}
	}
	sort.Strings(files)
	if len(files) == 0 {
		return nil, errors.New("standalone replay dataset directory contains no parquet files")
	}
	return files, nil
}

func cloneReplaySubscription(subscription *Subscription) *Subscription {
	cloned := *subscription
	cloned.MeasurementTypes = append([]MeasurementType(nil), subscription.MeasurementTypes...)
	cloned.AppIds = append([]string(nil), subscription.AppIds...)
	cloned.TrafficFilters = append([]FlowInformation(nil), subscription.TrafficFilters...)
	cloned.Snapshots = make(map[SessionKey]Counters)
	return &cloned
}
