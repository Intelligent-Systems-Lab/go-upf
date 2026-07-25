package ees

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
	"go.uber.org/zap"
)

func TestStandaloneReplayFiltersTargetAndStopsBeforeNextWindow(t *testing.T) {
	dataset := writeReplayDataset(t, []ParquetRow{
		{Timestamp: 0, Direction: "0", Len: 100, UeIP: "10.10.0.1"},
		{Timestamp: 1, Direction: "1", Len: 50, UeIP: "10.10.0.2"},
		{Timestamp: 11, Direction: "1", Len: 25, UeIP: "10.10.0.1"},
	})
	sender := newRecordingNotificationSender(nil)
	manager, err := NewStandaloneReplayManager(StandaloneReplayConfig{
		DatasetPath:   dataset,
		Speed:         1,
		BatchInterval: time.Hour,
		ClockAnchor:   time.Date(2026, 7, 25, 12, 0, 0, 0, time.UTC),
	}, sender, zap.NewNop())
	if err != nil {
		t.Fatalf("NewStandaloneReplayManager failed: %v", err)
	}
	defer manager.Close()

	subscription := replayTestSubscription("sub-1", "10.10.0.1")
	if err = manager.Start(subscription); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	first := waitReplayCall(t, sender.calls)
	if len(first.measures) != 1 ||
		first.measures[0].UeIpv4Addr != "10.10.0.1" ||
		first.measures[0].ULBytesDelta != 100 {
		t.Fatalf("target filtering mismatch: %+v", first.measures)
	}

	manager.Stop(subscription.ID)
	if remaining := len(sender.calls); remaining != 0 {
		t.Fatalf("received %d notification(s) after Stop", remaining)
	}
	result, ok := manager.Result(subscription.ID)
	if !ok || !errors.Is(result, context.Canceled) {
		t.Fatalf("unexpected stopped result: result=%v ok=%v", result, ok)
	}
}

func TestStandaloneReplayRunsSubscriptionsIndependently(t *testing.T) {
	dataset := writeReplayDataset(t, []ParquetRow{
		{Timestamp: 0, Direction: "0", Len: 100, UeIP: "10.10.0.1"},
		{Timestamp: 0, Direction: "1", Len: 200, UeIP: "10.10.0.2"},
	})
	sender := newRecordingNotificationSender(nil)
	manager, err := NewStandaloneReplayManager(StandaloneReplayConfig{
		DatasetPath:   dataset,
		Speed:         100,
		BatchInterval: time.Millisecond,
	}, sender, zap.NewNop())
	if err != nil {
		t.Fatalf("NewStandaloneReplayManager failed: %v", err)
	}
	defer manager.Close()

	first := replayTestSubscription("sub-a", "10.10.0.1")
	second := replayTestSubscription("sub-b", "10.10.0.2")
	if err = manager.Start(first); err != nil {
		t.Fatalf("start first: %v", err)
	}
	firstDone, ok := manager.Done(first.ID)
	if !ok {
		t.Fatal("first replay has no completion signal")
	}
	if err = manager.Start(second); err != nil {
		t.Fatalf("start second: %v", err)
	}
	secondDone, ok := manager.Done(second.ID)
	if !ok {
		t.Fatal("second replay has no completion signal")
	}

	calls := []replayNotificationCall{
		waitReplayCall(t, sender.calls),
		waitReplayCall(t, sender.calls),
	}
	<-firstDone
	<-secondDone
	seen := make(map[string]string)
	for _, call := range calls {
		if len(call.measures) != 1 {
			t.Fatalf("unexpected measures: %+v", call.measures)
		}
		seen[call.subscriptionID] = call.measures[0].UeIpv4Addr
	}
	if seen["sub-a"] != "10.10.0.1" || seen["sub-b"] != "10.10.0.2" {
		t.Fatalf("cross-subscription target leakage: %v", seen)
	}
}

func TestStandaloneReplayReportsNoMatchingTargetWithoutSendingOtherUEData(t *testing.T) {
	dataset := writeReplayDataset(t, []ParquetRow{
		{Timestamp: 0, Direction: "0", Len: 100, UeIP: "10.10.0.2"},
	})
	sender := newRecordingNotificationSender(nil)
	manager, err := NewStandaloneReplayManager(StandaloneReplayConfig{
		DatasetPath: dataset,
		Speed:       100,
	}, sender, zap.NewNop())
	if err != nil {
		t.Fatalf("NewStandaloneReplayManager failed: %v", err)
	}
	defer manager.Close()

	subscription := replayTestSubscription("sub-no-match", "10.10.0.1")
	if err = manager.Start(subscription); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	done, ok := manager.Done(subscription.ID)
	if !ok {
		t.Fatal("missing completion signal")
	}
	<-done
	result, ok := manager.Result(subscription.ID)
	if !ok || result == nil ||
		!strings.Contains(result.Error(), "no matching dataset rows") {
		t.Fatalf("unexpected no-match result: result=%v ok=%v", result, ok)
	}
	if len(sender.calls) != 0 {
		t.Fatal("no-match replay sent data for another UE")
	}
}

func TestStandaloneReplaySendsStandardNotificationAndStopsOnCallbackFailure(t *testing.T) {
	dataset := writeReplayDataset(t, []ParquetRow{
		{Timestamp: 0, Direction: "0", Len: 100, UeIP: "10.10.0.1"},
	})
	notifications := make(chan NotificationData, 1)
	callbackStatus := http.StatusNoContent
	callback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		var payload NotificationData
		if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
			t.Errorf("decode notification: %v", err)
		}
		notifications <- payload
		w.WriteHeader(callbackStatus)
	}))
	defer callback.Close()

	manager, err := NewStandaloneReplayManager(StandaloneReplayConfig{
		DatasetPath: dataset,
		Speed:       100,
	}, NewNotifier(zap.NewNop()), zap.NewNop())
	if err != nil {
		t.Fatalf("NewStandaloneReplayManager failed: %v", err)
	}
	subscription := replayTestSubscription("sub-success", "10.10.0.1")
	subscription.NotifURI = callback.URL
	if err = manager.Start(subscription); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	done, ok := manager.Done(subscription.ID)
	if !ok {
		t.Fatal("missing completion signal")
	}
	payload := waitNotification(t, notifications)
	<-done
	if payload.CorrelationId != subscription.NotifyCorrelationID ||
		len(payload.NotificationItems) != 1 ||
		payload.NotificationItems[0].UeIpv4Addr != "10.10.0.1" {
		t.Fatalf("unexpected notification: %+v", payload)
	}
	if result, resultOK := manager.Result(subscription.ID); !resultOK || result != nil {
		t.Fatalf("unexpected success result: result=%v ok=%v", result, resultOK)
	}

	callbackStatus = http.StatusOK
	failing := replayTestSubscription("sub-failure", "10.10.0.1")
	failing.NotifURI = callback.URL
	if err = manager.Start(failing); err != nil {
		t.Fatalf("start failing callback: %v", err)
	}
	failingDone, ok := manager.Done(failing.ID)
	if !ok {
		t.Fatal("missing failure completion signal")
	}
	_ = waitNotification(t, notifications)
	<-failingDone
	if result, ok := manager.Result(failing.ID); !ok || result == nil {
		t.Fatalf("callback failure was not terminal: result=%v ok=%v", result, ok)
	}
	manager.Close()
}

func TestStandaloneReplayCloseCancelsActiveRuns(t *testing.T) {
	dataset := writeReplayDataset(t, []ParquetRow{
		{Timestamp: 0, Direction: "0", Len: 100, UeIP: "10.10.0.1"},
		{Timestamp: 11, Direction: "0", Len: 100, UeIP: "10.10.0.1"},
	})
	sender := newRecordingNotificationSender(nil)
	manager, err := NewStandaloneReplayManager(StandaloneReplayConfig{
		DatasetPath:   dataset,
		Speed:         1,
		BatchInterval: time.Hour,
	}, sender, zap.NewNop())
	if err != nil {
		t.Fatalf("NewStandaloneReplayManager failed: %v", err)
	}
	subscription := replayTestSubscription("sub-close", "10.10.0.1")
	if err = manager.Start(subscription); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	done, ok := manager.Done(subscription.ID)
	if !ok {
		t.Fatal("missing completion signal")
	}
	_ = waitReplayCall(t, sender.calls)
	manager.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Close did not finish active replay")
	}
	if len(sender.calls) != 0 {
		t.Fatal("Close allowed another notification")
	}
}

func writeReplayDataset(t *testing.T, rows []ParquetRow) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "traffic.parquet")
	file, err := os.Create(path)
	if err != nil {
		t.Fatalf("create dataset: %v", err)
	}
	writer := parquet.NewGenericWriter[ParquetRow](file)
	if _, err = writer.Write(rows); err != nil {
		t.Fatalf("write dataset: %v", err)
	}
	if err = writer.Close(); err != nil {
		t.Fatalf("close parquet writer: %v", err)
	}
	if err = file.Close(); err != nil {
		t.Fatalf("close dataset: %v", err)
	}
	return path
}

func replayTestSubscription(id, ueIP string) *Subscription {
	return &Subscription{
		ID:                  id,
		NotifURI:            "http://127.0.0.1/callback",
		NotifyCorrelationID: "corr-" + id,
		NfID:                "smf-instance",
		Event:               EventUserDataUsageMeasures,
		Granularity:         GranularityPerSession,
		Mode:                ModePeriodic,
		PeriodSec:           10,
		Target:              TargetScope{UeIPAddress: ueIP},
		MeasurementTypes:    []MeasurementType{MeasureVolume, MeasureThroughput},
	}
}

type replayNotificationCall struct {
	subscriptionID string
	measures       []UsageMeasures
}

type recordingNotificationSender struct {
	mu      sync.Mutex
	calls   chan replayNotificationCall
	sendErr error
}

func newRecordingNotificationSender(sendErr error) *recordingNotificationSender {
	return &recordingNotificationSender{
		calls:   make(chan replayNotificationCall, 16),
		sendErr: sendErr,
	}
}

func (sender *recordingNotificationSender) NotifyContext(
	ctx context.Context,
	subscription *Subscription,
	measures []UsageMeasures,
) error {
	cloned := append([]UsageMeasures(nil), measures...)
	select {
	case sender.calls <- replayNotificationCall{
		subscriptionID: subscription.ID,
		measures:       cloned,
	}:
	case <-ctx.Done():
		return ctx.Err()
	}
	sender.mu.Lock()
	err := sender.sendErr
	sender.mu.Unlock()
	return err
}

func waitReplayCall(t *testing.T, calls <-chan replayNotificationCall) replayNotificationCall {
	t.Helper()
	select {
	case call := <-calls:
		return call
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for replay notification")
		return replayNotificationCall{}
	}
}

func waitNotification(t *testing.T, notifications <-chan NotificationData) NotificationData {
	t.Helper()
	select {
	case notification := <-notifications:
		return notification
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for HTTP notification")
		return NotificationData{}
	}
}
