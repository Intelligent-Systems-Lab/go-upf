package ees

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/zap"
)

func TestStandaloneServerCreateAndDeleteUseRelease18Contract(t *testing.T) {
	store := NewSubscriptionStore("test")
	replayer := &recordingSubscriptionReplayer{}
	server := httptest.NewServer(
		NewStandaloneServer(store, zap.NewNop(), replayer, 10*time.Second).Handler())
	defer server.Close()

	requestBody := `{
		"subscription":{
			"eventList":[{
				"type":"USER_DATA_USAGE_MEASURES",
				"measurementTypes":["VOLUME_MEASUREMENT","THROUGHPUT_MEASUREMENT"],
				"granularityOfMeasurement":"PER_SESSION"
			}],
			"eventNotifyUri":"http://127.0.0.1:9091/callbacks/upf-event-exposure",
			"notifyCorrelationId":"corr-1",
			"eventReportingMode":{"trigger":"PERIODIC","repPeriod":10},
			"nfId":"smf-instance",
			"ueIpAddress":{"ipv4Addr":"10.10.0.1"}
		}
	}`
	createRequest, err := http.NewRequestWithContext(
		context.Background(),
		http.MethodPost,
		server.URL+"/nupf-ee/v1/ee-subscriptions",
		strings.NewReader(requestBody),
	)
	if err != nil {
		t.Fatalf("build POST: %v", err)
	}
	createRequest.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(createRequest)
	if err != nil {
		t.Fatalf("POST failed: %v", err)
	}
	defer func() {
		if closeErr := response.Body.Close(); closeErr != nil {
			t.Errorf("close create response: %v", closeErr)
		}
	}()
	if response.StatusCode != http.StatusCreated {
		t.Fatalf("create status: got %d", response.StatusCode)
	}
	location := response.Header.Get("Location")
	if !strings.HasPrefix(location, server.URL+"/nupf-ee/v1/ee-subscriptions/") {
		t.Fatalf("invalid Location: %q", location)
	}

	var body createSubscriptionResponse
	if err = json.NewDecoder(response.Body).Decode(&body); err != nil {
		t.Fatalf("decode create response: %v", err)
	}
	if body.SubscriptionID == "" ||
		body.Subscription.EventReportingMode.RepPeriod != 10 ||
		body.Subscription.UEIPAddress == nil ||
		body.Subscription.UEIPAddress.IPv4Addr != "10.10.0.1" {
		t.Fatalf("unexpected create response: %+v", body)
	}
	started := replayer.startedSubscriptions()
	if len(started) != 1 || started[0].ID != body.SubscriptionID ||
		started[0].Target.UeIPAddress != "10.10.0.1" {
		t.Fatalf("replay start mismatch: %+v", started)
	}

	deleteRequest, err := http.NewRequestWithContext(
		context.Background(),
		http.MethodDelete,
		location,
		nil,
	)
	if err != nil {
		t.Fatalf("build DELETE: %v", err)
	}
	deleteResponse, err := http.DefaultClient.Do(deleteRequest)
	if err != nil {
		t.Fatalf("DELETE failed: %v", err)
	}
	if closeErr := deleteResponse.Body.Close(); closeErr != nil {
		t.Errorf("close delete response: %v", closeErr)
	}
	if deleteResponse.StatusCode != http.StatusNoContent {
		t.Fatalf("delete status: got %d", deleteResponse.StatusCode)
	}
	if stopped := replayer.stoppedSubscriptions(); len(stopped) != 1 || stopped[0] != body.SubscriptionID {
		t.Fatalf("replay stop mismatch: %v", stopped)
	}
	if _, found := store.GetSubscription(body.SubscriptionID); found {
		t.Fatal("deleted subscription remains in store")
	}
}

func TestStandaloneServerRejectsNonRelease18WireShapes(t *testing.T) {
	server := httptest.NewServer(NewStandaloneServer(
		NewSubscriptionStore("test"),
		zap.NewNop(),
		&recordingSubscriptionReplayer{},
		10*time.Second,
	).Handler())
	defer server.Close()

	valid := []byte(`{
		"subscription":{
			"eventList":[{
				"type":"USER_DATA_USAGE_MEASURES",
				"measurementTypes":["VOLUME_MEASUREMENT"],
				"granularityOfMeasurement":"PER_SESSION"
			}],
			"eventNotifyUri":"http://127.0.0.1/callback",
			"notifyCorrelationId":"corr-1",
			"eventReportingMode":{"trigger":"PERIODIC","repPeriod":10},
			"nfId":"smf-instance",
			"ueIpAddress":{"ipv4Addr":"10.10.0.1"}
		}
	}`)
	tests := map[string][]byte{
		"legacy string IpAddr": bytes.Replace(
			valid, []byte(`{"ipv4Addr":"10.10.0.1"}`), []byte(`"10.10.0.1"`), 1),
		"legacy reportPeriod": bytes.Replace(
			valid, []byte(`"repPeriod"`), []byte(`"reportPeriod"`), 1),
		"invalid IPv4": bytes.Replace(
			valid, []byte(`10.10.0.1`), []byte(`not-an-ip`), 1),
	}
	for name, body := range tests {
		t.Run(name, func(t *testing.T) {
			request, err := http.NewRequestWithContext(
				context.Background(),
				http.MethodPost,
				server.URL+"/nupf-ee/v1/ee-subscriptions",
				bytes.NewReader(body),
			)
			if err != nil {
				t.Fatalf("build POST: %v", err)
			}
			request.Header.Set("Content-Type", "application/json")
			response, err := http.DefaultClient.Do(request)
			if err != nil {
				t.Fatalf("POST failed: %v", err)
			}
			if closeErr := response.Body.Close(); closeErr != nil {
				t.Errorf("close response: %v", closeErr)
			}
			if response.StatusCode != http.StatusBadRequest {
				t.Fatalf("status: got %d", response.StatusCode)
			}
		})
	}
}

type recordingSubscriptionReplayer struct {
	mu      sync.Mutex
	started []*Subscription
	stopped []string
}

func (replayer *recordingSubscriptionReplayer) Start(subscription *Subscription) error {
	replayer.mu.Lock()
	defer replayer.mu.Unlock()
	replayer.started = append(replayer.started, cloneReplaySubscription(subscription))
	return nil
}

func (replayer *recordingSubscriptionReplayer) Stop(subscriptionID string) {
	replayer.mu.Lock()
	defer replayer.mu.Unlock()
	replayer.stopped = append(replayer.stopped, subscriptionID)
}

func (*recordingSubscriptionReplayer) Close() {}

func (replayer *recordingSubscriptionReplayer) startedSubscriptions() []*Subscription {
	replayer.mu.Lock()
	defer replayer.mu.Unlock()
	return append([]*Subscription(nil), replayer.started...)
}

func (replayer *recordingSubscriptionReplayer) stoppedSubscriptions() []string {
	replayer.mu.Lock()
	defer replayer.mu.Unlock()
	return append([]string(nil), replayer.stopped...)
}
