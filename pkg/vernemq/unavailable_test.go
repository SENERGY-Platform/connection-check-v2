/*
 * Copyright (c) 2026 InfAI (CC SES)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package vernemq

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// answers the first failures requests with status, every later one with table
type flakyBroker struct {
	mux      sync.Mutex
	status   int
	failures int
	table    []Subscription
	requests int
}

func (this *flakyBroker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	this.mux.Lock()
	defer this.mux.Unlock()
	this.requests++
	if this.requests <= this.failures {
		// the empty body of a vmq_ql_query that crashed on a late reply
		w.WriteHeader(this.status)
		return
	}
	_ = json.NewEncoder(w).Encode(SubscriptionWrapper{Table: this.table})
}

func newFlakyVerne(t *testing.T, broker *flakyBroker) *Vernemq {
	t.Helper()
	verne, _ := newTestVerne(t, &fakeBroker{})
	server := httptest.NewServer(broker)
	t.Cleanup(server.Close)
	verne.apiUrl = server.URL
	return verne
}

func TestLiveQueryRetriesServerErrorUntilSuccess(t *testing.T) {
	broker := &flakyBroker{status: http.StatusInternalServerError, failures: 2, table: []Subscription{{ClientId: "c1", Topic: "t1"}}}
	verne := newFlakyVerne(t, broker)
	result, err := verne.ConfirmTopic("t1")
	if err != nil {
		t.Fatal(err)
	}
	if !result {
		t.Error("expected the retry to find the subscription")
	}
	if broker.requests != 3 {
		t.Errorf("expected 3 requests, got %v", broker.requests)
	}
	expectMetric(t, verne, "test_verne_requests_failed", "2")
}

func TestLiveQueryGivesUpAfterRetriesAsUnavailable(t *testing.T) {
	broker := &flakyBroker{status: http.StatusInternalServerError, failures: 100}
	verne := newFlakyVerne(t, broker)
	_, err := verne.ConfirmClient("c1")
	if !errors.Is(err, ErrUnavailable) {
		t.Errorf("expected ErrUnavailable, got %v", err)
	}
	if broker.requests != 1+len(verne.liveRetryWaits) {
		t.Errorf("expected %v requests, got %v", 1+len(verne.liveRetryWaits), broker.requests)
	}
}

func TestLiveQueryDoesNotRetryClientError(t *testing.T) {
	broker := &flakyBroker{status: http.StatusUnauthorized, failures: 100}
	verne := newFlakyVerne(t, broker)
	_, err := verne.ConfirmTopic("t1")
	if err == nil {
		t.Fatal("expected an error")
	}
	if errors.Is(err, ErrUnavailable) {
		t.Error("a 4xx points at our configuration, not at the broker, and must not count as an outage")
	}
	if broker.requests != 1 {
		t.Errorf("expected 1 request, got %v", broker.requests)
	}
}

func TestUnreachableBrokerIsUnavailable(t *testing.T) {
	verne, _ := newTestVerne(t, &fakeBroker{})
	server := httptest.NewServer(http.NotFoundHandler())
	verne.apiUrl = server.URL
	server.Close()
	_, err := verne.ConfirmTopic("t1")
	if !errors.Is(err, ErrUnavailable) {
		t.Errorf("expected ErrUnavailable, got %v", err)
	}
	if err := verne.refresh(); !errors.Is(err, ErrUnavailable) {
		t.Errorf("expected ErrUnavailable from the refresh, got %v", err)
	}
}

func TestMissingOrStaleSnapshotIsUnavailable(t *testing.T) {
	broker := &fakeBroker{table: []Subscription{{ClientId: "c1", Topic: "t1"}}}
	verne, now := newTestVerne(t, broker)
	if _, err := verne.CheckTopic("t1"); !errors.Is(err, ErrUnavailable) {
		t.Errorf("expected ErrUnavailable before the first snapshot, got %v", err)
	}
	if err := verne.refresh(); err != nil {
		t.Fatal(err)
	}
	*now = now.Add(verne.maxAge + time.Second)
	if _, err := verne.CheckClient("c1"); !errors.Is(err, ErrUnavailable) {
		t.Errorf("expected ErrUnavailable for a stale snapshot, got %v", err)
	}
}

func TestSnapshotTimestampMetricFollowsRequestTime(t *testing.T) {
	broker := &fakeBroker{table: []Subscription{{ClientId: "c1", Topic: "t1"}}}
	verne, now := newTestVerne(t, broker)
	requested := *now
	broker.onRequest = func(*http.Request) { *now = now.Add(3 * time.Second) }
	if err := verne.refresh(); err != nil {
		t.Fatal(err)
	}
	expectMetric(t, verne, "test_verne_snapshot_timestamp_seconds", strconv.FormatFloat(float64(requested.Unix()), 'g', -1, 64))
}

func TestAvailabilityIsLoggedOnlyOnChange(t *testing.T) {
	verne, _ := newTestVerne(t, &fakeBroker{})
	unavailable := &statusError{code: http.StatusInternalServerError, status: "500 Internal Server Error"}
	other := errors.New("unable to unmarshal vernemq session list")
	lines := captureLog(t, verne, func() {
		for _, err := range []error{unavailable, unavailable, unavailable, nil, nil, other, unavailable, other, unavailable} {
			verne.reportAvailability(err)
		}
	})
	expected := []string{
		"WARN vernemq unavailable, checks that need a subscription or session state fail until it recovers",
		"INFO vernemq available again",
		"WARN vernemq unavailable, checks that need a subscription or session state fail until it recovers",
	}
	if len(lines) != len(expected) {
		t.Fatalf("expected %v, got %v", expected, lines)
	}
	for i := range expected {
		if lines[i] != expected[i] {
			t.Errorf("line %v: expected %q, got %q", i, expected[i], lines[i])
		}
	}
}

// runs fn with verne's logger writing into a pipe and returns every line as "LEVEL msg"
func captureLog(t *testing.T, verne *Vernemq, fn func()) (lines []string) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout := os.Stdout
	os.Stdout = w
	verne.config.LogLevel = "info"
	verne.config.GetLogger()
	os.Stdout = stdout
	done := make(chan []string)
	go func() {
		var result []string
		scanner := bufio.NewScanner(r)
		for scanner.Scan() {
			line := struct {
				Level string `json:"level"`
				Msg   string `json:"msg"`
			}{}
			if json.Unmarshal(scanner.Bytes(), &line) == nil {
				result = append(result, line.Level+" "+line.Msg)
			}
		}
		done <- result
	}()
	fn()
	w.Close()
	lines = <-done
	_, _ = io.Copy(io.Discard, r)
	return lines
}

// reads the metric through the exposition endpoint, the way prometheus scrapes it
func expectMetric(t *testing.T, verne *Vernemq, name string, value string) {
	t.Helper()
	recorder := httptest.NewRecorder()
	verne.metrics.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	for _, line := range strings.Split(recorder.Body.String(), "\n") {
		if fields := strings.Fields(line); len(fields) == 2 && fields[0] == name {
			if fields[1] != value {
				t.Errorf("metric %v = %v, expected %v", name, fields[1], value)
			}
			return
		}
	}
	t.Errorf("metric %v not found in:\n%v", name, recorder.Body.String())
}
