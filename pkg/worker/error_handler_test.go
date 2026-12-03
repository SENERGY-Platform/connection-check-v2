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

package worker

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/SENERGY-Platform/connection-check-v2/pkg/vernemq"
	"github.com/SENERGY-Platform/models/go/models"
)

var errBrokerDown = fmt.Errorf("%w: 500 Internal Server Error:", vernemq.ErrUnavailable)

func newCountingErrorHandler(maxCount int64) (handler func(error), exits *int) {
	exits = new(int)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return getErrorHandler(logger, "check failed", maxCount, func() { *exits++ }), exits
}

func TestErrorHandlerExitsAfterMaxConsecutiveErrors(t *testing.T) {
	handler, exits := newCountingErrorHandler(2)
	for _, err := range []error{errors.New("a"), errors.New("b"), nil, errors.New("c"), errors.New("d")} {
		handler(err)
	}
	if *exits != 0 {
		t.Fatalf("expected no exit while a success resets the count, got %v", *exits)
	}
	handler(errors.New("e"))
	if *exits != 1 {
		t.Errorf("expected an exit on the third consecutive error, got %v", *exits)
	}
}

func TestErrorHandlerNeitherCountsNorResetsOnVerneOutage(t *testing.T) {
	handler, exits := newCountingErrorHandler(1)
	handler(errors.New("a"))
	for i := 0; i < 100; i++ {
		handler(fmt.Errorf("device d%v: checking topics failed: %w", i, errBrokerDown))
	}
	if *exits != 0 {
		t.Fatalf("expected a broker outage not to end the process, got %v exits", *exits)
	}
	handler(errors.New("b"))
	if *exits != 1 {
		t.Errorf("expected the outage not to reset the count of the error before it, got %v exits", *exits)
	}
}

func TestErrorHandlerWithNegativeMaxNeverExits(t *testing.T) {
	handler, exits := newCountingErrorHandler(-1)
	for i := 0; i < 100; i++ {
		handler(errors.New("a"))
	}
	if *exits != 0 {
		t.Errorf("expected no exit, got %v", *exits)
	}
}

func TestFailedDeviceConfirmIsReturnedOnceWithDeviceAndNotLogged(t *testing.T) {
	setup := newGuardSetup(models.ConnectionStateOnline)
	setup.verne.confirmErr = errBrokerDown
	var err error
	levels := captureLogLevels(t, setup, "", func() {
		_, err = setup.worker.runDeviceCheck()
	})
	if !errors.Is(err, vernemq.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable, got %v", err)
	}
	if !strings.Contains(err.Error(), "device d1 (owner o1, local id l1)") {
		t.Errorf("expected the error to name the device, got %q", err.Error())
	}
	if len(levels) != 0 {
		t.Errorf("expected the loop's error handler to be the only one logging, got lines at %v", levels)
	}
	setup.expectLogged(t, 0, 0, 0, 0)
}

func TestFailedHubConfirmIsReturnedOnceWithHubAndNotLogged(t *testing.T) {
	setup := newGuardSetup(models.ConnectionStateOnline)
	setup.verne.confirmErr = errBrokerDown
	var err error
	levels := captureLogLevels(t, setup, "", func() {
		_, err = setup.worker.runHubCheck()
	})
	if !errors.Is(err, vernemq.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable, got %v", err)
	}
	if !strings.Contains(err.Error(), "hub h1 (owner o1)") {
		t.Errorf("expected the error to name the hub, got %q", err.Error())
	}
	if len(levels) != 0 {
		t.Errorf("expected the loop's error handler to be the only one logging, got lines at %v", levels)
	}
	setup.expectLogged(t, 0, 0, 0, 0)
}

type failingLastMessages struct{}

func (failingLastMessages) CheckLastMessages(string, []string, time.Duration) (bool, error) {
	return false, errors.New("last message db down")
}

func TestLastMessageErrorIsNotHiddenBehindVerneOutage(t *testing.T) {
	setup := newGuardSetup(models.ConnectionStateOnline)
	setup.withLastMessages(true)
	setup.worker.lmProvider = failingLastMessages{}
	setup.verne.checkErr = errBrokerDown
	_, err := setup.worker.runDeviceCheck()
	if err == nil {
		t.Fatal("expected an error")
	}
	if errors.Is(err, vernemq.ErrUnavailable) {
		t.Errorf("expected the last message failure to count as an own error, got %v", err)
	}
	if !strings.Contains(err.Error(), "last message db down") {
		t.Errorf("expected the last message failure in the error, got %q", err.Error())
	}
}
