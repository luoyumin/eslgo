//go:build integration

/*
 * Copyright (c) 2020 Percipia
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * Contributor(s):
 * luoyumin <https://github.com/luoyumin>
 */
package eslgo

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/luoyumin/eslgo/command"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func itAddr() string {
	if v := os.Getenv("ESL_ADDR"); v != "" {
		return v
	}
	return "127.0.0.1:8021"
}

func itPassword() string {
	if v := os.Getenv("ESL_PASSWORD"); v != "" {
		return v
	}
	return "ClueCon"
}

func itDial(t *testing.T) *Conn {
	t.Helper()
	conn, err := Dial(itAddr(), itPassword(), func() {})
	require.NoError(t, err, "Dial/auth to FreeSWITCH failed")
	return conn
}

// Basic connectivity: dial, authenticate, and run `api status`.
func TestIntegrationStatus(t *testing.T) {
	conn := itDial(t)
	defer conn.ExitAndClose()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	res, err := conn.SendCommand(ctx, command.API{Command: "status"})
	require.NoError(t, err)
	t.Logf("status reply:\n%s", res)
	assert.NotEmpty(t, res.Body)
}

// End-to-end event pipeline: a `bgapi status` produces a BACKGROUND_JOB event.
func TestIntegrationBackgroundJobEvent(t *testing.T) {
	conn := itDial(t)
	defer conn.ExitAndClose()

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	require.NoError(t, conn.EnableEvents(ctx))

	var once sync.Once
	got := make(chan string, 1)
	id := conn.RegisterEventListener(EventListenAll, func(e *Event) {
		if e.GetName() == "BACKGROUND_JOB" {
			once.Do(func() { got <- e.GetHeader("Job-UUID") })
		}
	})
	defer conn.RemoveEventListener(EventListenAll, id)

	_, err := conn.SendCommand(ctx, command.API{Command: "status", Background: true})
	require.NoError(t, err)

	select {
	case job := <-got:
		t.Logf("received BACKGROUND_JOB event, Job-UUID=%s", job)
	case <-ctx.Done():
		t.Fatal("did not receive BACKGROUND_JOB event in time")
	}
}

// Stress connect/auth/command/disconnect to shake out races (run with -race).
func TestIntegrationChurn(t *testing.T) {
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn, err := Dial(itAddr(), itPassword(), func() {})
			if err != nil {
				t.Errorf("dial: %v", err)
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_, _ = conn.SendCommand(ctx, command.API{Command: "status"})
			cancel()
			conn.ExitAndClose()
		}()
	}
	wg.Wait()
}
