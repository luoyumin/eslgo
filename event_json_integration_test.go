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
	"testing"
	"time"

	"github.com/luoyumin/eslgo/command"
	"github.com/stretchr/testify/require"
)

// Subscribe as JSON against a live FreeSWITCH and confirm the event is parsed
// (GetName works) — i.e. readJSONEvent turns the JSON payload into usable headers.
func TestIntegrationJSONEvents(t *testing.T) {
	conn := itDial(t)
	defer conn.ExitAndClose()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, conn.EnableEvents(ctx, "json"))

	got := make(chan string, 4)
	conn.RegisterEventListener(EventListenAll, func(e *Event) {
		if e.GetName() == "BACKGROUND_JOB" {
			select {
			case got <- e.GetHeader("Job-UUID"):
			default:
			}
		}
	})

	_, err := conn.SendCommand(ctx, command.API{Command: "status", Background: true})
	require.NoError(t, err)

	select {
	case job := <-got:
		t.Logf("parsed JSON BACKGROUND_JOB event, Job-UUID=%s", job)
	case <-time.After(8 * time.Second):
		t.Fatal("no parsed JSON BACKGROUND_JOB event (readJSONEvent not producing headers?)")
	}
}
