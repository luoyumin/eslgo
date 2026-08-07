# eslgo

[![PkgGoDev](https://pkg.go.dev/badge/github.com/luoyumin/eslgo)](https://pkg.go.dev/github.com/luoyumin/eslgo)
[![Go Report Card](https://goreportcard.com/badge/github.com/luoyumin/eslgo)](https://goreportcard.com/report/github.com/luoyumin/eslgo)
[![GitHub license](https://img.shields.io/github/license/luoyumin/eslgo)](https://github.com/luoyumin/eslgo/blob/v1/LICENSE)

**eslgo** is a [FreeSWITCH™](https://freeswitch.com/) ESL (Event Socket Library) client/server library for GoLang, written from the ground up in idiomatic Go. It supports both inbound and outbound ESL connections and is designed to handle production traffic at thousands of calls per second.

> **This is a fork of [percipia/eslgo](https://github.com/percipia/eslgo)** with added control over how long outbound connections linger before closing (see [What's different in this fork](#whats-different-in-this-fork)). All credit for the original library goes to Percipia and Andrew Querol — see [Credits](#credits).

## What's different in this fork

FreeSWITCH's `linger` lets a socket stay open after a channel hangs up so you can still receive trailing events (`CHANNEL_HANGUP_COMPLETE`, CDR events, etc.). This fork adds two related pieces on top of upstream:

**1. `linger <seconds>` command** — ask FreeSWITCH to linger for a bounded number of seconds instead of the all-or-nothing `linger` / `nolinger`:

```go
// linger for 30 seconds; pass a time.Duration
_, _ = conn.SendCommand(ctx, command.Linger{Enabled: true, Seconds: 30 * time.Second})
```

| `command.Linger`                                | ESL sent    |
|-------------------------------------------------|-------------|
| `{Enabled: true, Seconds: 30 * time.Second}`    | `linger 30` |
| `{Enabled: true}` (zero duration)               | `linger`    |
| `{Enabled: false}`                              | `nolinger`  |

**2. `Conn.SetCloseDelay` for outbound connections** — control how long eslgo waits after FreeSWITCH disconnects before it closes the socket, giving your handler a grace window to finish processing:

```go
conn.SetCloseDelay(30 * time.Second) // close 30s after disconnect
// SetCloseDelay(0)  -> close immediately (default)
// SetCloseDelay(<0) -> never auto-close on disconnect (caller-managed)
```

> **Note:** both `Linger.Seconds` and `SetCloseDelay` take a `time.Duration` and are honoured at second granularity, so pass durations like `30 * time.Second`.

## Install

```
go get github.com/luoyumin/eslgo
```

```go
import "github.com/luoyumin/eslgo"
```

## Overview

- Inbound ESL connection (client)
- Outbound ESL server
- Event listeners by UUID or for all events
  - `Unique-Id`
  - `Application-UUID`
  - `Job-UUID`
- `context` support for cancelling requests
- All command types abstracted out
  - Send custom data by implementing the `Command` interface — `BuildMessage() string`
- Bounded `linger` and configurable close-delay for outbound connections *(this fork)*
- Basic helpers for common tasks
  - DTMF
  - Call origination
  - Call answer / hangup
  - Audio playback

## Examples

Buildable examples live under the [`example`](example) directory.

### Outbound ESL Server

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/luoyumin/eslgo"
)

func main() {
	// Start listening. This is a blocking call.
	log.Fatalln(eslgo.ListenAndServe(":8084", handleConnection))
}

func handleConnection(ctx context.Context, conn *eslgo.Conn, response *eslgo.RawResponse) {
	fmt.Printf("Got connection! %#v\n", response)

	// Place a foreground (api) call to user/100 and play an audio file as the bLeg, no exported variables.
	response, err := conn.OriginateCall(
		ctx,
		false,
		eslgo.Leg{CallURL: "user/100"},
		eslgo.Leg{CallURL: "&playback(misc/ivr-to_hear_screaming_monkeys.wav)"},
		map[string]string{},
	)
	fmt.Println("Call Originated: ", response, err)
}
```

### Inbound ESL Client

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/luoyumin/eslgo"
)

func main() {
	// Connect to FreeSWITCH.
	conn, err := eslgo.Dial("127.0.0.1:8021", "ClueCon", func() {
		fmt.Println("Inbound Connection Disconnected")
	})
	if err != nil {
		fmt.Println("Error connecting", err)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	// Place a background (bgapi) call to user/100 and play an audio file as the bLeg, no exported variables.
	response, err := conn.OriginateCall(
		ctx,
		true,
		eslgo.Leg{CallURL: "user/100"},
		eslgo.Leg{CallURL: "&playback(misc/ivr-to_hear_screaming_monkeys.wav)"},
		map[string]string{},
	)
	fmt.Println("Call Originated: ", response, err)

	// Close the connection after a short sleep.
	time.Sleep(60 * time.Second)
	conn.ExitAndClose()
}
```

## Credits

This project is a fork of **[percipia/eslgo](https://github.com/percipia/eslgo)**, originally written by **Andrew Querol** and Percipia. The original license and copyright notices are preserved in every source file and in [`LICENSE`](LICENSE). Huge thanks to the upstream authors — this fork only adds the `linger` / close-delay features described above on top of their work.

## License

eslgo is licensed under the **Mozilla Public License 2.0 (MPL-2.0)**, the same license as the upstream project. See [`LICENSE`](LICENSE) for the full text.
