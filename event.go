/*
 * Copyright (c) 2020 Percipia
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * Contributor(s):
 * Andrew Querol <aquerol@percipia.com>
 */
package eslgo

import (
	"bufio"
	"bytes"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"net/textproto"
	"net/url"
	"strconv"
	"strings"
)

type EventListener func(event *Event)

type Event struct {
	Headers textproto.MIMEHeader
	Body    []byte
}

const (
	EventListenAll = "ALL"
)

func readPlainEvent(body []byte) (*Event, error) {
	reader := bufio.NewReader(bytes.NewReader(body))
	headers := make(textproto.MIMEHeader)

	// Parse the header block leniently. FreeSWITCH permits variable/header names
	// containing characters (commas, parentheses, ...) that Go's strict MIME
	// reader rejects, which would otherwise make it discard perfectly valid events
	// (upstream issue percipia/eslgo#45). We split each line on its first ':';
	// values stay url-encoded on the wire and are decoded by GetHeader.
	for {
		line, err := reader.ReadString('\n')
		if err != nil && err != io.EOF {
			return nil, err
		}
		trimmed := strings.TrimRight(line, "\r\n")
		if trimmed != "" {
			if idx := strings.IndexByte(trimmed, ':'); idx >= 0 {
				key := textproto.TrimString(trimmed[:idx])
				value := textproto.TrimString(trimmed[idx+1:])
				headers.Add(key, value)
			}
		}
		if err == io.EOF {
			return &Event{Headers: headers}, nil
		}
		if trimmed == "" {
			break // blank line terminates the header block; a body may follow
		}
	}

	event := &Event{
		Headers: headers,
	}

	if contentLength := headers.Get("Content-Length"); len(contentLength) > 0 {
		length, err := strconv.Atoi(contentLength)
		if err != nil {
			return event, err
		}
		if length < 0 {
			return event, fmt.Errorf("invalid negative Content-Length: %d", length)
		}
		event.Body = make([]byte, length)
		_, err = io.ReadFull(reader, event.Body)
		if err != nil {
			return event, err
		}
	}

	return event, nil
}

// readXMLEvent parses a FreeSWITCH `text/event-xml` payload. FreeSWITCH wraps an
// event as <event><headers><Header-Name>value</Header-Name>...</headers>
// <body>...</body></event>. We walk the document tolerantly: any leaf element
// carrying text under <headers> becomes a header, <body> becomes the body, and
// container elements are ignored. Values are exposed through GetHeader like a
// plain event, so callers use events the same way regardless of format.
func readXMLEvent(body []byte) (*Event, error) {
	event := &Event{
		Headers: make(textproto.MIMEHeader),
	}
	decoder := xml.NewDecoder(bytes.NewReader(body))
	var stack []string
	for {
		token, err := decoder.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return event, err
		}
		switch t := token.(type) {
		case xml.StartElement:
			stack = append(stack, t.Name.Local)
		case xml.EndElement:
			if len(stack) > 0 {
				stack = stack[:len(stack)-1]
			}
		case xml.CharData:
			if len(stack) == 0 {
				continue
			}
			text := strings.TrimSpace(string(t))
			if text == "" {
				continue
			}
			switch name := stack[len(stack)-1]; name {
			case "event", "headers":
				// container elements, no direct value
			case "body":
				event.Body = append(event.Body, text...)
			default:
				event.Headers.Set(name, text)
			}
		}
	}
	return event, nil
}

// readJSONEvent parses a FreeSWITCH `text/event-json` payload: a flat JSON
// object whose keys are event headers and whose optional "_body" key holds the
// event body. Values are exposed through GetHeader just like a plain event, so
// callers use events the same way regardless of the subscribed format.
func readJSONEvent(body []byte) (*Event, error) {
	var raw map[string]interface{}
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, err
	}

	event := &Event{
		Headers: make(textproto.MIMEHeader),
	}
	for key, value := range raw {
		str, ok := value.(string)
		if !ok {
			// FreeSWITCH encodes header values as strings, but be robust to any
			// non-string value rather than dropping the whole event.
			str = fmt.Sprintf("%v", value)
		}
		if key == "_body" {
			event.Body = []byte(str)
			continue
		}
		event.Headers.Set(key, str)
	}
	return event, nil
}

// GetName Helper function that returns the event name header
func (e Event) GetName() string {
	return e.GetHeader("Event-Name")
}

// HasHeader Helper to check if the Event has a header
func (e Event) HasHeader(header string) bool {
	_, ok := e.Headers[textproto.CanonicalMIMEHeaderKey(header)]
	return ok
}

// GetHeader Helper function that calls e.Header.Get
func (e Event) GetHeader(header string) string {
	value, _ := url.PathUnescape(e.Headers.Get(header))
	return value
}

// String Implement the Stringer interface for pretty printing (%v)
func (e Event) String() string {
	var builder strings.Builder
	builder.WriteString(fmt.Sprintf("%s\n", e.GetName()))
	for key, values := range e.Headers {
		builder.WriteString(fmt.Sprintf("%s: %#v\n", key, values))
	}
	builder.Write(e.Body)
	return builder.String()
}

// GoString Implement the GoStringer interface for pretty printing (%#v)
func (e Event) GoString() string {
	return e.String()
}
