/*
 * Copyright (c) 2020 Percipia
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * Contributor(s):
 * Andrew Querol <aquerol@percipia.com>
 * luoyumin <https://github.com/luoyumin>
 */
package eslgo

import (
	"io"
	"net/textproto"
	"strings"
)

// readESLHeader is a lenient replacement for textproto.Reader.ReadMIMEHeader for
// the FreeSWITCH ESL wire format. FreeSWITCH permits characters in variable /
// header names (for example "variable_fish,(sticks)~_1") that Go's strict MIME
// reader rejects as malformed, which previously caused the whole message to be
// discarded (upstream issue percipia/eslgo#45).
//
// It follows the same wire format — "name: value" lines terminated by a blank
// line — but accepts any byte except ':' in the name. Names are canonicalized by
// textproto (valid tokens like Event-Name / Unique-ID resolve exactly as before;
// special-character names are stored verbatim), so GetHeader/HasHeader behave
// identically. A line with no colon is skipped rather than aborting the block, so
// one odd line no longer drops the headers that follow it.
func readESLHeader(r *textproto.Reader) (textproto.MIMEHeader, error) {
	headers := make(textproto.MIMEHeader)
	for {
		line, err := r.ReadLine()
		if err != nil {
			// A truncated block is still worth returning what we parsed rather than
			// dropping the whole message.
			if err == io.EOF && len(headers) > 0 {
				return headers, nil
			}
			return headers, err
		}
		if line == "" {
			// Blank line terminates the header block.
			return headers, nil
		}
		idx := strings.IndexByte(line, ':')
		if idx < 0 {
			// No colon: nothing sane to do with this line, skip it.
			continue
		}
		key := textproto.TrimString(line[:idx])
		value := textproto.TrimString(line[idx+1:])
		headers.Add(key, value)
	}
}
