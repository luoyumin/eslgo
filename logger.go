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
	"log"
)

type Logger interface {
	Debug(format string, args ...interface{})
	Info(format string, args ...interface{})
	Warn(format string, args ...interface{})
	Error(format string, args ...interface{})
}

type NilLogger struct{}
type NormalLogger struct{}

func (l NormalLogger) Debug(format string, args ...interface{}) {
	log.Print("DEBUG: ")
	log.Printf(format, args...)
}
func (l NormalLogger) Info(format string, args ...interface{}) {
	log.Print("INFO: ")
	log.Printf(format, args...)
}
func (l NormalLogger) Warn(format string, args ...interface{}) {
	log.Print("WARN: ")
	log.Printf(format, args...)
}
func (l NormalLogger) Error(format string, args ...interface{}) {
	log.Print("ERROR: ")
	log.Printf(format, args...)
}

func (l NilLogger) Debug(string, ...interface{}) {}
func (l NilLogger) Info(string, ...interface{})  {}
func (l NilLogger) Warn(string, ...interface{})  {}
func (l NilLogger) Error(string, ...interface{}) {}
