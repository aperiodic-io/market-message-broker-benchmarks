//go:build !linux

package bench

import "time"

func pacerThread() {}

func preciseSleep(ns int64) { time.Sleep(time.Duration(ns)) }

func backgroundThread() {}
