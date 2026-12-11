//go:build !linux

package bench

import "os"

import "time"

func pacerThread() {}

func preciseSleep(ns int64) { time.Sleep(time.Duration(ns)) }

func backgroundThread() {}

func adviseSequential(*os.File) {}

func dropCached(*os.File, int64) {}
