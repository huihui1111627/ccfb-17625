package main

import "time"

func timeOf(ms int) time.Duration { return time.Duration(ms) * time.Millisecond }
