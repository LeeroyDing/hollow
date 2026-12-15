//go:build !darwin

package main

import "fmt"

func runService(args []string) error {
	return fmt.Errorf("hollow service LaunchAgent helper is currently macOS-only; run 'hollow mount' under systemd/Task Scheduler on this platform")
}
