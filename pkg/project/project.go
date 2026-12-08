// Package project defines the application's identity.
// Set build-time values with -ldflags; treat these values as read-only at runtime.
package project

import "os"

var (
	// Name is the application name.
	Name = "kratos-layout"
	// Version is the software version, overridden by the build.
	Version = "dev"
	// ID identifies this process's host, not a durable messaging subscription.
	ID, _ = os.Hostname()
)
