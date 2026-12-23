// Package obs sets up structured JSON logging shared by every component.
package obs

import (
	"log/slog"
	"os"
	"strings"
)

// NewLogger returns a JSON slog logger tagged with the component and instance
// name, so logs from two replicas of the same service can be told apart.
func NewLogger(component string) *slog.Logger {
	level := slog.LevelInfo
	switch strings.ToLower(os.Getenv("LOG_LEVEL")) {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	}
	h := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level})
	l := slog.New(h).With("component", component, "instance", InstanceID())
	slog.SetDefault(l)
	return l
}

// InstanceID identifies this process: INSTANCE_ID, else hostname+pid.
func InstanceID() string {
	if v := os.Getenv("INSTANCE_ID"); v != "" {
		return v
	}
	h, _ := os.Hostname()
	return h + "-" + itoa(os.Getpid())
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var b [20]byte
	n := len(b)
	for i > 0 {
		n--
		b[n] = byte('0' + i%10)
		i /= 10
	}
	return string(b[n:])
}
