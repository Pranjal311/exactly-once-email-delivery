// Package config reads typed settings from environment variables.
package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// String returns the env var or def.
func String(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// MustString returns the env var or panics: missing required config is a
// startup bug and must fail loudly, never silently default.
func MustString(key string) string {
	v := os.Getenv(key)
	if v == "" {
		panic(fmt.Sprintf("required environment variable %s is not set", key))
	}
	return v
}

// Int returns the env var parsed as int, or def.
func Int(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	i, err := strconv.Atoi(v)
	if err != nil {
		panic(fmt.Sprintf("env %s=%q is not an int: %v", key, v, err))
	}
	return i
}

// Float returns the env var parsed as float64, or def.
func Float(key string, def float64) float64 {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		panic(fmt.Sprintf("env %s=%q is not a float: %v", key, v, err))
	}
	return f
}

// Duration returns the env var parsed as a Go duration, or def.
func Duration(key string, def time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		panic(fmt.Sprintf("env %s=%q is not a duration: %v", key, v, err))
	}
	return d
}
