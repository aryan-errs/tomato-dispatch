// Package config reads all settings from environment variables.
package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

type Config struct {
	Addr        string
	DatabaseURL string
	RedisURL    string

	JWTSecret     string
	JWTTTL        time.Duration
	WebhookSecret string
	// Maximum age of a webhook timestamp before it's treated as a replay.
	WebhookTolerance time.Duration

	// EvalEnabled turns on POST /api/eval/actors for the automated tests.
	EvalEnabled bool

	OfferTTL        time.Duration
	RiderOfflineTTL time.Duration
	DispatchWorkers int

	AnthropicModel string
	// Empty means AI support answers from templates instead of calling Claude.
	AnthropicAPIKey string
}

func Load() (Config, error) {
	c := Config{
		Addr:            env("ADDR", ":"+env("PORT", "8080")),
		DatabaseURL:     env("DATABASE_URL", "postgres://localhost:5432/tomato?sslmode=disable"),
		RedisURL:        env("REDIS_URL", "redis://localhost:6379/0"),
		JWTSecret:       os.Getenv("JWT_SECRET"),
		WebhookSecret:   os.Getenv("PAYMENT_WEBHOOK_SECRET"),
		AnthropicModel:  env("ANTHROPIC_MODEL", "claude-opus-5-5"),
		AnthropicAPIKey: os.Getenv("ANTHROPIC_API_KEY"),
	}
	var err error
	if c.JWTTTL, err = envDuration("JWT_TTL", 24*time.Hour); err != nil {
		return c, err
	}
	if c.WebhookTolerance, err = envDuration("WEBHOOK_TOLERANCE", 5*time.Minute); err != nil {
		return c, err
	}
	if c.OfferTTL, err = envDuration("OFFER_TTL", 30*time.Second); err != nil {
		return c, err
	}
	if c.RiderOfflineTTL, err = envDuration("RIDER_OFFLINE_TTL", 60*time.Second); err != nil {
		return c, err
	}
	if c.DispatchWorkers, err = envInt("DISPATCH_WORKERS", 8); err != nil {
		return c, err
	}
	if c.EvalEnabled, err = envBool("EVAL_ENABLED", false); err != nil {
		return c, err
	}

	if len(c.JWTSecret) < 32 {
		return c, fmt.Errorf("JWT_SECRET must be set and at least 32 characters")
	}
	if c.WebhookSecret == "" {
		return c, fmt.Errorf("PAYMENT_WEBHOOK_SECRET must be set")
	}
	return c, nil
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envDuration(key string, fallback time.Duration) (time.Duration, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration like 30s, got %q", key, v)
	}
	return d, nil
}

func envInt(key string, fallback int) (int, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer, got %q", key, v)
	}
	return n, nil
}

func envBool(key string, fallback bool) (bool, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return false, fmt.Errorf("%s must be true or false, got %q", key, v)
	}
	return b, nil
}
