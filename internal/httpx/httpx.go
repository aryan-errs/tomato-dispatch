// Package httpx holds the JSON helpers and the single error format every endpoint uses:
//
//	{"error": {"code": "ILLEGAL_TRANSITION", "message": "…", "details": {…}}}
package httpx

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
)

// Error is an API error with an HTTP status and a stable, machine-readable code.
type Error struct {
	Status  int            `json:"-"`
	Code    string         `json:"code"`
	Message string         `json:"message"`
	Details map[string]any `json:"details,omitempty"`
}

func (e *Error) Error() string { return e.Code + ": " + e.Message }

func NewError(status int, code, message string) *Error {
	return &Error{Status: status, Code: code, Message: message}
}

// WithDetails returns a copy of e with details attached.
func (e *Error) WithDetails(details map[string]any) *Error {
	c := *e
	c.Details = details
	return &c
}

// Common errors. Feature packages define their own with NewError.
var (
	ErrBadRequest   = NewError(http.StatusBadRequest, "BAD_REQUEST", "the request is malformed")
	ErrUnauthorized = NewError(http.StatusUnauthorized, "UNAUTHORIZED", "a valid bearer token is required")
	ErrForbidden    = NewError(http.StatusForbidden, "FORBIDDEN", "you are not allowed to do this")
	ErrNotFound     = NewError(http.StatusNotFound, "NOT_FOUND", "resource not found")
	ErrInternal     = NewError(http.StatusInternalServerError, "INTERNAL", "something went wrong on our side")
)

// ValidationError collects field errors and becomes a 400 VALIDATION_FAILED.
type ValidationError map[string]string

func (v ValidationError) Add(field, problem string) { v[field] = problem }

func (v ValidationError) Err() error {
	if len(v) == 0 {
		return nil
	}
	fields := make(map[string]any, len(v))
	for k, msg := range v {
		fields[k] = msg
	}
	return NewError(http.StatusBadRequest, "VALIDATION_FAILED", "some fields are invalid").
		WithDetails(map[string]any{"fields": fields})
}

func JSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if body != nil {
		_ = json.NewEncoder(w).Encode(body)
	}
}

// WriteError writes err in the standard format. Unknown errors become a 500 and are logged.
func WriteError(w http.ResponseWriter, r *http.Request, err error) {
	var apiErr *Error
	if !errors.As(err, &apiErr) {
		slog.ErrorContext(r.Context(), "unhandled error", "method", r.Method, "path", r.URL.Path, "err", err)
		apiErr = ErrInternal
	}
	JSON(w, apiErr.Status, map[string]any{"error": apiErr})
}

const maxBodyBytes = 1 << 20

// Decode reads a JSON body into dst, rejecting unknown fields, trailing data and bodies over 1 MiB.
func Decode(w http.ResponseWriter, r *http.Request, dst any) error { return decode(w, r, dst, true) }

// DecodeLoose is Decode but ignores unknown fields, for bodies whose exact shape clients may vary.
func DecodeLoose(w http.ResponseWriter, r *http.Request, dst any) error {
	return decode(w, r, dst, false)
}

func decode(w http.ResponseWriter, r *http.Request, dst any, strict bool) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	if strict {
		dec.DisallowUnknownFields()
	}
	if err := dec.Decode(dst); err != nil {
		return decodeError(err)
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return ErrBadRequest.WithDetails(map[string]any{"reason": "body must contain a single JSON object"})
	}
	return nil
}

func decodeError(err error) error {
	var syntaxErr *json.SyntaxError
	var typeErr *json.UnmarshalTypeError
	var maxErr *http.MaxBytesError
	reason := err.Error()
	switch {
	case errors.Is(err, io.EOF):
		reason = "body is empty"
	case errors.As(err, &syntaxErr):
		reason = fmt.Sprintf("invalid JSON at byte %d", syntaxErr.Offset)
	case errors.As(err, &typeErr):
		reason = fmt.Sprintf("field %q must be %s", typeErr.Field, typeErr.Type)
	case errors.As(err, &maxErr):
		reason = "body is too large"
	case strings.HasPrefix(reason, "json: unknown field "):
		reason = "unknown field " + strings.TrimPrefix(reason, "json: unknown field ")
	}
	return ErrBadRequest.WithDetails(map[string]any{"reason": reason})
}

// Handler adapts a handler that returns an error into an http.HandlerFunc.
func Handler(h func(http.ResponseWriter, *http.Request) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if err := h(w, r); err != nil {
			WriteError(w, r, err)
		}
	}
}
