package main

import (
	"errors"
	"net/http"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginabi"
)

// The CPA ABI's request-scoped code explicitly stops credential rotation and
// skips host credential cooldown. The plugin's own account guard enforces
// upstream restrictions; do not turn human verification into a retryable 429.
// Preserve the original reason in the message and HTTP status. A transport
// error during execution cannot prove the request was not submitted.
func executorFailClosed(err error) error {
	var e *pluginabi.Error
	if !errors.As(err, &e) {
		return err
	}
	switch {
	case e.HTTPStatus == http.StatusUnauthorized,
		e.HTTPStatus == http.StatusForbidden,
		e.HTTPStatus == http.StatusConflict,
		e.HTTPStatus == http.StatusTooManyRequests,
		e.HTTPStatus >= 500:
		out := *e
		if out.Code != pluginabi.ErrorCodeRequestScoped && out.Code != pluginabi.ErrorCodeStreamTruncated {
			out.Message = out.Code + ": " + out.Message
			out.Code = pluginabi.ErrorCodeRequestScoped
		}
		out.Retryable = false
		out.CredentialScoped = false
		if out.HTTPStatus == http.StatusUnauthorized || out.HTTPStatus == http.StatusForbidden {
			out.RetryAfterSeconds = 0
		}
		return &out
	default:
		return err
	}
}
