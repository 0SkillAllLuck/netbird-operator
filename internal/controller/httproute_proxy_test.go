// SPDX-License-Identifier: BSD-3-Clause

package controller

import (
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/go-openapi/testify/v2/assert"

	netbird "github.com/netbirdio/netbird/shared/management/client/rest"
)

// A route has to be withdrawn when NetBird refuses its settings, but not when
// NetBird cannot be asked, or an outage would take every published route down.
func TestAsInvalidRoute(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"no error", nil, false},
		{"invalid route", fmt.Errorf("wrapped: %w", invalidRoute("bad")), true},
		{"unprocessable", &netbird.APIError{StatusCode: http.StatusUnprocessableEntity}, true},
		{"domain not validated", &netbird.APIError{StatusCode: http.StatusPreconditionFailed}, true},
		{"token expired", &netbird.APIError{StatusCode: http.StatusUnauthorized}, false},
		{"missing permission", &netbird.APIError{StatusCode: http.StatusForbidden}, false},
		{"rate limited", &netbird.APIError{StatusCode: http.StatusTooManyRequests}, false},
		{"server error", &netbird.APIError{StatusCode: http.StatusInternalServerError}, false},
		{"connection error", errors.New("connection refused"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, got := asInvalidRoute(tc.err)
			assert.EqualT(t, tc.want, got)
		})
	}
}
