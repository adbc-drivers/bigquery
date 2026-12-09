// Copyright (c) 2025 ADBC Drivers Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//         http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package bigquery

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
	"github.com/adbc-drivers/driverbase-go/testutil"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/googleapis/gax-go/v2"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
)

func TestErrToAdbcErrMapsRestForbidden(t *testing.T) {
	for _, tc := range []struct {
		reason string
		want   adbc.Status
	}{
		{"accessDenied", adbc.StatusUnauthorized},
		{"billingNotEnabled", adbc.StatusUnauthorized},
		{"blocked", adbc.StatusUnauthorized},
		{"rateLimitExceeded", adbc.StatusInternal},
		{"quotaExceeded", adbc.StatusInternal},
		{"", adbc.StatusInternal},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			apiErr := &googleapi.Error{Code: http.StatusForbidden}
			if tc.reason != "" {
				apiErr.Errors = []googleapi.ErrorItem{{Reason: tc.reason}}
			}
			var adbcErr adbc.Error
			require.ErrorAs(t, errToAdbcErr(adbc.StatusInternal, apiErr, "run query"), &adbcErr)
			require.Equal(t, tc.want, adbcErr.Code, adbcErr.Msg)
		})
	}
}

func TestErrToAdbcErrSanitizesURLErrors(t *testing.T) {
	const (
		userVal    = "user-sentinel"
		passVal    = "pass-sentinel"
		queryVal   = "query-param-sentinel"
		fragVal    = "frag-sentinel"
		cleanURL   = "https://bigquery.googleapis.com/bigquery/v2/projects/p/jobs"
		rawURL     = "https://" + userVal + ":" + passVal + "@bigquery.googleapis.com/bigquery/v2/projects/p/jobs?alt=json&key=" + queryVal + "#" + fragVal
		badURL     = "https://" + userVal + ":" + passVal + "@bigquery.googleapis.com:badport/path?key=" + queryVal
		opaqueURL  = "https:" + userVal + ":" + passVal + "@bigquery.googleapis.com/path?key=" + queryVal + "#" + fragVal
		controlURL = "https://" + userVal + ":" + passVal + "@bigquery.googleapis.com/path\x00?key=" + queryVal
	)

	forbidden := []string{userVal, passVal, queryVal, fragVal}

	cases := []struct {
		name     string
		buildErr func() (*url.Error, error)
		wantCode adbc.Status
		wantSubs []string
	}{
		{
			name: "direct canceled url.Error",
			buildErr: func() (*url.Error, error) {
				u := &url.Error{Op: "Get", URL: rawURL, Err: context.Canceled}
				return u, u
			},
			wantCode: adbc.StatusCancelled,
			wantSubs: []string{cleanURL},
		},
		{
			name: "wrapper repeating raw URL and wrapping canceled url.Error",
			buildErr: func() (*url.Error, error) {
				u := &url.Error{Op: "Get", URL: rawURL, Err: context.Canceled}
				return u, fmt.Errorf("request to %s failed: %w", rawURL, u)
			},
			wantCode: adbc.StatusCancelled,
			wantSubs: []string{"request to " + cleanURL + " failed:", cleanURL},
		},
		{
			name: "non-canceled url.Error strips userinfo query and fragment",
			buildErr: func() (*url.Error, error) {
				u := &url.Error{Op: "Post", URL: rawURL, Err: errors.New("connection refused")}
				return u, u
			},
			wantCode: adbc.StatusInternal,
			wantSubs: []string{cleanURL},
		},
		{
			name: "nested url.Error with overlapping URL prefixes sanitizes both",
			buildErr: func() (*url.Error, error) {
				prefixURL := "https://" + userVal + ":" + passVal + "@bigquery.googleapis.com/bigquery/v2/projects/p/jobs?alt=json"
				inner := &url.Error{Op: "Post", URL: rawURL, Err: errors.New("dial failed")}
				outer := &url.Error{Op: "Get", URL: prefixURL, Err: inner}
				return outer, outer
			},
			wantCode: adbc.StatusInternal,
			wantSubs: []string{cleanURL},
		},
		{
			name: "joined url.Errors with overlapping unquoted URL prefixes sanitize all",
			buildErr: func() (*url.Error, error) {
				prefixURL := "https://" + userVal + ":" + passVal + "@bigquery.googleapis.com/bigquery/v2/projects/p/jobs?alt=json"
				first := &url.Error{Op: "Get", URL: prefixURL, Err: context.Canceled}
				second := &url.Error{Op: "Post", URL: rawURL, Err: errors.New("dial failed")}
				return second, fmt.Errorf("first %s then %s: %w", prefixURL, rawURL, errors.Join(first, second))
			},
			wantCode: adbc.StatusCancelled,
			wantSubs: []string{"first " + cleanURL + " then " + cleanURL + ":", cleanURL},
		},
		{
			name: "unparsable URL is redacted",
			buildErr: func() (*url.Error, error) {
				u := &url.Error{Op: "Get", URL: badURL, Err: errors.New("dial failed")}
				return u, u
			},
			wantCode: adbc.StatusInternal,
			wantSubs: []string{"[REDACTED]"},
		},
		{
			name: "opaque URL is redacted",
			buildErr: func() (*url.Error, error) {
				u := &url.Error{Op: "Get", URL: opaqueURL, Err: errors.New("dial failed")}
				return u, u
			},
			wantCode: adbc.StatusInternal,
			wantSubs: []string{"[REDACTED]"},
		},
		{
			name: "canceled url.Error with control character in URL is redacted",
			buildErr: func() (*url.Error, error) {
				u := &url.Error{Op: "Get", URL: controlURL, Err: context.Canceled}
				return u, u
			},
			wantCode: adbc.StatusCancelled,
			wantSubs: []string{"[REDACTED]"},
		},
		{
			name: "custom wrapper preserves its own message while redacting embedded URL",
			buildErr: func() (*url.Error, error) {
				u := &url.Error{Op: "Post", URL: rawURL, Err: context.Canceled}
				return u, customSingleWrapErr{msg: "HTTP 401 from " + rawURL, inner: u}
			},
			wantCode: adbc.StatusCancelled,
			wantSubs: []string{"HTTP 401 from " + cleanURL},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			origURL, err := tc.buildErr()
			savedURL := origURL.URL

			var adbcErr adbc.Error
			require.ErrorAs(t, errToAdbcErr(adbc.StatusInternal, err, "poll job status"), &adbcErr)
			require.Equal(t, tc.wantCode, adbcErr.Code, adbcErr.Msg)
			for _, sub := range tc.wantSubs {
				require.Contains(t, adbcErr.Msg, sub)
			}
			for _, s := range forbidden {
				require.NotContains(t, adbcErr.Msg, s)
			}
			// Original caller error must not be mutated in place.
			require.Equal(t, savedURL, origURL.URL)
		})
	}

	t.Run("url.Error wrapping adbc.Error returns unwrapped adbc.Error", func(t *testing.T) {
		inner := adbc.Error{Code: adbc.StatusUnauthorized, Msg: "[bq] OAuth token error: invalid_grant"}
		origURL := &url.Error{Op: "Get", URL: rawURL, Err: inner}

		got := errToAdbcErr(adbc.StatusInternal, origURL, "run query")
		require.Equal(t, inner, got)
		for _, s := range forbidden {
			require.NotContains(t, got.Error(), s)
		}
		require.Equal(t, rawURL, origURL.URL)
	})

	t.Run("malformed redirect Location header is omitted from error and logs", func(t *testing.T) {
		const signedSig = "redirect-signature-sentinel"
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Location", "https://storage.googleapis.com:badport/bucket/obj?X-Goog-Signature="+signedSig)
			w.WriteHeader(http.StatusFound)
		}))
		defer srv.Close()

		resp, reqErr := srv.Client().Get(srv.URL + "/jobs?key=" + queryVal)
		if resp != nil {
			_ = resp.Body.Close()
		}
		require.Error(t, reqErr)

		var adbcErr adbc.Error
		require.ErrorAs(t, errToAdbcErr(adbc.StatusInternal, reqErr, "poll job status"), &adbcErr)
		require.Equal(t, adbc.StatusInternal, adbcErr.Code)
		require.Contains(t, adbcErr.Msg, srv.URL+"/jobs")
		require.Contains(t, adbcErr.Msg, "failed to parse Location header")
		require.NotContains(t, adbcErr.Msg, queryVal)
		require.NotContains(t, adbcErr.Msg, signedSig)

		var logBuf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		logger.Debug("request failed", "error", redactURLs(reqErr))
		logs := logBuf.String()
		require.Contains(t, logs, srv.URL+"/jobs")
		require.Contains(t, logs, "failed to parse Location header")
		require.NotContains(t, logs, queryVal)
		require.NotContains(t, logs, signedSig)
	})
}

type customSingleWrapErr struct {
	msg   string
	inner error
}

func (e customSingleWrapErr) Error() string { return e.msg }
func (e customSingleWrapErr) Unwrap() error { return e.inner }

func TestRetryWithBackoffSanitizesURLError(t *testing.T) {
	const (
		userVal  = "retry-user-sentinel"
		passVal  = "retry-pass-sentinel"
		queryVal = "retry-query-sentinel"
		cleanURL = "https://bigquery.googleapis.com/bigquery/v2/projects/p/tables/t"
		rawURL   = "https://" + userVal + ":" + passVal + "@bigquery.googleapis.com/bigquery/v2/projects/p/tables/t?key=" + queryVal
	)

	origErr := &url.Error{Op: "Get", URL: rawURL, Err: errors.New("connection reset")}
	err := retryWithBackoff(
		context.Background(),
		"check table availability",
		1,
		gax.Backoff{Initial: time.Nanosecond, Max: time.Nanosecond},
		func() (bool, error) { return false, origErr },
	)

	var adbcErr adbc.Error
	require.ErrorAs(t, err, &adbcErr)
	require.Equal(t, adbc.StatusInternal, adbcErr.Code)
	require.Contains(t, adbcErr.Msg, "maximum retry attempts exceeded")
	require.Contains(t, adbcErr.Msg, cleanURL)
	for _, forbidden := range []string{userVal, passVal, queryVal} {
		require.NotContains(t, adbcErr.Msg, forbidden)
	}
	require.Equal(t, rawURL, origErr.URL)

	nilErr := retryWithBackoff(
		context.Background(),
		"check table availability",
		1,
		gax.Backoff{Initial: time.Nanosecond, Max: time.Nanosecond},
		func() (bool, error) { return false, nil },
	)
	var nilAdbcErr adbc.Error
	require.ErrorAs(t, nilErr, &nilAdbcErr)
	require.Equal(t, adbc.StatusInternal, nilAdbcErr.Code)
	require.Equal(t, "[bq] could not check table availability: maximum retry attempts exceeded", nilAdbcErr.Msg)
}

// A job that never finishes: safeWaitForJob must back off between polls
// rather than re-requesting the status as fast as the API answers.
func TestSafeWaitForJobBacksOffBetweenPolls(t *testing.T) {
	const (
		projectID = "test-project"
		location  = "us-west1"
		jobID     = "never-finishes"
	)

	var polls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		polls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"configuration":{"query":{"query":"SELECT 1","useLegacySql":false}},"jobReference":{"projectId":%q,"location":%q,"jobId":%q},"status":{"state":"RUNNING"}}`, projectID, location, jobID)
	}))
	defer srv.Close()

	client, err := bigquery.NewClient(
		context.Background(),
		projectID,
		option.WithEndpoint(srv.URL+"/bigquery/v2/"),
		option.WithHTTPClient(srv.Client()),
		option.WithoutAuthentication(),
	)
	require.NoError(t, err)
	testutil.CheckedClose(t, client)

	job, err := client.JobFromIDLocation(context.Background(), jobID, location)
	require.NoError(t, err)

	// Only count the polls safeWaitForJob itself makes.
	polls.Store(0)

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	_, err = safeWaitForJob(ctx, logger, job)
	require.Error(t, err, "expected the deadline to end the wait")

	// The backoff starts at 50ms and grows, so a handful of polls fit in the
	// deadline. Without a sleep the loop is bounded only by how fast the
	// server answers, which is hundreds of polls against a local server.
	require.Less(t, polls.Load(), int64(50), "safeWaitForJob polled without backing off")
}

func TestStringToTable(t *testing.T) {
	const (
		defaultProject = "default-proj"
		defaultDataset = "default-ds"
	)

	t.Run("valid formats", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			input       string
			wantProject string
			wantDataset string
			wantTable   string
			wantStr     string
		}{
			{
				name:        "1-part table",
				input:       "my_table",
				wantProject: defaultProject,
				wantDataset: defaultDataset,
				wantTable:   "my_table",
				wantStr:     "default-proj.default-ds.my_table",
			},
			{
				name:        "2-part dataset.table",
				input:       "custom_ds.my_table",
				wantProject: defaultProject,
				wantDataset: "custom_ds",
				wantTable:   "my_table",
				wantStr:     "default-proj.custom_ds.my_table",
			},
			{
				name:        "3-part project.dataset.table",
				input:       "custom_proj.custom_ds.my_table",
				wantProject: "custom_proj",
				wantDataset: "custom_ds",
				wantTable:   "my_table",
				wantStr:     "custom_proj.custom_ds.my_table",
			},
			{
				name:        "4-part PCNT project.catalog.namespace.table",
				input:       "custom_proj.my_catalog.my_namespace.my_table",
				wantProject: "custom_proj",
				wantDataset: "my_catalog.my_namespace",
				wantTable:   "my_table",
				wantStr:     "custom_proj.my_catalog.my_namespace.my_table",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				tbl, err := stringToTable(defaultProject, defaultDataset, tc.input)
				require.NoError(t, err)
				require.Equal(t, tc.wantProject, tbl.ProjectID)
				require.Equal(t, tc.wantDataset, tbl.DatasetID)
				require.Equal(t, tc.wantTable, tbl.TableID)
				require.Equal(t, tc.wantStr, tableToString(tbl))
			})
		}
	})

	t.Run("invalid formats", func(t *testing.T) {
		for _, input := range []string{
			"a.b.c.d.e",
			"a..b",
			"a.b..d",
			".a.b",
			"a.b.",
		} {
			t.Run(input, func(t *testing.T) {
				_, err := stringToTable(defaultProject, defaultDataset, input)
				var adbcErr adbc.Error
				require.ErrorAs(t, err, &adbcErr)
				require.Equal(t, adbc.StatusInvalidArgument, adbcErr.Code)
			})
		}
	})
}
