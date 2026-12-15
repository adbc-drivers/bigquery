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
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"cloud.google.com/go/auth"
	"cloud.google.com/go/bigquery"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/googleapis/gax-go/v2"
	"github.com/googleapis/gax-go/v2/apierror"
	"google.golang.org/api/googleapi"
	"google.golang.org/grpc/codes"
)

const (
	redactedValue             = "[REDACTED]"
	parseLocationHeaderPrefix = "failed to parse Location header "
)

// sanitizeURL strips userinfo, query parameters, and fragments from rawURL.
// Unparsable or opaque URLs (including schemeless host:port/path values) are
// replaced with redactedValue.
func sanitizeURL(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil || u.Opaque != "" {
		return redactedValue
	}
	u.User = nil
	u.RawQuery = ""
	u.ForceQuery = false
	u.Fragment = ""
	u.RawFragment = ""
	return u.String()
}

// redactURLs returns err.Error() with every *url.Error URL and malformed
// redirect Location error in err's tree sanitized.
func redactURLs(err error) string {
	if err == nil {
		return ""
	}
	type replacement struct {
		raw   string
		clean string
	}
	var urlReplacements []replacement
	var msgReplacements []replacement
	var walk func(error)
	walk = func(e error) {
		if e == nil {
			return
		}
		switch x := e.(type) {
		case *url.Error:
			if clean := sanitizeURL(x.URL); x.URL != "" && clean != x.URL {
				urlReplacements = append(urlReplacements, replacement{raw: x.URL, clean: clean})
			}
			walk(x.Err)
		case interface{ Unwrap() []error }:
			for _, c := range x.Unwrap() {
				walk(c)
			}
		case interface{ Unwrap() error }:
			walk(x.Unwrap())
		default:
			// net/http wraps malformed redirect Location headers as plain text
			// ("failed to parse Location header %q: %v") without wrapping *url.Error.
			if s := e.Error(); strings.HasPrefix(s, parseLocationHeaderPrefix) {
				msgReplacements = append(msgReplacements, replacement{
					raw:   s,
					clean: strings.TrimSpace(parseLocationHeaderPrefix),
				})
			}
		}
	}
	walk(err)
	if len(urlReplacements) == 0 && len(msgReplacements) == 0 {
		return err.Error()
	}
	msg := err.Error()
	slices.SortFunc(msgReplacements, func(a, b replacement) int {
		return cmp.Compare(len(b.raw), len(a.raw))
	})
	for _, r := range msgReplacements {
		msg = strings.ReplaceAll(msg, r.raw, r.clean)
	}
	// Replace longest raw URLs first so a shorter prefix URL cannot clobber a
	// longer URL before it is matched. Replace quoted forms before unquoted ones
	// because (*url.Error).Error formats URLs with %q.
	slices.SortFunc(urlReplacements, func(a, b replacement) int {
		return cmp.Compare(len(b.raw), len(a.raw))
	})
	for _, r := range urlReplacements {
		msg = strings.ReplaceAll(msg, strconv.Quote(r.raw), strconv.Quote(r.clean))
	}
	for _, r := range urlReplacements {
		msg = strings.ReplaceAll(msg, r.raw, r.clean)
	}
	return msg
}

func quoteIdentifier(ident string) string {
	return fmt.Sprintf("`%s`", strings.ReplaceAll(ident, "`", "\\`"))
}

// XXX: Google SDK badness.  We can't use Wait here because queries that
// *fail* with a rateLimitExceeded (e.g. too many metadata operations) will
// get the *polling* retried infinitely in Google's SDK (I believe the SDK
// wants to retry "polling for job status" rate limit exceeded but doesn't
// differentiate between them because googleapi.CheckResponse appears to put
// the API error from the response object as an error of the API call, from
// digging around using a debugger.  In other words, it seems to be confusing
// "I got an error that my API request was rate limited" and "I got an error
// that my job was rate limited" because their internal APIs mix both errors
// into a single error path.)
func safeWaitForJob(ctx context.Context, logger *slog.Logger, job *bigquery.Job) (js *bigquery.JobStatus, err error) {
	logger.DebugContext(ctx, "waiting for job", "id", job.ID())
	backoff := gax.Backoff{
		Initial:    50 * time.Millisecond,
		Multiplier: 1.3,
		Max:        60 * time.Second,
	}

	// dry-run jobs already have a status. as an optimization, poll LastStatus (which is a simple getter)
	js = job.LastStatus()
	if js != nil && (js.Err() != nil || js.Done()) {
		logger.DebugContext(ctx, "job complete", "id", job.ID())
		return js, nil
	}

	for {
		js, err = func() (*bigquery.JobStatus, error) {
			ctxWithDeadline, cancel := context.WithTimeout(ctx, time.Minute*5)
			defer cancel()
			js, err := job.Status(ctxWithDeadline)
			if err != nil {
				return nil, err
			}
			return js, err
		}()

		if err != nil {
			// Note that we do not retry cancellations because we
			// can't differentiate between our own timeout and the
			// user-supplied deadline. We can retry "rate limited"
			// here because job.Status does not behave like job.Wait
			// and does not put the job's error into the API call's
			// error.
			if isRetryableError(err) {
				duration := backoff.Pause()
				logger.DebugContext(ctx, "retry job", "id", job.ID(), "backoff", duration, "error", redactURLs(err))
				if err := gax.Sleep(ctx, duration); err != nil {
					return nil, err
				}

				continue
			}
			logger.DebugContext(ctx, "job failed", "id", job.ID(), "error", redactURLs(err))
			return nil, errToAdbcErr(adbc.StatusInternal, err, "poll job status")
		}

		if js.Err() != nil || js.Done() {
			break
		}

		duration := backoff.Pause()
		logger.DebugContext(ctx, "job not complete", "id", job.ID(), "backoff", duration)
		if err := gax.Sleep(ctx, duration); err != nil {
			return nil, err
		}
	}
	logger.DebugContext(ctx, "job complete", "id", job.ID())
	return
}

func isRetryableError(err error) bool {
	// Modeled on retryableError in bigquery.go
	switch {
	case err == nil:
		return false
	case err == io.ErrUnexpectedEOF:
		return true
	case err.Error() == "http2: stream closed":
		return true
	}

	retryableReasons := []string{"backendError", "internalError"}
	switch e := err.(type) {
	case *googleapi.Error:
		var reason string
		if len(e.Errors) > 0 {
			reason = e.Errors[0].Reason

			if slices.Contains(retryableReasons, reason) {
				return true
			}
		}

		if slices.Contains([]int{http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout}, e.Code) {
			return true
		}

	case *url.Error:
		for _, r := range []string{"connection refused", "connection reset"} {
			if strings.Contains(e.Error(), r) {
				return true
			}
		}

	case interface{ Temporary() bool }:
		if e.Temporary() {
			return true
		}
	}

	return isRetryableError(errors.Unwrap(err))
}

// errToAdbcErr converts an error to an ADBC error, using the metadata from
// Google API errors if possible and including the supplied context
func errToAdbcErr(defaultStatus adbc.Status, err error, errContext string, contextArgs ...any) error {
	if adbcErr, ok := errors.AsType[adbc.Error](err); ok {
		return adbcErr
	} else if errors.Is(err, context.Canceled) {
		return adbc.Error{
			Code: adbc.StatusCancelled,
			Msg:  fmt.Sprintf("[bq] cancelled %s: %s", fmt.Sprintf(errContext, contextArgs...), redactURLs(err)),
		}
	} else if errors.Is(err, context.DeadlineExceeded) {
		return adbc.Error{
			Code: adbc.StatusTimeout,
			Msg:  fmt.Sprintf("[bq] deadline exceeded: %s", fmt.Sprintf(errContext, contextArgs...)),
		}
	}

	adbcErr := adbc.Error{
		Code: defaultStatus,
	}
	var msg strings.Builder
	msg.WriteString("[bq] Could not")
	fmt.Fprintf(&msg, " %s", fmt.Sprintf(errContext, contextArgs...))
	msg.WriteString(": ")

	statusCode := -1
	if httpErr, ok := errors.AsType[*googleapi.Error](err); ok {
		statusCode = httpErr.Code
		fmt.Fprintf(&msg, "%d %s: %s", httpErr.Code, http.StatusText(httpErr.Code), httpErr.Message)
		if httpErr.Code == http.StatusForbidden {
			for _, item := range httpErr.Errors {
				switch item.Reason {
				case "accessDenied", "billingNotEnabled", "blocked":
					adbcErr.Code = adbc.StatusUnauthorized
				}
			}
		}
	} else if apiErr, ok := errors.AsType[*apierror.APIError](err); ok {
		// Despite all the structure inside the error, there isn't a great way to
		// extract or map it onto anything (e.g. there are two types of errors
		// depending on whether HTTP or gRPC is used, but you can't actually
		// branch on that because the HTTP error is not exposed to you)
		st := apiErr.GRPCStatus()
		if st != nil {
			fmt.Fprintf(&msg, "%s: %s", st.Code().String(), st.Message())
			// use HTTP error codes for consistency
			// https://github.com/googleapis/googleapis/blob/d10ac9249540add035ce07b6a54028ab643e1532/google/rpc/code.proto#L32
			switch st.Code() {
			case codes.Aborted:
				adbcErr.Code = adbc.StatusCancelled
				statusCode = http.StatusConflict
			case codes.AlreadyExists:
				adbcErr.Code = adbc.StatusAlreadyExists
				statusCode = http.StatusConflict
			case codes.Canceled:
				adbcErr.Code = adbc.StatusCancelled
				statusCode = 499 // ClientCancelledRequest
			case codes.DataLoss:
				adbcErr.Code = adbc.StatusInternal
				statusCode = http.StatusInternalServerError
			case codes.DeadlineExceeded:
				adbcErr.Code = adbc.StatusTimeout
				statusCode = http.StatusGatewayTimeout
			case codes.FailedPrecondition:
				adbcErr.Code = adbc.StatusInvalidArgument
				statusCode = http.StatusBadRequest
			case codes.Internal:
				adbcErr.Code = adbc.StatusInternal
				statusCode = http.StatusInternalServerError
			case codes.InvalidArgument:
				adbcErr.Code = adbc.StatusInvalidArgument
				statusCode = http.StatusBadRequest
			case codes.NotFound:
				adbcErr.Code = adbc.StatusNotFound
				statusCode = http.StatusNotFound
			case codes.OK:
				adbcErr.Code = adbc.StatusUnknown
				statusCode = http.StatusInternalServerError
			case codes.OutOfRange:
				adbcErr.Code = adbc.StatusInvalidArgument
				statusCode = http.StatusBadRequest
			case codes.PermissionDenied:
				adbcErr.Code = adbc.StatusUnauthorized
				statusCode = http.StatusForbidden
			case codes.ResourceExhausted:
				adbcErr.Code = adbc.StatusInternal
				statusCode = http.StatusTooManyRequests
			case codes.Unauthenticated:
				adbcErr.Code = adbc.StatusUnauthenticated
				statusCode = http.StatusUnauthorized
			case codes.Unavailable:
				adbcErr.Code = adbc.StatusIO
				statusCode = http.StatusServiceUnavailable
			case codes.Unimplemented:
				adbcErr.Code = adbc.StatusNotImplemented
				statusCode = http.StatusNotImplemented
			case codes.Unknown:
				adbcErr.Code = adbc.StatusUnknown
				statusCode = http.StatusInternalServerError
			default:
				adbcErr.Code = adbc.StatusUnknown
				statusCode = http.StatusInternalServerError
			}
		} else {
			msg.WriteString(redactURLs(apiErr))
		}
	} else if urlErr, ok := errors.AsType[*url.Error](err); ok {
		fmt.Fprintf(&msg, "failed to %s %s", urlErr.Op, sanitizeURL(urlErr.URL))
		if urlErr.Err != nil {
			fmt.Fprintf(&msg, ": %s", redactURLs(urlErr.Err))
		}
	} else if bqErr, ok := errors.AsType[*bigquery.Error](err); ok {
		fmt.Fprintf(&msg, "%s: %s (%s)", bqErr.Reason, bqErr.Message, bqErr.Location)

		switch bqErr.Reason {
		case "accessDenied", "billingNotEnabled", "blocked":
			adbcErr.Code = adbc.StatusUnauthorized
		case "attributeError", "badRequest", "billingTierLimitExceeded", "invalid", "invalidQuery", "invalidUser":
			adbcErr.Code = adbc.StatusInvalidArgument
		case "backendError", "jobBackendError", "jobInternalError", "jobRateLimitExceeded", "quotaExceeded", "rateLimitExceeded", "resourceInUse", "resourcesExceeded":
			adbcErr.Code = adbc.StatusInternal
		case "duplicate":
			adbcErr.Code = adbc.StatusAlreadyExists
		case "notFound", "tableUnavailable":
			adbcErr.Code = adbc.StatusNotFound
		case "notImplemented":
			adbcErr.Code = adbc.StatusNotImplemented
		case "proxyAuthenticationRequired", "responseTooLarge":
			adbcErr.Code = adbc.StatusIO
		case "stopped":
			adbcErr.Code = adbc.StatusCancelled
		case "timeout":
			adbcErr.Code = adbc.StatusTimeout
		}
	} else {
		msg.WriteString(redactURLs(err))
	}

	if authErr, ok := errors.AsType[*auth.Error](err); ok && statusCode <= 0 {
		statusCode = authErr.Response.StatusCode
	}

	switch statusCode {
	case http.StatusBadRequest:
		adbcErr.Code = adbc.StatusInvalidArgument
	case http.StatusNotFound:
		adbcErr.Code = adbc.StatusNotFound
	case http.StatusUnauthorized:
		adbcErr.Code = adbc.StatusUnauthorized
	}

	adbcErr.Msg = msg.String()

	if isReauthError(err.Error()) {
		adbcErr.Code = adbc.StatusUnauthorized
		adbcErr.Msg += ". " + reauthGuidance
	}

	return adbcErr
}

const reauthGuidance = "Your Google Workspace admin requires re-authentication (RAPT). " +
	"Consider using a service account instead of user credentials, or re-authenticate " +
	"interactively with 'gcloud auth application-default login'. " +
	"See https://support.google.com/a/answer/9368756"

func isReauthError(s string) bool {
	return strings.Contains(s, "invalid_rapt") || strings.Contains(s, "reauth related error")
}

func retryWithBackoff(ctx context.Context, context string, maxAttempts int, backoff gax.Backoff, f func() (bool, error)) error {
	attempt := 0
	for {
		complete, err := f()
		if complete {
			return err
		}

		duration := backoff.Pause()
		if sleepErr := gax.Sleep(ctx, duration); sleepErr != nil {
			return err
		}
		attempt++

		if attempt >= maxAttempts {
			msg := fmt.Sprintf("[bq] could not %s: maximum retry attempts exceeded", context)
			if err != nil {
				msg += ": " + redactURLs(err)
			}
			return adbc.Error{
				Code: adbc.StatusInternal,
				Msg:  msg,
			}
		}
	}
}

func retry(ctx context.Context, context string, f func() (bool, error)) error {
	backoff := gax.Backoff{
		Initial:    100 * time.Millisecond,
		Multiplier: 2.0,
		Max:        15 * time.Second,
	}
	return retryWithBackoff(ctx, context, 20, backoff, f)
}

// parseBoolOption sets *dst from an adbc.OptionValueEnabled or
// adbc.OptionValueDisabled option value.
func parseBoolOption(key string, value string, dst *bool) error {
	switch value {
	case adbc.OptionValueEnabled:
		*dst = true
	case adbc.OptionValueDisabled:
		*dst = false
	default:
		return adbc.Error{
			Code: adbc.StatusInvalidArgument,
			Msg:  fmt.Sprintf("[bq] invalid value for %s: %q (expected %s or %s)", key, value, adbc.OptionValueEnabled, adbc.OptionValueDisabled),
		}
	}
	return nil
}

func validatePositiveIntOption(key string, value int64, maxVal int) (int, error) {
	if value < 1 {
		return 0, adbc.Error{
			Code: adbc.StatusInvalidArgument,
			Msg:  fmt.Sprintf("[bq] invalid value for %s: %d (must be >= 1)", key, value),
		}
	}
	if value > int64(maxVal) {
		return 0, adbc.Error{
			Code: adbc.StatusInvalidArgument,
			Msg:  fmt.Sprintf("[bq] invalid value for %s: %d (must be <= %d)", key, value, maxVal),
		}
	}
	return int(value), nil
}
