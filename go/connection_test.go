// Copyright (c) 2026 ADBC Drivers Contributors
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
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"cloud.google.com/go/bigquery"
	"cloud.google.com/go/bigquery/storage/apiv1/storagepb"
	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/adbc-drivers/driverbase-go/testutil"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
	htransport "google.golang.org/api/transport/http"
)

// fakeTableGetter stands in for tables.get: each call takes a second (of
// synctest's fake time), and the getter records how many calls it got and the
// most it had in flight at once. A table named "skip…" yields no info, and
// "fail…" an error.
type fakeTableGetter struct {
	mu          sync.Mutex
	calls       int
	inFlight    int
	maxInFlight int
}

var errFakeGet = errors.New("fake tables.get failure")

func (f *fakeTableGetter) get(_ context.Context, table *bigquery.Table) (*driverbase.TableInfo, error) {
	f.mu.Lock()
	f.calls++
	f.inFlight++
	f.maxInFlight = max(f.maxInFlight, f.inFlight)
	f.mu.Unlock()
	time.Sleep(time.Second)
	f.mu.Lock()
	f.inFlight--
	f.mu.Unlock()

	switch {
	case strings.HasPrefix(table.TableID, "skip"):
		return nil, nil
	case strings.HasPrefix(table.TableID, "fail"):
		return nil, errFakeGet
	}
	return &driverbase.TableInfo{TableName: table.TableID}, nil
}

func tablesNamed(names ...string) []*bigquery.Table {
	tables := make([]*bigquery.Table, len(names))
	for i, name := range names {
		tables[i] = &bigquery.Table{ProjectID: "p", DatasetID: "d", TableID: name}
	}
	return tables
}

func tableNames(infos []driverbase.TableInfo) []string {
	names := make([]string, len(infos))
	for i, info := range infos {
		names[i] = info.TableName
	}
	return names
}

func TestGetTableInfosKeepsOrderAndRunsConcurrently(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var f fakeTableGetter
		tables := tablesNamed(
			"t0", "skip0", "t1", "t2", "t3", "t4", "skip1", "t5",
			"t6", "t7", "t8", "skip2", "t9", "t10", "t11", "t12",
			"t13", "t14", "skip3", "t15", "t16", "t17", "t18", "t19",
		)

		start := time.Now()
		infos, err := getTableInfos(t.Context(), semaphore.NewWeighted(tableMetadataConcurrency), "p", "d", tables, f.get)
		require.NoError(t, err)
		require.Equal(t, []string{
			"t0", "t1", "t2", "t3", "t4", "t5", "t6", "t7", "t8", "t9",
			"t10", "t11", "t12", "t13", "t14", "t15", "t16", "t17", "t18", "t19",
		}, tableNames(infos))
		require.Equal(t, 24, f.calls)
		require.Equal(t, tableMetadataConcurrency, f.maxInFlight)
		// 24 one-second calls, 8 at a time.
		require.Equal(t, 3*time.Second, time.Since(start))
	})
}

// Listings on one connection, such as the datasets GetObjects lists in
// parallel, share the connection's bound on calls in flight.
func TestGetTableInfosSharesTheConnectionLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var f fakeTableGetter
		limit := semaphore.NewWeighted(tableMetadataConcurrency)
		g, ctx := errgroup.WithContext(t.Context())
		for range 3 {
			g.Go(func() error {
				_, err := getTableInfos(ctx, limit, "p", "d", tablesNamed("t0", "t1", "t2", "t3", "t4", "t5", "t6", "t7", "t8", "t9", "t10", "t11"), f.get)
				return err
			})
		}
		require.NoError(t, g.Wait())
		require.Equal(t, 36, f.calls)
		require.Equal(t, tableMetadataConcurrency, f.maxInFlight)
	})
}

func TestGetTableInfosReturnsTheFirstError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var f fakeTableGetter
		infos, err := getTableInfos(t.Context(), semaphore.NewWeighted(tableMetadataConcurrency), "p", "d", tablesNamed("t0", "fail0", "t1"), f.get)
		require.Nil(t, infos)
		require.ErrorIs(t, err, errFakeGet)
	})
}

func TestGetTableInfosStopsWhenCancelled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var f fakeTableGetter
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		infos, err := getTableInfos(ctx, semaphore.NewWeighted(tableMetadataConcurrency), "p", "d", tablesNamed("t0", "t1", "t2"), f.get)
		require.Nil(t, infos)
		var adbcErr adbc.Error
		require.ErrorAs(t, err, &adbcErr)
		require.Equal(t, adbc.StatusCancelled, adbcErr.Code)
		require.Zero(t, f.calls)
	})
}

// A listing waiting for the connection's permits starts no call, and returns
// once the caller cancels.
func TestGetTableInfosStopsWhenCancelledWhileWaitingForAPermit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var f fakeTableGetter
		limit := semaphore.NewWeighted(tableMetadataConcurrency)
		require.NoError(t, limit.Acquire(t.Context(), tableMetadataConcurrency))
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() {
			_, err := getTableInfos(ctx, limit, "p", "d", tablesNamed("t0", "t1", "t2"), f.get)
			done <- err
		}()

		synctest.Wait()
		require.Zero(t, f.calls)
		cancel()

		err := <-done
		var adbcErr adbc.Error
		require.ErrorAs(t, err, &adbcErr)
		require.Equal(t, adbc.StatusCancelled, adbcErr.Code)
		require.Zero(t, f.calls)
	})
}

func TestGetTableInfosOfNoTables(t *testing.T) {
	var f fakeTableGetter
	infos, err := getTableInfos(t.Context(), semaphore.NewWeighted(tableMetadataConcurrency), "p", "d", nil, f.get)
	require.NoError(t, err)
	require.Empty(t, infos)
}

func TestIsInaccessibleTable(t *testing.T) {
	apiError := func(code int, reasons ...string) error {
		err := &googleapi.Error{Code: code}
		for _, reason := range reasons {
			err.Errors = append(err.Errors, googleapi.ErrorItem{Reason: reason})
		}
		return err
	}
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"another user's query results", apiError(http.StatusForbidden, "accessDenied"), true},
		{"wrapped access denied", fmt.Errorf("tables.get: %w", apiError(http.StatusForbidden, "accessDenied")), true},
		{"deleted after tables.list", apiError(http.StatusNotFound, "notFound"), true},
		{"quota exceeded", apiError(http.StatusForbidden, "quotaExceeded"), false},
		{"rate limit exceeded", apiError(http.StatusForbidden, "rateLimitExceeded"), false},
		{"403 without a reason", apiError(http.StatusForbidden), false},
		{"bad request", apiError(http.StatusBadRequest, "invalid"), false},
		{"not an API error", errors.New("connection reset"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, isInaccessibleTable(tc.err))
		})
	}
}

func TestIsQueryResultTable(t *testing.T) {
	const resultDataset = "_0123456789abcdef0123456789abcdef01234567"
	for _, tc := range []struct {
		dataset, table string
		want           bool
	}{
		// The table names BigQuery gives cached query results.
		{resultDataset, "anon0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", true},
		{resultDataset, "anon3d4e5f6a_0698_44af_9c1b_2d3e4f5a6b7c", true},
		{resultDataset, "anonev_aB3xYz", true},
		{resultDataset, "orders", false},
		// A user's hidden datasets, and datasets of other lengths or letters.
		{"_staging", "anon_audit", false},
		{"_0123456789abcdef0123456789abcdef0123456", "anon0a1b", false},
		{"_0123456789abcdef0123456789abcdef012345678", "anon0a1b", false},
		{"_0123456789ABCDEF0123456789ABCDEF01234567", "anon0a1b", false},
		{"sales", "anon_audit", false},
	} {
		t.Run(tc.dataset+"."+tc.table, func(t *testing.T) {
			require.Equal(t, tc.want, isQueryResultTable(tc.dataset, tc.table))
		})
	}
}

func TestSkipOptionsRoundTripAndValidate(t *testing.T) {
	ctx := context.Background()
	db := &databaseImpl{}
	c := &connectionImpl{}
	for _, key := range []string{OptionSkipHiddenDatasets, OptionSkipQueryResultTables} {
		for _, opts := range []interface {
			SetOption(context.Context, string, string) error
			GetOption(context.Context, string) (string, error)
		}{db, c} {
			for _, value := range []string{adbc.OptionValueEnabled, adbc.OptionValueDisabled} {
				require.NoError(t, opts.SetOption(ctx, key, value))
				got, err := opts.GetOption(ctx, key)
				require.NoError(t, err)
				require.Equal(t, value, got)
			}

			err := opts.SetOption(ctx, key, "yes")
			var adbcErr adbc.Error
			require.ErrorAs(t, err, &adbcErr)
			require.Equal(t, adbc.StatusInvalidArgument, adbcErr.Code)
			require.Equal(t, fmt.Sprintf(`[bq] invalid value for %s: "yes" (expected true or false)`, key), adbcErr.Msg)
		}
	}
}

func TestIntOptionsAcceptStringValues(t *testing.T) {
	ctx := context.Background()

	// large exceeds int32 to confirm the 64-bit parse width; result_buffer_size
	// has an upper bound, so it gets an in-range value instead.
	const large = int64(5_000_000_000)
	const bufferSize = int64(500_000)
	for _, tc := range []struct {
		name string
		opts interface {
			SetOption(context.Context, string, string) error
			GetOptionInt(context.Context, string) (int64, error)
		}
		want map[string]int64
	}{
		{"statement", &statement{}, map[string]int64{
			OptionQueryMaxBillingTier:      large,
			OptionQueryMaxBytesBilled:      large,
			OptionQueryJobTimeout:          large,
			OptionQueryResultBufferSize:    bufferSize,
			OptionQueryPrefetchConcurrency: large,
		}},
		{"connection", &connectionImpl{}, map[string]int64{
			OptionQueryResultBufferSize:    bufferSize,
			OptionQueryPrefetchConcurrency: large,
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for key, want := range tc.want {
				require.NoError(t, tc.opts.SetOption(ctx, key, strconv.FormatInt(want, 10)))
				got, err := tc.opts.GetOptionInt(ctx, key)
				require.NoError(t, err)
				require.Equal(t, want, got)

				err = tc.opts.SetOption(ctx, key, "not-a-number")
				var adbcErr adbc.Error
				require.ErrorAs(t, err, &adbcErr)
				require.Equal(t, adbc.StatusInvalidArgument, adbcErr.Code)
				require.Equal(t, fmt.Sprintf("[bq] could not parse 'not-a-number' as int for option '%s'", key), adbcErr.Msg)
			}
		})
	}
}

func TestTableTypeMetadata(t *testing.T) {
	require.Equal(t, "TABLE", canonicalTableType("BASE TABLE"))
	for _, tc := range []struct {
		metadata bigquery.TableMetadata
		want     string
	}{
		{bigquery.TableMetadata{Type: bigquery.RegularTable}, "TABLE"},
		{bigquery.TableMetadata{Type: bigquery.RegularTable, CloneDefinition: &bigquery.CloneDefinition{}}, "TABLE"},
		{bigquery.TableMetadata{Type: bigquery.MaterializedView}, "MATERIALIZED VIEW"},
	} {
		info, err := tableInfoFromMetadata("catalog", "schema", "table", &tc.metadata, nil)
		require.NoError(t, err)
		require.Equal(t, tc.want, info.TableType)
		require.Equal(t, tc.want, canonicalTableType(tc.want))
	}
}

func makeTestServiceAccountJSON(t *testing.T) string {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	pkcs8, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8})

	payload, err := json.Marshal(map[string]string{
		"type":                        "service_account",
		"project_id":                  "test-project",
		"private_key_id":              "test-key-id",
		"private_key":                 string(pemBytes),
		"client_email":                "test-sa@test-project.iam.gserviceaccount.com",
		"client_id":                   "1234567890",
		"auth_uri":                    "https://accounts.google.com/o/oauth2/auth",
		"token_uri":                   "https://oauth2.googleapis.com/token",
		"auth_provider_x509_cert_url": "https://www.googleapis.com/oauth2/v1/certs",
		"client_x509_cert_url":        "https://www.googleapis.com/robot/v1/metadata/x509/test-sa%40test-project.iam.gserviceaccount.com",
	})
	require.NoError(t, err)
	return string(payload)
}

func newTestConnection(authType string) *connectionImpl {
	return &connectionImpl{
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		catalog:  "test-project",
		authType: authType,
	}
}

func TestNewClientRejectsEmptyJSONCredentialsEvenWithCredentialsType(t *testing.T) {
	// Populate GOOGLE_APPLICATION_CREDENTIALS with a valid SA file to prove
	// newClient fails closed rather than falling back to host ADC.
	adcFile := filepath.Join(t.TempDir(), "adc-trap.json")
	require.NoError(t, os.WriteFile(adcFile, []byte(makeTestServiceAccountJSON(t)), 0o600))
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", adcFile)

	for _, authType := range []string{
		OptionValueAuthTypeJSONCredentialFile,
		OptionValueAuthTypeJSONCredentialString,
	} {
		for _, creds := range []string{"", "   \t\n"} {
			t.Run(fmt.Sprintf("%s/len=%d", authType, len(creds)), func(t *testing.T) {
				c := newTestConnection(authType)
				c.credentialsType = option.ServiceAccount
				c.credentials = creds

				err := c.newClient(context.Background())
				require.Error(t, err)
				var adbcErr adbc.Error
				require.ErrorAs(t, err, &adbcErr)
				require.Equal(t, adbc.StatusInvalidArgument, adbcErr.Code)
				require.Contains(t, adbcErr.Msg, "parameter is empty")
				require.Nil(t, c.client)
			})
		}
	}
}

func TestNewClientEnforcesExplicitCredentialsType(t *testing.T) {
	externalAccountJSON := `{"type":"external_account","audience":"//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/p/providers/pr","subject_token_type":"urn:ietf:params:oauth:token-type:jwt","token_url":"https://sts.googleapis.com/v1/token","credential_source":{"file":"/tmp/token"}}`
	credFile := filepath.Join(t.TempDir(), "external.json")
	require.NoError(t, os.WriteFile(credFile, []byte(externalAccountJSON), 0o600))

	for _, tc := range []struct {
		name     string
		authType string
		creds    string
	}{
		{"json_string_mismatch", OptionValueAuthTypeJSONCredentialString, externalAccountJSON},
		{"json_file_mismatch", OptionValueAuthTypeJSONCredentialFile, credFile},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestConnection(tc.authType)
			c.credentialsType = option.ServiceAccount
			c.credentials = tc.creds

			err := c.newClient(context.Background())
			require.Error(t, err)
			var adbcErr adbc.Error
			require.ErrorAs(t, err, &adbcErr)
			require.Equal(t, adbc.StatusInvalidArgument, adbcErr.Code)
			require.Contains(t, adbcErr.Msg, `has type "external_account", expected "service_account"`)
			require.Nil(t, c.client)
		})
	}
}

func TestSetCurrentCatalog(t *testing.T) {
	ctx := context.Background()

	c := &connectionImpl{
		Logger:          quietLogger(),
		authType:        OptionValueAuthTypeAnonymous,
		catalog:         "project-A",
		endpoint:        "http://127.0.0.1:1",
		storageEndpoint: "127.0.0.1:1",
	}
	require.NoError(t, c.newClient(ctx))
	defer testutil.CheckedCloseWithContext(t, c, ctx)
	origClient := c.client

	for _, invalid := range []string{"", "   ", "\t\n", " project-B", "project-B\n", bigquery.DetectProjectID} {
		requireStatus(t, c.SetCurrentCatalog(ctx, invalid), adbc.StatusInvalidArgument)
		got, err := c.GetCurrentCatalog(ctx)
		require.NoError(t, err)
		require.Equal(t, "project-A", got)
	}

	require.NoError(t, c.SetCurrentCatalog(ctx, "project-B"))
	require.Same(t, origClient, c.client)
	require.Equal(t, "project-A", c.client.Project())

	got, err := c.GetCurrentCatalog(ctx)
	require.NoError(t, err)
	require.Equal(t, "project-B", got)

	stmt, err := c.NewStatement(ctx)
	require.NoError(t, err)
	defer testutil.CheckedCloseWithContext(t, stmt, ctx)
	defaultProject, err := stmt.(adbc.GetSetOptionsWithContext).GetOption(ctx, OptionQueryDefaultProjectID)
	require.NoError(t, err)
	require.Equal(t, "project-B", defaultProject)
}

func TestNewClient_ResolvesDetectProjectID(t *testing.T) {
	ctx := context.Background()
	t.Setenv("GOOGLE_CLOUD_PROJECT", "detected-project")

	c := &connectionImpl{
		Logger:          quietLogger(),
		authType:        OptionValueAuthTypeAnonymous,
		catalog:         bigquery.DetectProjectID,
		endpoint:        "http://127.0.0.1:1",
		storageEndpoint: "127.0.0.1:1",
	}
	require.NoError(t, c.newClient(ctx))
	defer testutil.CheckedCloseWithContext(t, c, ctx)

	gotCatalog, err := c.GetCurrentCatalog(ctx)
	require.NoError(t, err)
	require.Equal(t, "detected-project", gotCatalog)
	require.Equal(t, "detected-project", c.client.Project())

	stmt, err := c.NewStatement(ctx)
	require.NoError(t, err)
	defer testutil.CheckedCloseWithContext(t, stmt, ctx)
	defaultProject, err := stmt.(adbc.GetSetOptionsWithContext).GetOption(ctx, OptionQueryDefaultProjectID)
	require.NoError(t, err)
	require.Equal(t, "detected-project", defaultProject)
}

func TestResolveIngestTable(t *testing.T) {
	client, err := bigquery.NewClient(context.Background(), "project-A", option.WithoutAuthentication())
	require.NoError(t, err)
	t.Cleanup(func() { testutil.CheckedClose(t, client) })

	cases := []struct {
		name        string
		opts        driverbase.BulkIngestOptions
		qcfg        bigquery.QueryConfig
		wantProject string
		wantDataset string
		wantErr     adbc.Status
	}{
		{
			name:        "explicit catalog and schema override defaults",
			opts:        driverbase.BulkIngestOptions{CatalogName: "project-C", SchemaName: "ds-C", TableName: "tbl"},
			qcfg:        bigquery.QueryConfig{DefaultProjectID: "project-B", DefaultDatasetID: "ds-B"},
			wantProject: "project-C",
			wantDataset: "ds-C",
		},
		{
			name:        "default project with explicit schema",
			opts:        driverbase.BulkIngestOptions{SchemaName: "ds-C", TableName: "tbl"},
			qcfg:        bigquery.QueryConfig{DefaultProjectID: "project-B", DefaultDatasetID: "ds-B"},
			wantProject: "project-B",
			wantDataset: "ds-C",
		},
		{
			name:        "default project and default dataset",
			opts:        driverbase.BulkIngestOptions{TableName: "tbl"},
			qcfg:        bigquery.QueryConfig{DefaultProjectID: "project-B", DefaultDatasetID: "ds-B"},
			wantProject: "project-B",
			wantDataset: "ds-B",
		},
		{
			name:        "fallback to client project when default project empty",
			opts:        driverbase.BulkIngestOptions{TableName: "tbl"},
			qcfg:        bigquery.QueryConfig{DefaultDatasetID: "ds-B"},
			wantProject: "project-A",
			wantDataset: "ds-B",
		},
		{
			name:    "missing schema returns invalid state",
			opts:    driverbase.BulkIngestOptions{TableName: "tbl"},
			qcfg:    bigquery.QueryConfig{DefaultProjectID: "project-B"},
			wantErr: adbc.StatusInvalidState,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tbl, err := resolveIngestTable(client, &tc.opts, tc.qcfg)
			if tc.wantErr != adbc.StatusOK {
				requireStatus(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantProject, tbl.ProjectID)
			require.Equal(t, tc.wantDataset, tbl.DatasetID)
			require.Equal(t, "tbl", tbl.TableID)
		})
	}
}

func TestNewClientRejectsAnonymousWithImpersonation(t *testing.T) {
	c := newTestConnection(OptionValueAuthTypeAnonymous)
	c.impersonateTargetPrincipal = "target@test-project.iam.gserviceaccount.com"
	c.impersonateScopes = []string{"https://www.googleapis.com/auth/cloud-platform"}

	err := c.newClient(context.Background())
	require.Error(t, err)
	var adbcErr adbc.Error
	require.ErrorAs(t, err, &adbcErr)
	require.Equal(t, adbc.StatusInvalidArgument, adbcErr.Code)
	require.Contains(t, adbcErr.Msg, "impersonation cannot be used with anonymous")
	require.Nil(t, c.client)
}

func TestNewClientImpersonationForwardsBaseCredentials(t *testing.T) {
	t.Run("does_not_fallback_to_host_ADC_on_invalid_base_key", func(t *testing.T) {
		// Valid ADC trap: if impersonate.CredentialsTokenSource dropped base
		// authOptions, it would succeed via GOOGLE_APPLICATION_CREDENTIALS.
		adcFile := filepath.Join(t.TempDir(), "adc-trap.json")
		require.NoError(t, os.WriteFile(adcFile, []byte(makeTestServiceAccountJSON(t)), 0o600))
		t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", adcFile)

		c := newTestConnection(OptionValueAuthTypeJSONCredentialString)
		// Valid "type" so default service_account validation succeeds, but missing required SA
		// fields so impersonate.CredentialsTokenSource's htransport.NewClient
		// rejects it immediately if base authOptions were forwarded.
		c.credentials = `{"type":"service_account"}`
		c.impersonateTargetPrincipal = "target@test-project.iam.gserviceaccount.com"
		c.impersonateScopes = []string{"https://www.googleapis.com/auth/cloud-platform"}

		err := c.newClient(context.Background())
		require.Error(t, err)
		var adbcErr adbc.Error
		require.ErrorAs(t, err, &adbcErr)
		require.Equal(t, adbc.StatusInvalidArgument, adbcErr.Code)
		require.Contains(t, adbcErr.Msg, "Could not create impersonated token source")
		require.Nil(t, c.client)
	})

	t.Run("uses_explicit_base_credentials_without_host_ADC", func(t *testing.T) {
		// Point ADC to a nonexistent path so any ADC fallback fails.
		t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", filepath.Join(t.TempDir(), "does-not-exist.json"))

		c := newTestConnection(OptionValueAuthTypeJSONCredentialString)
		c.credentials = makeTestServiceAccountJSON(t)
		c.quotaProject = "billing-project"
		c.impersonateTargetPrincipal = "target@test-project.iam.gserviceaccount.com"
		c.impersonateScopes = []string{"https://www.googleapis.com/auth/cloud-platform"}

		require.NoError(t, c.newClient(context.Background()))
		defer testutil.CheckedCloseWithContext(t, c, context.Background())

		require.NotNil(t, c.client)
		// TokenSource + QuotaProject + UserAgent = 3 storage options
		storageOpts := c.getStorageAuthOptions()
		require.Len(t, storageOpts, 3)

		// Verify defensive cloning prevents external mutation of stored options
		storageOpts[0] = nil
		require.NotNil(t, c.storageAuthOptions[0])
	})
}

func TestStorageWriteBulkIngestPropagatesAuthOptions(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil)

	t.Run("fails_closed_when_storage_options_unset", func(t *testing.T) {
		// Even with valid host ADC, missing storageAuthOptions must not fall back.
		adcFile := filepath.Join(t.TempDir(), "adc-trap.json")
		require.NoError(t, os.WriteFile(adcFile, []byte(makeTestServiceAccountJSON(t)), 0o600))
		t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", adcFile)

		impl := &storageWriteBulkIngestImpl{
			schema: schema,
			logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
			options: driverbase.BulkIngestOptions{
				CatalogName: "test-project",
				SchemaName:  "test-dataset",
				TableName:   "test-table",
			},
		}
		err := impl.Init(context.Background())
		require.Error(t, err)
		var adbcErr adbc.Error
		require.ErrorAs(t, err, &adbcErr)
		require.Equal(t, adbc.StatusInvalidState, adbcErr.Code)
		require.Nil(t, impl.writeClient)
	})

	t.Run("initializes_write_client_with_connection_credentials_without_host_ADC", func(t *testing.T) {
		// Point ADC to a nonexistent path so BigQueryWriteClient can only succeed
		// if it receives the connection's explicit credentials via storageAuthOptions.
		t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", filepath.Join(t.TempDir(), "does-not-exist.json"))

		for _, tc := range []struct {
			name        string
			setupConn   func(*connectionImpl)
			expectedLen int
		}{
			{
				name: "json_credential_string",
				setupConn: func(c *connectionImpl) {
					c.authType = OptionValueAuthTypeJSONCredentialString
					c.credentials = makeTestServiceAccountJSON(t)
				},
				expectedLen: 2, // WithAuthCredentialsJSON + WithUserAgent
			},
			{
				name: "impersonated_with_base_json",
				setupConn: func(c *connectionImpl) {
					c.authType = OptionValueAuthTypeJSONCredentialString
					c.credentials = makeTestServiceAccountJSON(t)
					c.impersonateTargetPrincipal = "target@test-project.iam.gserviceaccount.com"
					c.impersonateScopes = []string{"https://www.googleapis.com/auth/cloud-platform"}
				},
				expectedLen: 2, // WithTokenSource + WithUserAgent
			},
			{
				name: "anonymous_with_storage_endpoint",
				setupConn: func(c *connectionImpl) {
					c.authType = OptionValueAuthTypeAnonymous
					c.storageEndpoint = "127.0.0.1:9060"
				},
				expectedLen: 4, // WithoutAuthentication + WithUserAgent + WithEndpoint + WithGRPCDialOption
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				c := newTestConnection("")
				tc.setupConn(c)
				require.NoError(t, c.newClient(context.Background()))
				defer testutil.CheckedCloseWithContext(t, c, context.Background())

				opts := c.getStorageAuthOptions()
				require.Len(t, opts, tc.expectedLen)

				impl := &storageWriteBulkIngestImpl{
					schema: schema,
					logger: c.Logger,
					options: driverbase.BulkIngestOptions{
						CatalogName: "test-project",
						SchemaName:  "test-dataset",
						TableName:   "test-table",
					},
					client:             c.client,
					storageAuthOptions: opts,
				}
				require.NoError(t, impl.Init(context.Background()))
				defer func() {
					if err := impl.Finalize(context.Background(), false); err != nil {
						t.Errorf("failed to finalize storage write ingest: %v", err)
					}
				}()
				require.NotNil(t, impl.writeClient)
			})
		}
	})
}

func TestStorageEndpointTransport(t *testing.T) {
	saJSON := makeTestServiceAccountJSON(t)
	adcFile := filepath.Join(t.TempDir(), "sa.json")
	require.NoError(t, os.WriteFile(adcFile, []byte(saJSON), 0o600))
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", adcFile)

	for _, tc := range []struct {
		name, authType, credentials, accessToken, want string
	}{
		{"default_adc", "", "", "", "\x16\x03"}, // TLS handshake record
		{"json_credential_string", OptionValueAuthTypeJSONCredentialString, saJSON, "", "\x16\x03"},
		{"access_token", OptionValueAuthTypeAccessToken, "", "test-token", "\x16\x03"},
		{"anonymous", OptionValueAuthTypeAnonymous, "", "", "PRI"}, // HTTP/2 connection preface
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			ln, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
			require.NoError(t, err)
			defer func() { _ = ln.Close() }()

			c := newTestConnection(tc.authType)
			c.credentials = tc.credentials
			c.accessToken = tc.accessToken
			c.storageEndpoint = ln.Addr().String()
			require.NoError(t, c.newClient(ctx))
			defer testutil.CheckedCloseWithContext(t, c, ctx)

			// Force a dial even if the SDK switches to lazy connections; nothing answers it.
			rpcCtx, cancel := context.WithCancel(ctx)
			readClient := c.client.StorageReadClient()
			done := make(chan struct{})
			go func() {
				defer close(done)
				_, _ = readClient.CreateReadSession(rpcCtx, &storagepb.CreateReadSessionRequest{})
			}()
			defer func() { cancel(); <-done }()

			require.NoError(t, ln.SetDeadline(time.Now().Add(5*time.Second)))
			conn, err := ln.Accept()
			require.NoError(t, err)
			defer func() { _ = conn.Close() }()
			require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
			got := make([]byte, len(tc.want))
			_, err = io.ReadFull(conn, got)
			require.NoError(t, err)
			require.Equal(t, tc.want, string(got))
		})
	}
}

func TestStorageWriteUsesValidatedFileSnapshot(t *testing.T) {
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", filepath.Join(t.TempDir(), "does-not-exist.json"))

	credFile := filepath.Join(t.TempDir(), "sa.json")
	require.NoError(t, os.WriteFile(credFile, []byte(makeTestServiceAccountJSON(t)), 0o600))

	c := newTestConnection(OptionValueAuthTypeJSONCredentialFile)
	c.credentialsType = option.ServiceAccount
	c.credentials = credFile
	require.NoError(t, c.newClient(context.Background()))
	defer testutil.CheckedCloseWithContext(t, c, context.Background())

	// Mutate the file on disk after Open; Storage Write must reuse the validated bytes
	// captured at Open rather than re-reading the path without type validation.
	require.NoError(t, os.WriteFile(credFile, []byte(`{"type":"external_account"}`), 0o600))

	schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil)
	impl := &storageWriteBulkIngestImpl{
		schema: schema,
		logger: c.Logger,
		options: driverbase.BulkIngestOptions{
			CatalogName: "test-project",
			SchemaName:  "test-dataset",
			TableName:   "test-table",
		},
		client:             c.client,
		storageAuthOptions: c.getStorageAuthOptions(),
	}
	require.NoError(t, impl.Init(context.Background()))
	defer func() {
		if err := impl.Finalize(context.Background(), false); err != nil {
			t.Errorf("failed to finalize storage write ingest: %v", err)
		}
	}()
	require.NotNil(t, impl.writeClient)
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestImpersonationAuthOptionsIncludeQuotaProject(t *testing.T) {
	c := newTestConnection(OptionValueAuthTypeUserAuthentication)
	c.quotaProject = "billing-project"

	baseOpts := []option.ClientOption{
		option.WithTokenSource(oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "base-token"})),
	}
	impOpts := c.impersonationAuthOptions(baseOpts)

	var gotQuotaProject string
	rt, err := htransport.NewTransport(context.Background(), roundTripFunc(func(req *http.Request) (*http.Response, error) {
		gotQuotaProject = req.Header.Get("X-goog-user-project")
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader(`{}`)),
			Header:     make(http.Header),
		}, nil
	}), impOpts...)
	require.NoError(t, err)

	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "https://iamcredentials.googleapis.com/v1/test", nil)
	require.NoError(t, err)
	resp, err := rt.RoundTrip(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, "billing-project", gotQuotaProject)
}

func TestGetOptionWriteOnlyAuthOptions(t *testing.T) {
	ctx := context.Background()

	writeOnlyOpts := []struct {
		canonical string
		legacy    string
		value     string
	}{
		{
			canonical: OptionAuthCredentials,
			legacy:    "adbc.bigquery.sql.auth_credentials",
			value:     `{"type":"service_account","private_key":"test-cred-material-1"}`,
		},
		{
			canonical: OptionAuthClientSecret,
			legacy:    "adbc.bigquery.sql.auth.client_secret",
			value:     "test-client-secret-value",
		},
		{
			canonical: OptionAuthRefreshToken,
			legacy:    "adbc.bigquery.sql.auth.refresh_token",
			value:     "test-refresh-token-value",
		},
		{
			canonical: OptionAuthAccessToken,
			value:     "test-access-token-value",
		},
	}

	for _, target := range []struct {
		name string
		opts interface {
			SetOption(context.Context, string, string) error
			GetOption(context.Context, string) (string, error)
		}
	}{
		{"database", &databaseImpl{}},
		{"connection", &connectionImpl{}},
	} {
		t.Run(target.name, func(t *testing.T) {
			// Also verify json_credential_file mode keeps credentials write-only.
			require.NoError(t, target.opts.SetOption(ctx, OptionAuthType, OptionValueAuthTypeJSONCredentialFile))

			for _, tc := range writeOnlyOpts {
				// Unset write-only options return StatusNotFound.
				_, err := target.opts.GetOption(ctx, tc.canonical)
				requireStatus(t, err, adbc.StatusNotFound)

				// Setting via canonical or legacy key still returns StatusNotFound on read.
				setKeys := []string{tc.canonical}
				if tc.legacy != "" {
					setKeys = append(setKeys, tc.legacy)
				}
				for _, setKey := range setKeys {
					require.NoError(t, target.opts.SetOption(ctx, setKey, tc.value))
					getKeys := []string{tc.canonical}
					if tc.legacy != "" {
						getKeys = append(getKeys, tc.legacy)
					}
					for _, getKey := range getKeys {
						_, err := target.opts.GetOption(ctx, getKey)
						requireStatus(t, err, adbc.StatusNotFound)
						require.Contains(t, err.Error(), "write-only")
					}
				}
			}

			// Non-sensitive options remain readable.
			require.NoError(t, target.opts.SetOption(ctx, OptionAuthClientID, "public-client-id"))
			gotClientID, err := target.opts.GetOption(ctx, OptionAuthClientID)
			require.NoError(t, err)
			require.Equal(t, "public-client-id", gotClientID)
		})
	}
}

func TestStatementGetOptionDelegatesWriteOnlyAuthOptions(t *testing.T) {
	ctx := context.Background()
	connImpl := &connectionImpl{
		authType:              OptionValueAuthTypeUserAuthentication,
		credentialsType:       "service_account",
		credentials:           `{"type":"service_account","private_key":"test-cred-material-2"}`,
		clientID:              "test-client-id",
		clientSecret:          "test-client-secret",
		refreshToken:          "test-refresh-token",
		catalog:               "test-project",
		dbSchema:              "test-dataset",
		bulkIngestMethod:      OptionValueBulkIngestMethodStorageWrite,
		bulkIngestCompression: OptionValueCompressionZSTD,
	}
	connImpl.SetTraceParent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	st := &statement{
		cnxn:          connImpl,
		parameterMode: OptionValueQueryParameterModePositional,
	}

	// Write-only auth options remain unreadable through statement delegation.
	for _, key := range []string{
		OptionAuthCredentials,
		OptionAuthClientSecret,
		OptionAuthRefreshToken,
		OptionAuthAccessToken,
		"adbc.bigquery.sql.auth_credentials",
		"adbc.bigquery.sql.auth.client_secret",
		"adbc.bigquery.sql.auth.refresh_token",
	} {
		_, err := st.GetOption(ctx, key)
		requireStatus(t, err, adbc.StatusNotFound)
		require.Contains(t, err.Error(), "write-only")
	}

	// Non-sensitive connection and statement options continue to resolve.
	for key, want := range map[string]string{
		OptionProjectID:                    "test-project",
		OptionDatasetID:                    "test-dataset",
		OptionAuthClientID:                 "test-client-id",
		OptionBulkIngestMethod:             OptionValueBulkIngestMethodStorageWrite,
		OptionBulkIngestCompression:        OptionValueCompressionZSTD,
		OptionQueryParameterMode:           OptionValueQueryParameterModePositional,
		adbc.OptionKeyTelemetryTraceParent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
	} {
		got, err := st.GetOption(ctx, key)
		require.NoError(t, err, "key=%s", key)
		require.Equal(t, want, got, "key=%s", key)
	}
}

func TestNewClientCredentialFileErrorsAndDebugLogs(t *testing.T) {
	const (
		inlineJSONMarker = "inline-json-marker"
		multilineMarker  = "multiline-marker"
		shortTokenMarker = "short-access-token-sentinel"
		longBlobMarker   = "long-blob-marker"
	)
	inlineJSON := `{"type":"service_account","private_key":"` + inlineJSONMarker + `"}`
	multilineCred := "first-line\n" + multilineMarker
	longBlob := strings.Repeat("a", 300) + longBlobMarker
	missingPath := filepath.Join(t.TempDir(), "missing-cred.json")

	emptyFile := filepath.Join(t.TempDir(), "empty-cred.json")
	require.NoError(t, os.WriteFile(emptyFile, nil, 0o600))

	whitespaceFile := filepath.Join(t.TempDir(), "whitespace-cred.json")
	require.NoError(t, os.WriteFile(whitespaceFile, []byte(" \t\n "), 0o600))

	invalidJSONFile := filepath.Join(t.TempDir(), "invalid-json.json")
	require.NoError(t, os.WriteFile(invalidJSONFile, []byte(`not-json`), 0o600))

	externalAcctFile := filepath.Join(t.TempDir(), "external-account.json")
	require.NoError(t, os.WriteFile(externalAcctFile, []byte(`{"type":"external_account"}`), 0o600))

	oversizedFile := filepath.Join(t.TempDir(), "large-cred.json")
	require.NoError(t, os.WriteFile(oversizedFile, bytes.Repeat([]byte("a"), maxCredentialSize+1), 0o600))

	credDir := filepath.Join(t.TempDir(), "dir-cred")
	require.NoError(t, os.Mkdir(credDir, 0o700))

	cases := []struct {
		name            string
		authType        string
		credentials     string
		credentialsType option.CredentialsType
		wantErrSubs     []string
		forbidden       string
	}{
		{
			name:        "empty file path when credentials_type is unset",
			authType:    OptionValueAuthTypeJSONCredentialFile,
			credentials: "",
			wantErrSubs: []string{"`bigquery.auth.credentials` parameter is empty"},
		},
		{
			name:            "empty file path with explicit credential type",
			authType:        OptionValueAuthTypeJSONCredentialFile,
			credentials:     "",
			credentialsType: option.ServiceAccount,
			wantErrSubs:     []string{"`bigquery.auth.credentials` parameter is empty"},
		},
		{
			name:            "empty JSON string with explicit credential type",
			authType:        OptionValueAuthTypeJSONCredentialString,
			credentials:     "   ",
			credentialsType: option.ServiceAccount,
			wantErrSubs:     []string{"`bigquery.auth.credentials` parameter is empty"},
		},
		{
			name:        "inline JSON when credentials_type is unset",
			authType:    OptionValueAuthTypeJSONCredentialFile,
			credentials: inlineJSON,
			wantErrSubs: []string{"credential file path appears to be inline JSON"},
			forbidden:   inlineJSONMarker,
		},
		{
			name:            "inline JSON with explicit credential type",
			authType:        OptionValueAuthTypeJSONCredentialFile,
			credentials:     inlineJSON,
			credentialsType: option.ServiceAccount,
			wantErrSubs:     []string{"credential file path appears to be inline JSON"},
			forbidden:       inlineJSONMarker,
		},
		{
			name:            "carriage return path gets single-line path advice",
			authType:        OptionValueAuthTypeJSONCredentialFile,
			credentials:     "C:\\keys\\sa.json\r",
			credentialsType: option.ServiceAccount,
			wantErrSubs:     []string{"credential file path must be a single-line file path"},
			forbidden:       "sa.json",
		},
		{
			name:            "multiline credentials with explicit credential type",
			authType:        OptionValueAuthTypeJSONCredentialFile,
			credentials:     multilineCred,
			credentialsType: option.ServiceAccount,
			wantErrSubs:     []string{"credential file path must be a single-line file path"},
			forbidden:       multilineMarker,
		},
		{
			name:            "short single-line token omits value from read error",
			authType:        OptionValueAuthTypeJSONCredentialFile,
			credentials:     shortTokenMarker,
			credentialsType: option.ServiceAccount,
			wantErrSubs:     []string{"failed to read credential file:"},
			forbidden:       shortTokenMarker,
		},
		{
			name:            "long single-line value omits value from read error",
			authType:        OptionValueAuthTypeJSONCredentialFile,
			credentials:     longBlob,
			credentialsType: option.ServiceAccount,
			wantErrSubs:     []string{"failed to read credential file:"},
			forbidden:       longBlobMarker,
		},
		{
			name:        "missing path omits path and retains OS diagnostic",
			authType:    OptionValueAuthTypeJSONCredentialFile,
			credentials: missingPath,
			wantErrSubs: []string{"failed to read credential file:"},
			forbidden:   "missing-cred.json",
		},
		{
			name:            "missing path with explicit credential type omits path",
			authType:        OptionValueAuthTypeJSONCredentialFile,
			credentials:     missingPath,
			credentialsType: option.ServiceAccount,
			wantErrSubs:     []string{"failed to read credential file:"},
			forbidden:       "missing-cred.json",
		},
		{
			name:            "empty file with explicit credential type",
			authType:        OptionValueAuthTypeJSONCredentialFile,
			credentials:     emptyFile,
			credentialsType: option.ServiceAccount,
			wantErrSubs:     []string{"credential file is empty"},
			forbidden:       "empty-cred.json",
		},
		{
			name:            "whitespace-only file with explicit credential type",
			authType:        OptionValueAuthTypeJSONCredentialFile,
			credentials:     whitespaceFile,
			credentialsType: option.ServiceAccount,
			wantErrSubs:     []string{"credential file is empty"},
			forbidden:       "whitespace-cred.json",
		},
		{
			name:        "invalid JSON file when credentials_type is unset",
			authType:    OptionValueAuthTypeJSONCredentialFile,
			credentials: invalidJSONFile,
			wantErrSubs: []string{"invalid credential file", "invalid-json.json", "invalid credential JSON"},
			forbidden:   "not-json",
		},
		{
			name:            "malformed JSON string omits content",
			authType:        OptionValueAuthTypeJSONCredentialString,
			credentials:     "marker-inline-bad-json",
			credentialsType: option.ServiceAccount,
			wantErrSubs:     []string{"invalid credentials:", "invalid credential JSON"},
			forbidden:       "marker-inline-bad-json",
		},
		{
			name:        "external_account JSON file rejected when credentials_type is unset",
			authType:    OptionValueAuthTypeJSONCredentialFile,
			credentials: externalAcctFile,
			wantErrSubs: []string{"invalid credential file", "external-account.json", `has type "external_account", expected "service_account"`, "bigquery.auth.credentials_type=external_account"},
		},
		{
			name:        "impersonated_service_account JSON string rejected when credentials_type is unset",
			authType:    OptionValueAuthTypeJSONCredentialString,
			credentials: `{"type":"impersonated_service_account","source_credentials":{"type":"service_account"}}`,
			wantErrSubs: []string{"invalid credentials:", `has type "impersonated_service_account", expected "service_account"`, "bigquery.auth.credentials_type=impersonated_service_account"},
		},
		{
			name:            "oversized file with explicit credential type",
			authType:        OptionValueAuthTypeJSONCredentialFile,
			credentials:     oversizedFile,
			credentialsType: option.ServiceAccount,
			wantErrSubs:     []string{"exceeds maximum size"},
			forbidden:       "large-cred.json",
		},
		{
			name:            "directory file path",
			authType:        OptionValueAuthTypeJSONCredentialFile,
			credentials:     credDir,
			credentialsType: option.ServiceAccount,
			wantErrSubs:     []string{"must be a regular file"},
			forbidden:       "dir-cred",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var logBuf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{
				Level: slog.LevelDebug,
			}))
			c := &connectionImpl{
				Logger:          logger,
				catalog:         "test-project",
				authType:        tc.authType,
				credentialsType: tc.credentialsType,
				credentials:     tc.credentials,
			}

			err := c.newClient(context.Background())
			requireStatus(t, err, adbc.StatusInvalidArgument)
			require.Equal(t, tc.credentialsType, c.credentialsType)
			for _, sub := range tc.wantErrSubs {
				require.Contains(t, err.Error(), sub)
			}
			if tc.forbidden != "" {
				require.NotContains(t, err.Error(), tc.forbidden)
				require.NotContains(t, logBuf.String(), tc.forbidden)
			}
		})
	}

	t.Run("valid file logs file path after successful read", func(t *testing.T) {
		key, err := rsa.GenerateKey(rand.Reader, 2048)
		require.NoError(t, err)
		keyBytes, err := x509.MarshalPKCS8PrivateKey(key)
		require.NoError(t, err)
		pemKey := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyBytes})

		credJSON, err := json.Marshal(map[string]string{
			"type":         "service_account",
			"project_id":   "test-project",
			"client_email": "test@test-project.iam.gserviceaccount.com",
			"private_key":  string(pemKey),
			"token_uri":    "https://oauth2.googleapis.com/token",
		})
		require.NoError(t, err)

		validFile := filepath.Join(t.TempDir(), "valid-sa.json")
		require.NoError(t, os.WriteFile(validFile, credJSON, 0o600))

		var logBuf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{
			Level: slog.LevelDebug,
		}))
		c := &connectionImpl{
			Logger:      logger,
			catalog:     "test-project",
			authType:    OptionValueAuthTypeJSONCredentialFile,
			credentials: validFile,
		}

		require.NoError(t, c.newClient(context.Background()))
		defer testutil.CheckedClose(t, c.client)

		logs := logBuf.String()
		require.Contains(t, logs, "Using JSON credential file")
		require.Contains(t, logs, "valid-sa.json")
		require.Contains(t, logs, "credentialType=service_account")
	})

	t.Run("explicit non-default credential types initialize client", func(t *testing.T) {
		t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", filepath.Join(t.TempDir(), "nonexistent-adc.json"))

		for credType, payload := range map[option.CredentialsType]string{
			option.AuthorizedUser:             `{"type":"authorized_user","client_id":"id","client_secret":"secret","refresh_token":"refresh"}`,
			option.ExternalAccount:            `{"type":"external_account","audience":"//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/p/providers/pr","subject_token_type":"urn:ietf:params:oauth:token-type:jwt","token_url":"https://sts.googleapis.com/v1/token","credential_source":{"file":"/tmp/token"}}`,
			option.ImpersonatedServiceAccount: `{"type":"impersonated_service_account","service_account_impersonation_url":"https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/target@test-project.iam.gserviceaccount.com:generateAccessToken","source_credentials":` + makeTestServiceAccountJSON(t) + `}`,
		} {
			t.Run(string(credType), func(t *testing.T) {
				c := newTestConnection(OptionValueAuthTypeJSONCredentialString)
				c.credentialsType = credType
				c.credentials = payload
				require.NoError(t, c.newClient(context.Background()))
				testutil.CheckedClose(t, c.client)
			})
		}
	})
}

func TestReadCredentialFile(t *testing.T) {
	t.Run("symlink to regular file", func(t *testing.T) {
		dir := t.TempDir()
		target := filepath.Join(dir, "target.json")
		link := filepath.Join(dir, "link.json")
		want := []byte(`{"type":"service_account"}`)
		require.NoError(t, os.WriteFile(target, want, 0o600))
		if err := os.Symlink(target, link); err != nil {
			t.Skipf("os.Symlink unavailable: %v", err)
		}

		got, err := readCredentialFile(link)
		require.NoError(t, err)
		require.Equal(t, want, got)
	})

	t.Run("max size is inclusive", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "exact.json")
		require.NoError(t, os.WriteFile(path, bytes.Repeat([]byte("a"), maxCredentialSize), 0o600))

		got, err := readCredentialFile(path)
		require.NoError(t, err)
		require.Len(t, got, maxCredentialSize)
	})

	t.Run("device", func(t *testing.T) {
		_, err := readCredentialFile(os.DevNull)
		require.EqualError(t, err, "credential file must be a regular file")
	})

	t.Run("named pipe does not block", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("requires POSIX mkfifo")
		}
		mkfifo, err := exec.LookPath("mkfifo")
		if err != nil {
			t.Skip("requires POSIX mkfifo")
		}
		fifo := filepath.Join(t.TempDir(), "cred-pipe.json")
		require.NoError(t, exec.Command(mkfifo, fifo).Run())

		done := make(chan error, 1)
		go func() {
			_, err := readCredentialFile(fifo)
			done <- err
		}()
		select {
		case err := <-done:
			require.EqualError(t, err, "credential file must be a regular file")
		case <-time.After(2 * time.Second):
			t.Fatal("readCredentialFile blocked on a named pipe")
		}
	})
}

func TestValidateCredentialsJSON(t *testing.T) {
	const (
		sa  = option.ServiceAccount
		au  = option.AuthorizedUser
		imp = option.ImpersonatedServiceAccount
		ext = option.ExternalAccount

		unsupported       = "unsupported credential type in credential JSON"
		unsupportedSource = "unsupported credential type in 'source_credentials'"
	)
	notDefault := func(typ option.CredentialsType) string {
		return fmt.Sprintf(`credential JSON has type %q, expected "service_account" (set bigquery.auth.credentials_type=%s explicitly)`, typ, typ)
	}
	for _, tc := range []struct {
		name     string
		payload  string
		expected option.CredentialsType
		wantErr  string // empty: accepted
	}{
		{"sa_default", `{"type":"service_account"}`, "", ""},
		{"sa_explicit", `{"type":"service_account"}`, sa, ""},
		{"au_explicit", `{"type":"authorized_user"}`, au, ""},
		{"ext_explicit", `{"type":"external_account"}`, ext, ""},
		{"imp_sa_source", `{"type":"impersonated_service_account","source_credentials":{"type":"service_account"}}`, imp, ""},
		{"imp_au_source", `{"type":"impersonated_service_account","source_credentials":{"type":"authorized_user"}}`, imp, ""},

		{"malformed", `marker-not-json`, "", "invalid credential JSON"},
		{"missing_type", `{}`, "", "missing 'type' field in credential JSON"},
		{"unsupported_type", `{"type":"external_account_authorized_user"}`, "", unsupported},
		{"sa_with_web", `{"type":"service_account","web":{"client_id":"cid"}}`, "", unsupported},
		{"sa_with_installed", `{"type":"service_account","installed":{"client_id":"cid"}}`, "", unsupported},
		{"mismatched_type", `{"type":"external_account"}`, sa, `credential JSON has type "external_account", expected "service_account"`},
		{"repeated_type_key", `{"type":"service_account","TYPE":"external_account"}`, "", notDefault(ext)},
		{"au_default", `{"type":"authorized_user"}`, "", notDefault(au)},
		{"ext_default", `{"type":"external_account"}`, "", notDefault(ext)},
		{"imp_default", `{"type":"impersonated_service_account","source_credentials":{"type":"service_account"}}`, "", notDefault(imp)},
		{"imp_missing_source", `{"type":"impersonated_service_account"}`, imp, "missing 'source_credentials' field in credential JSON"},
		{"imp_source_missing_type", `{"type":"impersonated_service_account","source_credentials":{}}`, imp, "missing 'type' field in 'source_credentials'"},
		{"imp_ext_source", `{"type":"impersonated_service_account","source_credentials":{"type":"external_account"}}`, imp, unsupportedSource},
		{"imp_nested_imp", `{"type":"impersonated_service_account","source_credentials":{"type":"impersonated_service_account","source_credentials":{"type":"service_account"}}}`, imp, unsupportedSource},
		{"imp_unsupported_source", `{"type":"impersonated_service_account","source_credentials":{"type":"external_account_authorized_user"}}`, imp, unsupportedSource},
		{"imp_source_with_web", `{"type":"impersonated_service_account","source_credentials":{"type":"service_account","web":{"client_id":"cid"}}}`, imp, unsupportedSource},
		{"imp_source_with_installed", `{"type":"impersonated_service_account","source_credentials":{"type":"service_account","installed":{"client_id":"cid"}}}`, imp, unsupportedSource},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := validateCredentialsJSON([]byte(tc.payload), tc.expected)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			if tc.expected == "" {
				tc.expected = sa
			}
			require.Equal(t, tc.expected, got)
		})
	}
}
