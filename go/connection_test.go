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
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"cloud.google.com/go/bigquery"
	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/adbc-drivers/driverbase-go/testutil"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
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
				for _, setKey := range []string{tc.canonical, tc.legacy} {
					require.NoError(t, target.opts.SetOption(ctx, setKey, tc.value))
					for _, getKey := range []string{tc.canonical, tc.legacy} {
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

func testServiceAccountJSON(t *testing.T) []byte {
	t.Helper()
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
	return credJSON
}

func TestNewClientCredentialFileErrorsAndDebugLogs(t *testing.T) {
	t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "")
	t.Setenv("ADBC_DRIVER_BIGQUERY_ALLOW_EXTERNAL_ACCOUNT", "")

	const (
		inlineJSONMarker      = "inline-json-marker"
		multilineMarker       = "multiline-marker"
		shortTokenMarker      = "short-access-token-sentinel"
		longBlobMarker        = "long-blob-marker"
		oversizedInlineMarker = "oversized-inline-marker"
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

	externalAcctFile := filepath.Join(t.TempDir(), "ext-acct.json")
	require.NoError(t, os.WriteFile(externalAcctFile, []byte(`{"type":"external_account","token_url":"https://sts.googleapis.com/v1/token"}`), 0o600))

	badTokenURIFile := filepath.Join(t.TempDir(), "bad-uri.json")
	require.NoError(t, os.WriteFile(badTokenURIFile, []byte(`{"type":"service_account","token_uri":"https://bad-host.example/token"}`), 0o600))

	oversizedFile := filepath.Join(t.TempDir(), "large-cred.json")
	require.NoError(t, os.WriteFile(oversizedFile, bytes.Repeat([]byte("a"), maxCredentialSize+1), 0o600))

	credDir := filepath.Join(t.TempDir(), "dir-cred")
	require.NoError(t, os.Mkdir(credDir, 0o700))

	oversizedString := `{"type":"service_account","private_key":"` + oversizedInlineMarker + strings.Repeat("a", maxCredentialSize) + `"}`

	cases := []struct {
		name            string
		authType        string
		credentials     string
		credentialsType option.CredentialsType
		wantErrSubs     []string
		forbidden       string
	}{
		{
			name:        "empty file path with auto-detected credential type",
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
			name:        "inline JSON with auto-detected credential type",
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
			name:        "invalid JSON file with auto-detected credential type",
			authType:    OptionValueAuthTypeJSONCredentialFile,
			credentials: invalidJSONFile,
			wantErrSubs: []string{"invalid credential file", "invalid-json.json", "invalid credential JSON"},
			forbidden:   "not-json",
		},
		{
			name:            "mismatched explicit credential type in file",
			authType:        OptionValueAuthTypeJSONCredentialFile,
			credentials:     externalAcctFile,
			credentialsType: option.ServiceAccount,
			wantErrSubs:     []string{"invalid credential file", "ext-acct.json", `has type "external_account", expected "service_account"`},
		},
		{
			name:            "invalid token_uri in file with explicit credential type",
			authType:        OptionValueAuthTypeJSONCredentialFile,
			credentials:     badTokenURIFile,
			credentialsType: option.ServiceAccount,
			wantErrSubs:     []string{"invalid credential file", "bad-uri.json", "invalid 'token_uri'"},
			forbidden:       "bad-host.example",
		},
		{
			name:            "mismatched explicit credential type in JSON string",
			authType:        OptionValueAuthTypeJSONCredentialString,
			credentials:     `{"type":"authorized_user"}`,
			credentialsType: option.ServiceAccount,
			wantErrSubs:     []string{"invalid credentials:", `has type "authorized_user", expected "service_account"`},
		},
		{
			name:            "disallowed external_account in JSON string",
			authType:        OptionValueAuthTypeJSONCredentialString,
			credentials:     `{"type":"external_account","token_url":"https://sts.googleapis.com/v1/token"}`,
			credentialsType: option.ExternalAccount,
			wantErrSubs:     []string{"invalid credentials:", "ADBC_DRIVER_BIGQUERY_ALLOW_EXTERNAL_ACCOUNT"},
		},
		{
			name:            "malformed JSON string with explicit credential type omits content",
			authType:        OptionValueAuthTypeJSONCredentialString,
			credentials:     `marker-inline-bad-json`,
			credentialsType: option.ServiceAccount,
			wantErrSubs:     []string{"invalid credentials:", "invalid credential JSON"},
			forbidden:       "marker-inline-bad-json",
		},
		{
			name:            "invalid token_uri in JSON string with explicit credential type omits URL",
			authType:        OptionValueAuthTypeJSONCredentialString,
			credentials:     `{"type":"service_account","token_uri":"https://inline-bad-host.example/token"}`,
			credentialsType: option.ServiceAccount,
			wantErrSubs:     []string{"invalid credentials:", "invalid 'token_uri'"},
			forbidden:       "inline-bad-host.example",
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
		{
			name:            "oversized JSON string with explicit credential type",
			authType:        OptionValueAuthTypeJSONCredentialString,
			credentials:     oversizedString,
			credentialsType: option.ServiceAccount,
			wantErrSubs:     []string{"exceeds maximum size"},
			forbidden:       oversizedInlineMarker,
		},
		{
			name:        "oversized whitespace JSON string",
			authType:    OptionValueAuthTypeJSONCredentialString,
			credentials: strings.Repeat(" ", maxCredentialSize+1),
			wantErrSubs: []string{"exceeds maximum size"},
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
		credJSON := testServiceAccountJSON(t)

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

	t.Run("exact max-size JSON string boundary", func(t *testing.T) {
		credJSON := testServiceAccountJSON(t)
		exactCred := string(credJSON) + strings.Repeat(" ", maxCredentialSize-len(credJSON))
		require.Len(t, exactCred, maxCredentialSize)

		c := &connectionImpl{
			Logger:      quietLogger(),
			catalog:     "test-project",
			authType:    OptionValueAuthTypeJSONCredentialString,
			credentials: exactCred,
		}
		require.NoError(t, c.newClient(context.Background()))
		defer testutil.CheckedClose(t, c.client)

		cOver := &connectionImpl{
			Logger:      quietLogger(),
			catalog:     "test-project",
			authType:    OptionValueAuthTypeJSONCredentialString,
			credentials: exactCred + " ",
		}
		err := cOver.newClient(context.Background())
		requireStatus(t, err, adbc.StatusInvalidArgument)
		require.Contains(t, err.Error(), "exceeds maximum size")
	})
}

func TestReadCredentialFileBoundsAndMode(t *testing.T) {
	t.Run("symlink_to_regular_file", func(t *testing.T) {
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

	t.Run("exact_max_size", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "exact.json")
		want := bytes.Repeat([]byte("a"), maxCredentialSize)
		require.NoError(t, os.WriteFile(path, want, 0o600))

		got, err := readCredentialFile(path)
		require.NoError(t, err)
		require.Len(t, got, maxCredentialSize)
	})

	t.Run("named_pipe", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("POSIX FIFOs are not supported on Windows")
		}
		mkfifoPath, err := exec.LookPath("mkfifo")
		if err != nil {
			t.Skip("mkfifo not available on this platform")
		}
		fifo := filepath.Join(t.TempDir(), "cred-pipe.json")
		require.NoError(t, exec.Command(mkfifoPath, fifo).Run())

		done := make(chan error, 1)
		go func() {
			_, readErr := readCredentialFile(fifo)
			done <- readErr
		}()

		select {
		case err := <-done:
			require.Error(t, err)
			require.Contains(t, err.Error(), "must be a regular file")
			require.NotContains(t, err.Error(), "cred-pipe.json")
		case <-time.After(2 * time.Second):
			// Unblock any reader stuck in open(O_RDONLY) so the goroutine exits cleanly.
			if w, openErr := os.OpenFile(fifo, os.O_WRONLY|syscall.O_NONBLOCK, 0); openErr == nil {
				_ = w.Close()
				select {
				case readErr := <-done:
					t.Fatalf("readCredentialFile blocked on named pipe (unblocked with: %v)", readErr)
				case <-time.After(500 * time.Millisecond):
				}
			}
			t.Fatal("readCredentialFile blocked on named pipe")
		}
	})

	t.Run("device_files", func(t *testing.T) {
		paths := []string{os.DevNull}
		if _, err := os.Stat("/dev/zero"); err == nil {
			paths = append(paths, "/dev/zero")
		}
		for _, devPath := range paths {
			done := make(chan error, 1)
			go func() {
				_, readErr := readCredentialFile(devPath)
				done <- readErr
			}()
			select {
			case err := <-done:
				require.Error(t, err)
				require.Contains(t, err.Error(), "must be a regular file")
				require.NotContains(t, err.Error(), devPath)
			case <-time.After(2 * time.Second):
				t.Fatalf("readCredentialFile blocked on %s", devPath)
			}
		}
	})

	t.Run("missing_file_preserves_not_exist", func(t *testing.T) {
		missing := filepath.Join(t.TempDir(), "missing-read-cred.json")
		_, err := readCredentialFile(missing)
		require.ErrorIs(t, err, fs.ErrNotExist)
		require.NotContains(t, err.Error(), "missing-read-cred.json")
	})

	t.Run("bounded_reader_stops_at_limit", func(t *testing.T) {
		buf := bytes.Repeat([]byte("a"), maxCredentialSize*4)
		r := bytes.NewReader(buf)
		_, err := readBoundedCredential(r)
		require.Error(t, err)
		require.Contains(t, err.Error(), "exceeds maximum size")
		require.Equal(t, maxCredentialSize+1, len(buf)-r.Len())
	})

	t.Run("error_unwrapping", func(t *testing.T) {
		_, err := readBoundedCredential(iotest.ErrReader(&os.PathError{
			Op: "read", Path: "/private/cred.json", Err: fs.ErrPermission,
		}))
		require.ErrorIs(t, err, fs.ErrPermission)
		require.NotContains(t, err.Error(), "/private/cred.json")

		_, err = readBoundedCredential(iotest.ErrReader(errors.New("raw detail /private/cred.json")))
		require.EqualError(t, err, "unexpected I/O error")

		err = unwrapCredentialFileError(&os.PathError{Op: "open", Path: "/private/cred.json"})
		require.EqualError(t, err, "unexpected I/O error")
	})
}

func TestValidateCredentialsJSONValid(t *testing.T) {
	const validImpURL = "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/sa@proj.iam.gserviceaccount.com:generateAccessToken"

	t.Run("service_account_token_uris", func(t *testing.T) {
		t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "")
		t.Setenv("ADBC_DRIVER_BIGQUERY_ALLOW_EXTERNAL_ACCOUNT", "")

		validTokenURIs := []string{
			"https://oauth2.googleapis.com/token",
			"https://accounts.google.com/o/oauth2/token",
			"https://oauth2.mtls.googleapis.com:443/token",
			"https://oauth2.us-central1.rep.googleapis.com/token",
			"https://oauth2.us-central1.rep.mtls.googleapis.com/token",
			"https://oauth2-mypsc1.p.googleapis.com/token",
		}
		for _, uri := range validTokenURIs {
			got, err := validateCredentialsJSON([]byte(`{"type":"service_account","token_uri":"`+uri+`"}`), "")
			require.NoError(t, err, "uri=%s", uri)
			require.Equal(t, option.ServiceAccount, got)
		}
	})

	t.Run("impersonation_urls", func(t *testing.T) {
		t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "")
		t.Setenv("ADBC_DRIVER_BIGQUERY_ALLOW_EXTERNAL_ACCOUNT", "")

		validImpURLs := []string{
			validImpURL,
			"https://iamcredentials.googleapis.com/v1/projects/my-proj/serviceAccounts/sa%40proj.iam.gserviceaccount.com:generateAccessToken",
			"https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/123456789012345678901:generateAccessToken",
			"https://iamcredentials.us-central1.rep.googleapis.com/v1/projects/-/serviceAccounts/sa@proj.iam.gserviceaccount.com:generateAccessToken",
			"https://iamcredentials-mypsc1.p.googleapis.com/v1/projects/-/serviceAccounts/sa@proj.iam.gserviceaccount.com:generateAccessToken",
		}
		for _, u := range validImpURLs {
			payload := `{"type":"impersonated_service_account","service_account_impersonation_url":"` + u + `","source_credentials":{"type":"service_account"}}`
			got, err := validateCredentialsJSON([]byte(payload), option.ImpersonatedServiceAccount)
			require.NoError(t, err, "url=%s", u)
			require.Equal(t, option.ImpersonatedServiceAccount, got)
		}
	})

	cases := []struct {
		name         string
		payload      string
		expectedType option.CredentialsType
		universeEnv  string
		allowExtEnv  string
		wantType     option.CredentialsType
	}{
		{"sa_omitted_uri", `{"type":"service_account"}`, option.ServiceAccount, "", "", option.ServiceAccount},
		{"sa_explicit_gdu_env", `{"type":"service_account","universe_domain":"googleapis.com","token_uri":"https://oauth2.googleapis.com/token"}`, "", "googleapis.com", "", option.ServiceAccount},
		{"sa_custom_universe", `{"type":"service_account","universe_domain":"example.com","token_uri":"https://oauth2.example.com/token"}`, "", "example.com", "", option.ServiceAccount},
		{"sa_custom_universe_gdu_endpoint", `{"type":"service_account","universe_domain":"example.com","token_uri":"https://oauth2.googleapis.com/token"}`, "", "example.com", "", option.ServiceAccount},
		{"au_omitted_uri", `{"type":"authorized_user"}`, "", "", "", option.AuthorizedUser},
		{"au_valid_uri", `{"type":"authorized_user","token_uri":"https://oauth2.googleapis.com/token"}`, option.AuthorizedUser, "", "", option.AuthorizedUser},
		{"eaau_oauthtoken", `{"type":"external_account_authorized_user","token_url":"https://sts.googleapis.com/v1/oauthtoken"}`, "", "", "", credTypeExternalAccountAuthorizedUser},
		{"eaau_v1_token", `{"type":"external_account_authorized_user","token_url":"https://sts.googleapis.com/v1/token"}`, "", "", "", credTypeExternalAccountAuthorizedUser},
		{"imp_au_source", `{"type":"impersonated_service_account","service_account_impersonation_url":"` + validImpURL + `","source_credentials":{"type":"authorized_user","token_uri":"https://oauth2.googleapis.com/token"}}`, "", "", "", option.ImpersonatedServiceAccount},
		{"imp_eaau_source", `{"type":"impersonated_service_account","service_account_impersonation_url":"` + validImpURL + `","source_credentials":{"type":"external_account_authorized_user","token_url":"https://sts.googleapis.com/v1/oauthtoken"}}`, "", "", "", option.ImpersonatedServiceAccount},
		{"ext_opted_in_omitted_url", `{"type":"external_account"}`, option.ExternalAccount, "", "true", option.ExternalAccount},
		{"ext_opted_in_default_and_imp", `{"type":"external_account","token_url":"https://sts.googleapis.com/v1/token","service_account_impersonation_url":"` + validImpURL + `"}`, option.ExternalAccount, "", "true", option.ExternalAccount},
		{"ext_opted_in_regional_mtls", `{"type":"external_account","token_url":"https://sts.us-central1.rep.mtls.googleapis.com/v1/token"}`, option.ExternalAccount, "", "true", option.ExternalAccount},
		{"ext_opted_in_psc", `{"type":"external_account","token_url":"https://sts-mypsc1.p.googleapis.com/v1/token"}`, option.ExternalAccount, "", "true", option.ExternalAccount},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", tc.universeEnv)
			t.Setenv("ADBC_DRIVER_BIGQUERY_ALLOW_EXTERNAL_ACCOUNT", tc.allowExtEnv)
			got, err := validateCredentialsJSON([]byte(tc.payload), tc.expectedType)
			require.NoError(t, err)
			require.Equal(t, tc.wantType, got)
		})
	}
}

func TestValidateCredentialsJSONRejectsInvalid(t *testing.T) {
	const validImpURL = "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/sa@proj.iam.gserviceaccount.com:generateAccessToken"

	t.Run("invalid_token_uris", func(t *testing.T) {
		t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "")
		t.Setenv("ADBC_DRIVER_BIGQUERY_ALLOW_EXTERNAL_ACCOUNT", "")

		badURIs := []string{
			"http://oauth2.googleapis.com/token",
			"https://example.com/token",
			"https://oauth2xgoogleapis.com/token",
			"https://storage.googleapis.com/token",
			"https://oauth2.googleapis.com.example.com/token",
			"https://oauth2.googleapis.com@example.com/token",
			"https://oauth2.googleapis.com:/token",
			"https://oauth2.googleapis.com:8443/token",
			"https://oauth2.googleapis.com/token?x=1#frag",
			"https://oauth2.googleapis.com/v1/token",
			"https://oauth2.example.com/token",
		}
		for _, uri := range badURIs {
			_, err := validateCredentialsJSON([]byte(`{"type":"service_account","token_uri":"`+uri+`"}`), "")
			require.EqualError(t, err, "invalid 'token_uri' in credential JSON", "uri=%s", uri)
		}
		_, err := validateCredentialsJSON([]byte(`{"type":"authorized_user","token_uri":"https://example.com/token"}`), "")
		require.EqualError(t, err, "invalid 'token_uri' in credential JSON")
	})

	t.Run("invalid_sts_token_urls", func(t *testing.T) {
		t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "")
		t.Setenv("ADBC_DRIVER_BIGQUERY_ALLOW_EXTERNAL_ACCOUNT", "true")

		badURLs := []string{
			"https://stsxgoogleapis.com/v1/token",
			"https://other.example/v1/token",
			"http://sts.googleapis.com/v1/token",
			"https://sts.-bad.rep.mtls.googleapis.com/v1/token",
			"https://sts-1bad.p.googleapis.com/v1/token",
			"https://sts.googleapis.com/v1/oauthtoken",
		}
		for _, u := range badURLs {
			_, err := validateCredentialsJSON([]byte(`{"type":"external_account","token_url":"`+u+`"}`), option.ExternalAccount)
			require.EqualError(t, err, "invalid 'token_url' in credential JSON", "url=%s", u)
		}
	})

	t.Run("invalid_impersonation_urls", func(t *testing.T) {
		t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "")
		t.Setenv("ADBC_DRIVER_BIGQUERY_ALLOW_EXTERNAL_ACCOUNT", "")

		badURLs := []string{
			"https://iamcredentialsxgoogleapis.com/v1/projects/-/serviceAccounts/sa@proj.iam.gserviceaccount.com:generateAccessToken",
			"https://storage.googleapis.com/v1/projects/-/serviceAccounts/sa@proj.iam.gserviceaccount.com:generateAccessToken",
			"https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/sa@..proj.iam.gserviceaccount.com:generateAccessToken",
			"https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/sa%2fother@proj.iam.gserviceaccount.com:generateAccessToken",
			"https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/sa@proj.iam.gserviceaccount.com:signBlob",
		}
		for _, u := range badURLs {
			payload := `{"type":"impersonated_service_account","service_account_impersonation_url":"` + u + `","source_credentials":{"type":"service_account"}}`
			_, err := validateCredentialsJSON([]byte(payload), "")
			require.EqualError(t, err, "invalid 'service_account_impersonation_url' in credential JSON", "url=%s", u)
		}
	})

	cases := []struct {
		name         string
		payload      string
		expectedType option.CredentialsType
		universeEnv  string
		allowExtEnv  string
		wantErrSubs  []string
		forbidden    string
	}{
		{"malformed_syntax", `marker-not-json`, "", "", "", []string{"invalid credential JSON"}, "marker-not-json"},
		{"trailing_tokens", `{"type":"service_account"}{}`, "", "", "", []string{"invalid credential JSON"}, ""},
		{"json_array", `[]`, "", "", "", []string{"invalid credential JSON"}, ""},
		{"non_string_type", `{"type":123}`, "", "", "", []string{"invalid credential JSON"}, ""},
		{"json_null", `null`, "", "", "", []string{"missing 'type' field"}, ""},
		{"gdch_rejected", `{"type":"gdch_service_account"}`, "", "", "", []string{"unsupported credential type"}, "gdch_service_account"},
		{"polyglot_web", `{"type":"service_account","web":{"token_uri":"https://other.example/token"}}`, "", "", "", []string{"unsupported credential type"}, "other.example"},
		{"polyglot_installed", `{"type":"service_account","installed":{"token_uri":"https://other.example/token"}}`, "", "", "", []string{"unsupported credential type"}, "other.example"},
		{"unknown_type_no_echo", `{"type":"custom-type-marker"}`, option.ServiceAccount, "", "", []string{"unsupported credential type"}, "custom-type-marker"},
		{"mismatched_type", `{"type":"external_account"}`, option.ServiceAccount, "", "", []string{`credential JSON has type "external_account", expected "service_account"`}, ""},
		{"ext_env_unset", `{"type":"external_account"}`, option.ExternalAccount, "", "", []string{"ADBC_DRIVER_BIGQUERY_ALLOW_EXTERNAL_ACCOUNT", "GOOGLE_APPLICATION_CREDENTIALS"}, ""},
		{"ext_env_invalid", `{"type":"external_account"}`, option.ExternalAccount, "", "invalid", []string{"ADBC_DRIVER_BIGQUERY_ALLOW_EXTERNAL_ACCOUNT"}, ""},
		{"ext_env_false", `{"type":"external_account"}`, option.ExternalAccount, "", "false", []string{"ADBC_DRIVER_BIGQUERY_ALLOW_EXTERNAL_ACCOUNT"}, ""},
		{"ext_auto_detect", `{"type":"external_account"}`, "", "", "true", []string{"ADBC_DRIVER_BIGQUERY_ALLOW_EXTERNAL_ACCOUNT", "bigquery.auth.credentials_type=external_account"}, ""},
		{"ext_bad_imp_url", `{"type":"external_account","token_url":"https://sts.googleapis.com/v1/token","service_account_impersonation_url":"https://other.example/v1/projects/-/serviceAccounts/sa@proj.iam.gserviceaccount.com:generateAccessToken"}`, option.ExternalAccount, "", "true", []string{"invalid 'service_account_impersonation_url'"}, "other.example"},
		{"eaau_missing_token_url", `{"type":"external_account_authorized_user"}`, "", "", "", []string{"missing 'token_url'"}, ""},
		{"eaau_bad_token_url", `{"type":"external_account_authorized_user","token_url":"https://other.example/v1/oauthtoken"}`, "", "", "", []string{"invalid 'token_url'"}, "other.example"},
		{"imp_missing_url", `{"type":"impersonated_service_account","source_credentials":{"type":"service_account"}}`, "", "", "", []string{"missing 'service_account_impersonation_url'"}, ""},
		{"imp_missing_source", `{"type":"impersonated_service_account","service_account_impersonation_url":"` + validImpURL + `"}`, "", "", "", []string{"missing 'source_credentials'"}, ""},
		{"imp_null_source", `{"type":"impersonated_service_account","service_account_impersonation_url":"` + validImpURL + `","source_credentials":null}`, "", "", "", []string{"missing 'source_credentials'"}, ""},
		{"imp_empty_source", `{"type":"impersonated_service_account","service_account_impersonation_url":"` + validImpURL + `","source_credentials":{}}`, "", "", "", []string{"missing 'type' field in 'source_credentials'"}, ""},
		{"imp_ext_source_with_opt_in", `{"type":"impersonated_service_account","service_account_impersonation_url":"` + validImpURL + `","source_credentials":{"type":"external_account"}}`, "", "", "true", []string{"unsupported credential type in 'source_credentials'"}, ""},
		{"imp_nested_imp", `{"type":"impersonated_service_account","service_account_impersonation_url":"` + validImpURL + `","source_credentials":{"type":"impersonated_service_account","service_account_impersonation_url":"` + validImpURL + `","source_credentials":{"type":"service_account"}}}`, "", "", "", []string{"unsupported credential type in 'source_credentials'"}, ""},
		{"imp_source_bad_universe", `{"type":"impersonated_service_account","service_account_impersonation_url":"` + validImpURL + `","source_credentials":{"type":"service_account","universe_domain":"example.com"}}`, "", "", "", []string{"'universe_domain'"}, "example.com"},
		{"imp_source_missing_eaau_url", `{"type":"impersonated_service_account","service_account_impersonation_url":"` + validImpURL + `","source_credentials":{"type":"external_account_authorized_user"}}`, "", "", "", []string{"missing 'token_url'"}, ""},
		{"imp_source_bad_eaau_url", `{"type":"impersonated_service_account","service_account_impersonation_url":"` + validImpURL + `","source_credentials":{"type":"external_account_authorized_user","token_url":"https://other.example/v1/oauthtoken"}}`, "", "", "", []string{"invalid 'token_url'"}, "other.example"},
		{"imp_dup_source_merge", `{"type":"impersonated_service_account","service_account_impersonation_url":"` + validImpURL + `","source_credentials":{"type":"service_account","token_uri":"https://other.example/token"},"SOURCE_CREDENTIALS":{"type":"service_account"}}`, "", "", "", []string{"invalid 'token_uri'"}, "other.example"},
		{"unicode_kelvin_token_uri", "{\"type\":\"service_account\",\"to\u212Aen_uri\":\"https://other.example/token\"}", "", "", "", []string{"invalid 'token_uri'"}, "other.example"},
		{"dup_case_token_uri", `{"type":"service_account","token_uri":"https://oauth2.googleapis.com/token","TOKEN_URI":"https://other.example/token"}`, "", "", "", []string{"invalid 'token_uri'"}, "other.example"},
		{"unicode_long_s_source", "{\"type\":\"impersonated_service_account\",\"service_account_impersonation_url\":\"" + validImpURL + "\",\"\u017Fource_credentials\":{\"type\":\"external_account\"}}", "", "", "", []string{"unsupported credential type in 'source_credentials'"}, ""},
		{"universe_case_mismatch", `{"type":"service_account","universe_domain":"GoogleAPIs.com"}`, "", "", "", []string{"'universe_domain'"}, "GoogleAPIs.com"},
		{"universe_wrong_under_gdu", `{"type":"service_account","universe_domain":"example.com"}`, "", "", "", []string{"'universe_domain'"}, "example.com"},
		{"universe_env_malformed", `{"type":"service_account"}`, "", "not a valid domain!", "", []string{"GOOGLE_CLOUD_UNIVERSE_DOMAIN"}, "not a valid domain!"},
		{"universe_env_overlong", `{"type":"service_account"}`, "", strings.Repeat("a.", 127) + "com", "", []string{"GOOGLE_CLOUD_UNIVERSE_DOMAIN"}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", tc.universeEnv)
			t.Setenv("ADBC_DRIVER_BIGQUERY_ALLOW_EXTERNAL_ACCOUNT", tc.allowExtEnv)
			_, err := validateCredentialsJSON([]byte(tc.payload), tc.expectedType)
			require.Error(t, err)
			for _, sub := range tc.wantErrSubs {
				require.Contains(t, err.Error(), sub)
			}
			if tc.forbidden != "" {
				require.NotContains(t, err.Error(), tc.forbidden)
			}
		})
	}
}
