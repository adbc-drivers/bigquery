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
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"cloud.google.com/go/bigquery"
	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/adbc-drivers/driverbase-go/testutil"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"
)

type recordedTableOp struct {
	method  string
	project string
	dataset string
	table   string
}

type recordedLoadJob struct {
	jobProject  string
	destProject string
	destDataset string
	destTable   string
}

type fakeBigQueryIngestServer struct {
	t      *testing.T
	server *httptest.Server

	mu       sync.Mutex
	tables   map[string]bool
	tableOps []recordedTableOp
	loadJobs []recordedLoadJob
}

func newFakeBigQueryIngestServer(t *testing.T, existingTables ...string) *fakeBigQueryIngestServer {
	t.Helper()
	s := &fakeBigQueryIngestServer{
		t:      t,
		tables: make(map[string]bool, len(existingTables)),
	}
	for _, tbl := range existingTables {
		s.tables[tbl] = true
	}
	s.server = httptest.NewServer(http.HandlerFunc(s.serve))
	t.Cleanup(s.server.Close)
	return s
}

func (s *fakeBigQueryIngestServer) client(projectID string) *bigquery.Client {
	s.t.Helper()
	client, err := bigquery.NewClient(
		context.Background(),
		projectID,
		option.WithEndpoint(s.server.URL+"/bigquery/v2/"),
		option.WithHTTPClient(s.server.Client()),
		option.WithoutAuthentication(),
	)
	require.NoError(s.t, err)
	s.t.Cleanup(func() { testutil.CheckedClose(s.t, client) })
	return client
}

func (s *fakeBigQueryIngestServer) serve(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	path := strings.TrimPrefix(r.URL.Path, "/upload")
	path = strings.TrimPrefix(path, "/bigquery/v2/")
	parts := strings.Split(strings.Trim(path, "/"), "/")

	// /projects/{project}/datasets/{dataset}/tables[/{table}]
	if len(parts) >= 5 && parts[0] == "projects" && parts[2] == "datasets" && parts[4] == "tables" {
		project, dataset := parts[1], parts[3]
		if r.Method == http.MethodPost && len(parts) == 5 {
			var body struct {
				TableReference struct {
					ProjectID string `json:"projectId"`
					DatasetID string `json:"datasetId"`
					TableID   string `json:"tableId"`
				} `json:"tableReference"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			table := body.TableReference.TableID
			key := fmt.Sprintf("%s.%s.%s", project, dataset, table)
			s.mu.Lock()
			s.tables[key] = true
			s.tableOps = append(s.tableOps, recordedTableOp{
				method: r.Method, project: project, dataset: dataset, table: table,
			})
			s.mu.Unlock()
			_, _ = fmt.Fprintf(w, `{"tableReference":{"projectId":%q,"datasetId":%q,"tableId":%q}}`, project, dataset, table)
			return
		}
		if len(parts) == 6 {
			table := parts[5]
			key := fmt.Sprintf("%s.%s.%s", project, dataset, table)
			s.mu.Lock()
			s.tableOps = append(s.tableOps, recordedTableOp{
				method: r.Method, project: project, dataset: dataset, table: table,
			})
			exists := s.tables[key]
			if r.Method == http.MethodDelete {
				delete(s.tables, key)
			}
			s.mu.Unlock()

			switch r.Method {
			case http.MethodGet:
				if !exists {
					w.WriteHeader(http.StatusNotFound)
					_, _ = io.WriteString(w, `{"error":{"code":404,"message":"Not found"}}`)
					return
				}
				_, _ = fmt.Fprintf(w, `{"tableReference":{"projectId":%q,"datasetId":%q,"tableId":%q}}`, project, dataset, table)
				return
			case http.MethodDelete:
				w.WriteHeader(http.StatusNoContent)
				return
			}
		}
	}

	// /projects/{project}/jobs[/{jobID}]
	if len(parts) >= 3 && parts[0] == "projects" && parts[2] == "jobs" {
		jobProject := parts[1]
		if r.Method == http.MethodPost && len(parts) == 3 {
			jobMeta, err := decodeJobInsertBody(r)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			s.mu.Lock()
			s.loadJobs = append(s.loadJobs, recordedLoadJob{
				jobProject:  jobProject,
				destProject: jobMeta.Configuration.Load.DestinationTable.ProjectID,
				destDataset: jobMeta.Configuration.Load.DestinationTable.DatasetID,
				destTable:   jobMeta.Configuration.Load.DestinationTable.TableID,
			})
			s.mu.Unlock()
			_, _ = fmt.Fprintf(w, `{"jobReference":{"projectId":%q,"jobId":%q},"status":{"state":"DONE"}}`, jobProject, jobMeta.JobReference.JobID)
			return
		}
		if r.Method == http.MethodGet && len(parts) == 4 {
			_, _ = fmt.Fprintf(w, `{"jobReference":{"projectId":%q,"jobId":%q},"status":{"state":"DONE"}}`, jobProject, parts[3])
			return
		}
	}

	http.NotFound(w, r)
}

type decodedJobInsert struct {
	JobReference struct {
		ProjectID string `json:"projectId"`
		JobID     string `json:"jobId"`
	} `json:"jobReference"`
	Configuration struct {
		Load struct {
			DestinationTable struct {
				ProjectID string `json:"projectId"`
				DatasetID string `json:"datasetId"`
				TableID   string `json:"tableId"`
			} `json:"destinationTable"`
		} `json:"load"`
	} `json:"configuration"`
}

func decodeJobInsertBody(r *http.Request) (decodedJobInsert, error) {
	var body decodedJobInsert
	mediaType, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err == nil && strings.HasPrefix(mediaType, "multipart/") {
		mr := multipart.NewReader(r.Body, params["boundary"])
		part, err := mr.NextPart()
		if err != nil {
			return body, err
		}
		defer func() { _ = part.Close() }()
		if err := json.NewDecoder(part).Decode(&body); err != nil {
			return body, err
		}
		return body, nil
	}
	err = json.NewDecoder(r.Body).Decode(&body)
	return body, err
}

func makeTestIngestBatch(t *testing.T, alloc memory.Allocator) arrow.RecordBatch {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	}, nil)
	bldr := array.NewInt64Builder(alloc)
	defer bldr.Release()
	bldr.AppendValues([]int64{1, 2}, nil)
	col := bldr.NewArray()
	defer col.Release()
	return array.NewRecordBatch(schema, []arrow.Array{col}, 2)
}

func assertReplacedTargetTable(
	t *testing.T,
	srv *fakeBigQueryIngestServer,
	billingProject, defaultDataset, wantProject, wantDataset, tableName string,
) {
	t.Helper()

	srv.mu.Lock()
	tableOps := append([]recordedTableOp(nil), srv.tableOps...)
	initialTableStillExists := srv.tables[fmt.Sprintf("%s.%s.%s", billingProject, defaultDataset, tableName)]
	srv.mu.Unlock()

	require.NotEmpty(t, tableOps)
	var sawDelete, sawCreate bool
	for _, op := range tableOps {
		require.Equal(t, wantProject, op.project, "unexpected project for %s op", op.method)
		require.Equal(t, wantDataset, op.dataset, "unexpected dataset for %s op", op.method)
		require.Equal(t, tableName, op.table)
		if op.method == http.MethodDelete {
			sawDelete = true
		}
		if op.method == http.MethodPost {
			sawCreate = true
		}
	}
	require.True(t, sawDelete, "expected replace mode to delete target table")
	require.True(t, sawCreate, "expected replace mode to recreate target table")
	if wantProject != billingProject {
		require.True(t, initialTableStillExists, "initial project table should not be modified")
	}
}

type ingestTargetCase struct {
	name           string
	switchCatalog  string
	stmtProject    *string
	targetCatalog  string
	targetSchema   string
	wantProject    string
	wantDataset    string
	existingTables []string
}

func ingestTargetCases(billingProject, defaultDataset string) []ingestTargetCase {
	return []ingestTargetCase{
		{
			name:           "SetCurrentCatalog",
			switchCatalog:  "project-B",
			wantProject:    "project-B",
			wantDataset:    defaultDataset,
			existingTables: []string{"project-A.shared_ds.target_tbl", "project-B.shared_ds.target_tbl"},
		},
		{
			name:           "statement default_project_id",
			stmtProject:    new("project-B"),
			wantProject:    "project-B",
			wantDataset:    defaultDataset,
			existingTables: []string{"project-A.shared_ds.target_tbl", "project-B.shared_ds.target_tbl"},
		},
		{
			name:           "explicit target_catalog overrides defaults",
			switchCatalog:  "project-B",
			targetCatalog:  "project-C",
			targetSchema:   "ds_c",
			wantProject:    "project-C",
			wantDataset:    "ds_c",
			existingTables: []string{"project-A.shared_ds.target_tbl", "project-B.shared_ds.target_tbl", "project-C.ds_c.target_tbl"},
		},
		{
			name:           "fallback to client project when default_project_id cleared",
			stmtProject:    new(""),
			wantProject:    billingProject,
			wantDataset:    defaultDataset,
			existingTables: []string{"project-A.shared_ds.target_tbl"},
		},
	}
}

func TestBulkIngest_TargetCatalogResolution(t *testing.T) {
	const (
		billingProject = "project-A"
		defaultDataset = "shared_ds"
		tableName      = "target_tbl"
	)

	for _, tc := range ingestTargetCases(billingProject, defaultDataset) {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			srv := newFakeBigQueryIngestServer(t, tc.existingTables...)
			alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer alloc.AssertSize(t, 0)

			cnxn := &connectionImpl{
				Alloc:       alloc,
				Logger:      quietLogger(),
				ErrorHelper: driverbase.ErrorHelper{DriverName: "BigQuery"},
				catalog:     billingProject,
				dbSchema:    defaultDataset,
				client:      srv.client(billingProject),
			}
			if tc.switchCatalog != "" {
				require.NoError(t, cnxn.SetCurrentCatalog(ctx, tc.switchCatalog))
			}

			stmt, err := cnxn.NewStatement(ctx)
			require.NoError(t, err)
			defer func() { require.NoError(t, stmt.Close(ctx)) }()

			if tc.stmtProject != nil {
				require.NoError(t, stmt.SetOption(ctx, OptionQueryDefaultProjectID, *tc.stmtProject))
			}
			if tc.targetCatalog != "" {
				require.NoError(t, stmt.SetOption(ctx, adbc.OptionValueIngestTargetCatalog, tc.targetCatalog))
			}
			if tc.targetSchema != "" {
				require.NoError(t, stmt.SetOption(ctx, adbc.OptionValueIngestTargetDBSchema, tc.targetSchema))
			}
			require.NoError(t, stmt.SetOption(ctx, adbc.OptionKeyIngestTargetTable, tableName))
			require.NoError(t, stmt.SetOption(ctx, adbc.OptionKeyIngestMode, adbc.OptionValueIngestModeReplace))

			batch := makeTestIngestBatch(t, alloc)
			defer batch.Release()
			require.NoError(t, stmt.Bind(ctx, batch))

			rows, err := stmt.ExecuteUpdate(ctx)
			require.NoError(t, err)
			require.Equal(t, int64(2), rows)

			assertReplacedTargetTable(t, srv, billingProject, defaultDataset, tc.wantProject, tc.wantDataset, tableName)

			srv.mu.Lock()
			loadJobs := append([]recordedLoadJob(nil), srv.loadJobs...)
			srv.mu.Unlock()

			require.Len(t, loadJobs, 1)
			require.Equal(t, billingProject, loadJobs[0].jobProject)
			require.Equal(t, tc.wantProject, loadJobs[0].destProject)
			require.Equal(t, tc.wantDataset, loadJobs[0].destDataset)
			require.Equal(t, tableName, loadJobs[0].destTable)
		})
	}
}

func TestStorageWriteBulkIngest_TargetCatalogResolution(t *testing.T) {
	const (
		billingProject = "project-A"
		defaultDataset = "shared_ds"
		tableName      = "target_tbl"
	)

	for _, tc := range ingestTargetCases(billingProject, defaultDataset) {
		t.Run(tc.name, func(t *testing.T) {
			// Ensure storage.NewBigQueryWriteClient never reads host credentials.
			t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", filepath.Join(t.TempDir(), "missing.json"))

			ctx := context.Background()
			srv := newFakeBigQueryIngestServer(t, tc.existingTables...)

			cnxn := &connectionImpl{
				Logger:      quietLogger(),
				ErrorHelper: driverbase.ErrorHelper{DriverName: "BigQuery"},
				catalog:     billingProject,
				dbSchema:    defaultDataset,
				client:      srv.client(billingProject),
			}
			if tc.switchCatalog != "" {
				require.NoError(t, cnxn.SetCurrentCatalog(ctx, tc.switchCatalog))
			}

			rawStmt, err := cnxn.NewStatement(ctx)
			require.NoError(t, err)
			st := rawStmt.(*statement)
			defer func() { require.NoError(t, st.Close(ctx)) }()

			if tc.stmtProject != nil {
				require.NoError(t, st.SetOption(ctx, OptionQueryDefaultProjectID, *tc.stmtProject))
			}
			if tc.targetCatalog != "" {
				require.NoError(t, st.SetOption(ctx, adbc.OptionValueIngestTargetCatalog, tc.targetCatalog))
			}
			if tc.targetSchema != "" {
				require.NoError(t, st.SetOption(ctx, adbc.OptionValueIngestTargetDBSchema, tc.targetSchema))
			}
			require.NoError(t, st.SetOption(ctx, adbc.OptionKeyIngestTargetTable, tableName))

			schema := arrow.NewSchema([]arrow.Field{
				{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
			}, nil)
			impl := &storageWriteBulkIngestImpl{
				alloc:       memory.DefaultAllocator,
				schema:      schema,
				logger:      quietLogger(),
				options:     st.ingest,
				queryConfig: st.queryConfig,
				client:      cnxn.client,
			}
			defer func() { require.NoError(t, impl.Finalize(ctx, false)) }()

			// Init resolves impl.table and impl.tableReference before creating the write client.
			_ = impl.Init(ctx)
			wantRef := fmt.Sprintf("projects/%s/datasets/%s/tables/%s", tc.wantProject, tc.wantDataset, tableName)
			require.NotNil(t, impl.table)
			require.Equal(t, wantRef, impl.tableReference)

			err = impl.CreateTable(ctx, schema, driverbase.BulkIngestTableExistsDrop, driverbase.BulkIngestTableMissingCreate)
			require.NoError(t, err)

			assertReplacedTargetTable(t, srv, billingProject, defaultDataset, tc.wantProject, tc.wantDataset, tableName)
		})
	}
}

func TestBulkIngest_MissingSchemaReturnsInvalidState(t *testing.T) {
	for _, method := range []string{OptionValueBulkIngestMethodLoad, OptionValueBulkIngestMethodStorageWrite} {
		t.Run(method, func(t *testing.T) {
			t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", filepath.Join(t.TempDir(), "missing.json"))

			ctx := context.Background()
			srv := newFakeBigQueryIngestServer(t)
			alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer alloc.AssertSize(t, 0)

			cnxn := &connectionImpl{
				Alloc:       alloc,
				Logger:      quietLogger(),
				ErrorHelper: driverbase.ErrorHelper{DriverName: "BigQuery"},
				catalog:     "project-A",
				client:      srv.client("project-A"),
			}

			stmt, err := cnxn.NewStatement(ctx)
			require.NoError(t, err)
			defer func() { require.NoError(t, stmt.Close(ctx)) }()

			require.NoError(t, stmt.SetOption(ctx, OptionBulkIngestMethod, method))
			require.NoError(t, stmt.SetOption(ctx, adbc.OptionKeyIngestTargetTable, "target_tbl"))

			batch := makeTestIngestBatch(t, alloc)
			defer batch.Release()
			require.NoError(t, stmt.Bind(ctx, batch))

			_, err = stmt.ExecuteUpdate(ctx)
			requireStatus(t, err, adbc.StatusInvalidState)

			srv.mu.Lock()
			defer srv.mu.Unlock()
			require.Empty(t, srv.tableOps)
			require.Empty(t, srv.loadJobs)
		})
	}
}
