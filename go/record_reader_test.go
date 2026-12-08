// Copyright (c) 2025 ADBC Drivers Contributors
//
// This file has been modified from its original version, which is
// under the Apache License:
//
// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package bigquery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	bq "google.golang.org/api/bigquery/v2"
	"google.golang.org/api/option"
)

func TestEmptyArrowIteratorNext(t *testing.T) {
	iter := emptyArrowIterator{}
	res, err := iter.Next()

	require.Nil(t, res)
	require.Error(t, err)
}

func TestEmptyArrowIteratorSchema(t *testing.T) {
	iter := emptyArrowIterator{}
	schema := iter.Schema()

	require.Empty(t, schema)
}

func TestEmptyArrowIteratorSerializedArrowSchema(t *testing.T) {
	iter := emptyArrowIterator{}
	serializedSchema := iter.SerializedArrowSchema()

	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	rdr, schema, err := ipcReaderFromArrowIterator(iter, nil, "", alloc)
	require.NoError(t, err)
	defer rdr.Release()
	require.Empty(t, schema.Fields(), "serialized schema had %d bytes", len(serializedSchema))
	require.Empty(t, rdr.Schema().Fields(), "serialized schema had %d bytes", len(serializedSchema))
}

func TestMetadataFromJobStatistics(t *testing.T) {
	stats := sampleJobStatistics()

	metadata := make(map[string]string)
	err := metadataFromJobStatistics(metadata, stats, "")
	require.NoError(t, err)

	assert.Equal(t, "2026-01-02T03:04:05.000000006Z", metadata["BIGQUERY:statistics:creation_time"])
	assert.Equal(t, "1024", metadata["BIGQUERY:statistics:total_bytes_processed"])
	assert.Equal(t, "2000000", metadata["BIGQUERY:statistics:total_slot_duration"])
	assert.Equal(t, "5000000", metadata["BIGQUERY:statistics:final_execution_duration"])
	assert.Equal(t, "ENTERPRISE", metadata["BIGQUERY:statistics:edition"])
	assert.Equal(t, "0.75", metadata["BIGQUERY:statistics:completion_ratio"])
	assert.Equal(t, "3", metadata["BIGQUERY:statistics:query:billing_tier"])
	assert.Equal(t, "true", metadata["BIGQUERY:statistics:query:cache_hit"])
	assert.Equal(t, "SELECT", metadata["BIGQUERY:statistics:query:statement_type"])
	assert.Equal(t, "2048", metadata["BIGQUERY:statistics:query:total_bytes_billed"])
	assert.Equal(t, "4096", metadata["BIGQUERY:statistics:query:total_bytes_processed"])
	assert.Equal(t, "PRECISE", metadata["BIGQUERY:statistics:query:total_bytes_processed_accuracy"])
	assert.Equal(t, "6", metadata["BIGQUERY:statistics:query:num_dml_affected_rows"])
	assert.Equal(t, "33", metadata["BIGQUERY:statistics:query:slot_millis"])
	assert.Equal(t, "CREATE_TABLE", metadata["BIGQUERY:statistics:query:ddl_operation_performed"])

	var reservationUsage []bigquery.ReservationUsage
	require.NoError(t, json.Unmarshal([]byte(metadata["BIGQUERY:statistics:reservation_usage"]), &reservationUsage))
	require.Len(t, reservationUsage, 1)
	assert.Equal(t, "primary", reservationUsage[0].Name)
	assert.Equal(t, int64(12), reservationUsage[0].SlotMillis)

	var dmlStats bigquery.DMLStatistics
	require.NoError(t, json.Unmarshal([]byte(metadata["BIGQUERY:statistics:query:dml_stats"]), &dmlStats))
	assert.Equal(t, int64(1), dmlStats.InsertedRowCount)
	assert.Equal(t, int64(2), dmlStats.DeletedRowCount)
	assert.Equal(t, int64(3), dmlStats.UpdatedRowCount)

	var exportStats bigquery.ExportDataStatistics
	require.NoError(t, json.Unmarshal([]byte(metadata["BIGQUERY:statistics:query:export_data_statistics"]), &exportStats))
	assert.Equal(t, int64(4), exportStats.FileCount)
	assert.Equal(t, int64(5), exportStats.RowCount)

	assert.NotContains(t, metadata, "BIGQUERY:statistics:query:query_plan")
	assert.NotContains(t, metadata, "BIGQUERY:statistics:query:timeline")
	assert.NotContains(t, metadata, "BIGQUERY:statistics:query:referenced_tables")
	assert.NotContains(t, metadata, "BIGQUERY:statistics:query:schema")

	assert.Equal(t, "2026-01-02T03:04:05.000000006Z", metadata["BIGQUERY:Statistics:CreationTime"])
	assert.Equal(t, "1024", metadata["BIGQUERY:Statistics:TotalBytesProcessed"])
	assert.Equal(t, "2000000", metadata["BIGQUERY:Statistics:TotalSlotDuration"])
	assert.Equal(t, "5000000", metadata["BIGQUERY:Statistics:FinalExecutionDuration"])
	assert.Equal(t, "ENTERPRISE", metadata["BIGQUERY:Statistics:Edition"])
	assert.Equal(t, "0.75", metadata["BIGQUERY:Statistics:CompletionRatio"])
	assert.Equal(t, "3", metadata["BIGQUERY:Statistics:Query:BillingTier"])
	assert.Equal(t, "true", metadata["BIGQUERY:Statistics:Query:CacheHit"])
	assert.Equal(t, "SELECT", metadata["BIGQUERY:Statistics:Query:StatementType"])
	assert.Equal(t, "2048", metadata["BIGQUERY:Statistics:Query:TotalBytesBilled"])
	assert.Equal(t, "4096", metadata["BIGQUERY:Statistics:Query:TotalBytesProcessed"])
	assert.Equal(t, "PRECISE", metadata["BIGQUERY:Statistics:Query:TotalBytesProcessedAccuracy"])
	assert.Equal(t, "6", metadata["BIGQUERY:Statistics:Query:NumDMLAffectedRows"])
	assert.Equal(t, "33", metadata["BIGQUERY:Statistics:Query:SlotMillis"])
	assert.Equal(t, "CREATE_TABLE", metadata["BIGQUERY:Statistics:Query:DDLOperationPerformed"])

	var legacyReservationUsage []bigquery.ReservationUsage
	require.NoError(t, json.Unmarshal([]byte(metadata["BIGQUERY:Statistics:ReservationUsage"]), &legacyReservationUsage))
	require.Len(t, legacyReservationUsage, 1)
	assert.Equal(t, "primary", legacyReservationUsage[0].Name)
	assert.Equal(t, int64(12), legacyReservationUsage[0].SlotMillis)

	var legacyDmlStats bigquery.DMLStatistics
	require.NoError(t, json.Unmarshal([]byte(metadata["BIGQUERY:Statistics:Query:DMLStats"]), &legacyDmlStats))
	assert.Equal(t, int64(1), legacyDmlStats.InsertedRowCount)
	assert.Equal(t, int64(2), legacyDmlStats.DeletedRowCount)
	assert.Equal(t, int64(3), legacyDmlStats.UpdatedRowCount)

	var legacyExportStats bigquery.ExportDataStatistics
	require.NoError(t, json.Unmarshal([]byte(metadata["BIGQUERY:Statistics:Query:ExportDataStatistics"]), &legacyExportStats))
	assert.Equal(t, int64(4), legacyExportStats.FileCount)
	assert.Equal(t, int64(5), legacyExportStats.RowCount)

	assert.NotContains(t, metadata, "BIGQUERY:Statistics:Query:QueryPlan")
	assert.NotContains(t, metadata, "BIGQUERY:Statistics:Query:Timeline")
	assert.NotContains(t, metadata, "BIGQUERY:Statistics:Query:ReferencedTables")
	assert.NotContains(t, metadata, "BIGQUERY:Statistics:Query:Schema")
}

func TestIpcReaderFromArrowIteratorAttachesJobStatisticsMetadata(t *testing.T) {
	iter := emptyArrowIterator{}

	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	rdr, schema, err := ipcReaderFromArrowIterator(iter, &jobStatisticsSchemaEnhancer{
		stats: sampleJobStatistics(),
		jobID: "job-abc",
	}, "job-abc", alloc)
	require.NoError(t, err)
	defer rdr.Release()

	metadata := schema.Metadata().ToMap()
	assert.Equal(t, "3", metadata["BIGQUERY:statistics:query:billing_tier"])
	assert.Equal(t, "SELECT", metadata["BIGQUERY:statistics:query:statement_type"])
	assert.Equal(t, "job-abc", metadata[MetadataKeyBigqueryQueryID])
}

func TestDryRunArrowIteratorAttachesJobStatisticsMetadata(t *testing.T) {
	it, err := newDryRunArrowIterator(sampleJobStatistics(), "dryrun-job")
	require.NoError(t, err)

	schema, err := flight.DeserializeSchema(it.SerializedArrowSchema(), nil)
	require.NoError(t, err)

	metadata := schema.Metadata().ToMap()
	assert.Equal(t, "3", metadata["BIGQUERY:statistics:query:billing_tier"])
	assert.Equal(t, "SELECT", metadata["BIGQUERY:statistics:query:statement_type"])
	assert.Equal(t, "dryrun-job", metadata[MetadataKeyBigqueryQueryID])
}

func sampleJobStatistics() *bigquery.JobStatistics {
	return &bigquery.JobStatistics{
		CreationTime:           time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC),
		StartTime:              time.Date(2026, 1, 2, 3, 4, 6, 7, time.UTC),
		EndTime:                time.Date(2026, 1, 2, 3, 4, 7, 8, time.UTC),
		TotalBytesProcessed:    1024,
		TotalSlotDuration:      2 * time.Millisecond,
		ReservationUsage:       []*bigquery.ReservationUsage{{Name: "primary", SlotMillis: 12}},
		ReservationID:          "reservation-id",
		NumChildJobs:           2,
		ParentJobID:            "parent-job-id",
		TransactionInfo:        &bigquery.TransactionInfo{TransactionID: "transaction-id"},
		SessionInfo:            &bigquery.SessionInfo{SessionID: "session-id"},
		FinalExecutionDuration: 5 * time.Millisecond,
		Edition:                bigquery.ReservationEditionEnterprise,
		CompletionRatio:        0.75,
		Details: &bigquery.QueryStatistics{
			BillingTier:                   3,
			CacheHit:                      true,
			StatementType:                 "SELECT",
			TotalBytesBilled:              2048,
			TotalBytesProcessed:           4096,
			TotalBytesProcessedAccuracy:   "PRECISE",
			QueryPlan:                     []*bigquery.ExplainQueryStage{{ID: 1, Name: "omitted"}},
			NumDMLAffectedRows:            6,
			DMLStats:                      &bigquery.DMLStatistics{InsertedRowCount: 1, DeletedRowCount: 2, UpdatedRowCount: 3},
			Timeline:                      []*bigquery.QueryTimelineSample{{Elapsed: time.Millisecond}},
			ReferencedTables:              []*bigquery.Table{{ProjectID: "project", DatasetID: "dataset", TableID: "table"}},
			Schema:                        bigquery.Schema{&bigquery.FieldSchema{Name: "omitted", Type: bigquery.StringFieldType}},
			SlotMillis:                    33,
			UndeclaredQueryParameterNames: []string{"parameter"},
			DDLOperationPerformed:         "CREATE_TABLE",
			ExportDataStatistics:          &bigquery.ExportDataStatistics{FileCount: 4, RowCount: 5},
		},
	}
}

type failingArrowIterator struct{}

func (failingArrowIterator) Next() (*bigquery.ArrowRecordBatch, error) {
	return nil, fmt.Errorf("stream failed")
}

func (failingArrowIterator) Schema() bigquery.Schema {
	return bigquery.Schema{{Name: "col", Type: bigquery.StringFieldType}}
}

func (failingArrowIterator) SerializedArrowSchema() []byte {
	return nil
}

func TestIpcReaderFromArrowIteratorPropagatesReaderError(t *testing.T) {
	rdr, schema, err := ipcReaderFromArrowIterator(failingArrowIterator{}, nil, "job", memory.NewCheckedAllocator(memory.DefaultAllocator))
	require.Error(t, err)
	_, ok := errors.AsType[adbc.Error](err)
	require.True(t, ok)
	require.Nil(t, rdr)
	require.Nil(t, schema)
}

func TestArrowValueToQueryParameterValueListVariants(t *testing.T) {
	tests := []struct {
		name  string
		build func(mem memory.Allocator) (arrow.Field, arrow.Array)
	}{
		{
			name: "List",
			build: func(mem memory.Allocator) (arrow.Field, arrow.Array) {
				b := array.NewListBuilder(mem, arrow.PrimitiveTypes.Int64)
				defer b.Release()
				b.Append(true)
				b.ValueBuilder().(*array.Int64Builder).AppendValues([]int64{10, 20}, nil)
				arr := b.NewArray()
				return arrow.Field{Name: "p", Type: arr.DataType(), Nullable: true}, arr
			},
		},
		{
			name: "LargeList",
			build: func(mem memory.Allocator) (arrow.Field, arrow.Array) {
				b := array.NewLargeListBuilder(mem, arrow.PrimitiveTypes.Int64)
				defer b.Release()
				b.Append(true)
				b.ValueBuilder().(*array.Int64Builder).AppendValues([]int64{10, 20}, nil)
				arr := b.NewArray()
				return arrow.Field{Name: "p", Type: arr.DataType(), Nullable: true}, arr
			},
		},
		{
			name: "FixedSizeList",
			build: func(mem memory.Allocator) (arrow.Field, arrow.Array) {
				b := array.NewFixedSizeListBuilder(mem, 2, arrow.PrimitiveTypes.Int64)
				defer b.Release()
				b.Append(true)
				b.ValueBuilder().(*array.Int64Builder).AppendValues([]int64{10, 20}, nil)
				arr := b.NewArray()
				return arrow.Field{Name: "p", Type: arr.DataType(), Nullable: true}, arr
			},
		},
		{
			name: "ListView",
			build: func(mem memory.Allocator) (arrow.Field, arrow.Array) {
				b := array.NewListViewBuilder(mem, arrow.PrimitiveTypes.Int64)
				defer b.Release()
				b.AppendWithSize(true, 2)
				b.ValueBuilder().(*array.Int64Builder).AppendValues([]int64{10, 20}, nil)
				arr := b.NewArray()
				return arrow.Field{Name: "p", Type: arr.DataType(), Nullable: true}, arr
			},
		},
		{
			name: "LargeListView",
			build: func(mem memory.Allocator) (arrow.Field, arrow.Array) {
				b := array.NewLargeListViewBuilder(mem, arrow.PrimitiveTypes.Int64)
				defer b.Release()
				b.AppendWithSize(true, 2)
				b.ValueBuilder().(*array.Int64Builder).AppendValues([]int64{10, 20}, nil)
				arr := b.NewArray()
				return arrow.Field{Name: "p", Type: arr.DataType(), Nullable: true}, arr
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			field, arr := tc.build(mem)
			defer arr.Release()

			param, err := arrowValueToQueryParameterValue(field, arr, 0)
			require.NoError(t, err)

			qpv, ok := param.Value.(*bigquery.QueryParameterValue)
			require.True(t, ok)
			assert.Equal(t, "ARRAY", qpv.Type.TypeKind)
			require.NotNil(t, qpv.Type.ArrayElementType)
			assert.Equal(t, "INT64", qpv.Type.ArrayElementType.TypeKind)
			require.Len(t, qpv.ArrayValue, 2)
			assert.Equal(t, "10", qpv.ArrayValue[0].Value.(*bigquery.QueryParameterValue).Value)
			assert.Equal(t, "20", qpv.ArrayValue[1].Value.(*bigquery.QueryParameterValue).Value)
		})
	}
}

func TestArrowValueToQueryParameterValueEmptyListSerialization(t *testing.T) {
	tests := []struct {
		name  string
		build func(mem memory.Allocator) (arrow.Field, arrow.Array)
	}{
		{
			name: "List",
			build: func(mem memory.Allocator) (arrow.Field, arrow.Array) {
				b := array.NewListBuilder(mem, arrow.PrimitiveTypes.Int64)
				defer b.Release()
				b.AppendEmptyValue()
				arr := b.NewArray()
				return arrow.Field{Name: "p", Type: arr.DataType(), Nullable: true}, arr
			},
		},
		{
			name: "LargeList",
			build: func(mem memory.Allocator) (arrow.Field, arrow.Array) {
				b := array.NewLargeListBuilder(mem, arrow.PrimitiveTypes.Int64)
				defer b.Release()
				b.AppendEmptyValue()
				arr := b.NewArray()
				return arrow.Field{Name: "p", Type: arr.DataType(), Nullable: true}, arr
			},
		},
		{
			name: "FixedSizeListZero",
			build: func(mem memory.Allocator) (arrow.Field, arrow.Array) {
				b := array.NewFixedSizeListBuilder(mem, 0, arrow.PrimitiveTypes.Int64)
				defer b.Release()
				b.Append(true)
				arr := b.NewArray()
				return arrow.Field{Name: "p", Type: arr.DataType(), Nullable: true}, arr
			},
		},
		{
			name: "ListView",
			build: func(mem memory.Allocator) (arrow.Field, arrow.Array) {
				b := array.NewListViewBuilder(mem, arrow.PrimitiveTypes.Int64)
				defer b.Release()
				b.AppendEmptyValue()
				arr := b.NewArray()
				return arrow.Field{Name: "p", Type: arr.DataType(), Nullable: true}, arr
			},
		},
		{
			name: "LargeListView",
			build: func(mem memory.Allocator) (arrow.Field, arrow.Array) {
				b := array.NewLargeListViewBuilder(mem, arrow.PrimitiveTypes.Int64)
				defer b.Release()
				b.AppendEmptyValue()
				arr := b.NewArray()
				return arrow.Field{Name: "p", Type: arr.DataType(), Nullable: true}, arr
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			field, arr := tc.build(mem)
			defer arr.Release()

			param, err := arrowValueToQueryParameterValue(field, arr, 0)
			require.NoError(t, err)

			var gotJob bq.Job
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				require.NoError(t, json.NewDecoder(r.Body).Decode(&gotJob))
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"jobReference":{"projectId":"test-project","location":"US","jobId":"job-1"},"status":{"state":"DONE"}}`))
			}))
			defer srv.Close()

			client, err := bigquery.NewClient(
				context.Background(),
				"test-project",
				option.WithEndpoint(srv.URL+"/bigquery/v2/"),
				option.WithHTTPClient(srv.Client()),
				option.WithoutAuthentication(),
			)
			require.NoError(t, err)
			defer func() { require.NoError(t, client.Close()) }()

			q := client.Query("SELECT ?")
			q.Parameters = []bigquery.QueryParameter{param}
			_, err = q.Run(context.Background())
			require.NoError(t, err)

			require.NotNil(t, gotJob.Configuration)
			require.NotNil(t, gotJob.Configuration.Query)
			require.Len(t, gotJob.Configuration.Query.QueryParameters, 1)
			gotParam := gotJob.Configuration.Query.QueryParameters[0]
			require.NotNil(t, gotParam.ParameterType)
			assert.Equal(t, "ARRAY", gotParam.ParameterType.Type)
			require.NotNil(t, gotParam.ParameterType.ArrayType)
			assert.Equal(t, "INT64", gotParam.ParameterType.ArrayType.Type)
			require.NotNil(t, gotParam.ParameterValue)
			assert.Empty(t, gotParam.ParameterValue.ArrayValues)
			assert.Empty(t, gotParam.ParameterValue.Value)
		})
	}
}

func TestArrowValueToQueryParameterValueInvalidListOffsets(t *testing.T) {
	newInt64Child := func(mem memory.Allocator) arrow.Array {
		vb := array.NewInt64Builder(mem)
		defer vb.Release()
		vb.AppendValues([]int64{10, 20}, nil)
		return vb.NewArray()
	}

	for _, tc := range []struct {
		name    string
		offsets []int32
		sizes   []int32
	}{
		{name: "NonMonotonicListOffsets", offsets: []int32{2, 0}},
		{name: "OutOfBoundsListOffsets", offsets: []int32{0, 10}},
		{name: "NegativeListViewSize", offsets: []int32{0}, sizes: []int32{-1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			child := newInt64Child(mem)
			defer child.Release()

			offsetsBuf := memory.NewResizableBuffer(mem)
			defer offsetsBuf.Release()
			offsetsBuf.Resize(len(tc.offsets) * arrow.Int32SizeBytes)
			copy(arrow.Int32Traits.CastFromBytes(offsetsBuf.Bytes()), tc.offsets)

			var (
				dt  arrow.DataType
				arr arrow.Array
			)
			if tc.sizes != nil {
				sizesBuf := memory.NewResizableBuffer(mem)
				defer sizesBuf.Release()
				sizesBuf.Resize(len(tc.sizes) * arrow.Int32SizeBytes)
				copy(arrow.Int32Traits.CastFromBytes(sizesBuf.Bytes()), tc.sizes)

				dt = arrow.ListViewOf(arrow.PrimitiveTypes.Int64)
				data := array.NewData(dt, 1, []*memory.Buffer{nil, offsetsBuf, sizesBuf}, []arrow.ArrayData{child.Data()}, 0, 0)
				defer data.Release()
				arr = array.NewListViewData(data)
			} else {
				dt = arrow.ListOf(arrow.PrimitiveTypes.Int64)
				data := array.NewData(dt, 1, []*memory.Buffer{nil, offsetsBuf}, []arrow.ArrayData{child.Data()}, 0, 0)
				defer data.Release()
				arr = array.NewListData(data)
			}
			defer arr.Release()

			_, err := arrowValueToQueryParameterValue(arrow.Field{Name: "p", Type: dt}, arr, 0)
			requireStatus(t, err, adbc.StatusInvalidArgument)
		})
	}
}

func TestArrowValueToQueryParameterValueInvalidTimestampTimezone(t *testing.T) {
	for _, isNull := range []bool{false, true} {
		name := "NonNull"
		if isNull {
			name = "Null"
		}
		t.Run(name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			tsType := &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "Invalid/Zone"}
			b := array.NewTimestampBuilder(mem, tsType)
			defer b.Release()
			if isNull {
				b.AppendNull()
			} else {
				b.Append(1_000_000)
			}

			arr := b.NewArray()
			defer arr.Release()

			_, err := arrowValueToQueryParameterValue(arrow.Field{Name: "ts", Type: tsType, Nullable: true}, arr, 0)
			requireStatus(t, err, adbc.StatusInvalidArgument)
		})
	}
}

func TestPositiveIntOptionValidation(t *testing.T) {
	ctx := context.Background()
	cnxn := &connectionImpl{resultRecordBufferSize: 200, prefetchConcurrency: 10}
	stmt := &statement{resultRecordBufferSize: 200, prefetchConcurrency: 10}

	for _, bad := range []int64{-1, 0, maxQueryResultBufferSize + 1} {
		requireStatus(t, cnxn.SetOptionInt(ctx, OptionQueryResultBufferSize, bad), adbc.StatusInvalidArgument)
		requireStatus(t, stmt.SetOptionInt(ctx, OptionQueryResultBufferSize, bad), adbc.StatusInvalidArgument)
	}
	for _, bad := range []int64{-1, 0} {
		requireStatus(t, cnxn.SetOptionInt(ctx, OptionQueryPrefetchConcurrency, bad), adbc.StatusInvalidArgument)
		requireStatus(t, stmt.SetOptionInt(ctx, OptionQueryPrefetchConcurrency, bad), adbc.StatusInvalidArgument)
	}
	require.Equal(t, 200, cnxn.resultRecordBufferSize)
	require.Equal(t, 10, stmt.prefetchConcurrency)

	require.NoError(t, cnxn.SetOptionInt(ctx, OptionQueryResultBufferSize, maxQueryResultBufferSize))
	require.NoError(t, stmt.SetOptionInt(ctx, OptionQueryPrefetchConcurrency, 1))

	_, err := newStreamingReader(ctx, arrow.NewSchema(nil, nil), 0, func(context.Context, chan<- arrow.RecordBatch) error { return nil })
	requireStatus(t, err, adbc.StatusInvalidArgument)
}

func TestStreamingReaderBackpressureErrorAndRelease(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer alloc.AssertSize(t, 0)
	schema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Int64}}, nil)

	newSource := func(n int) array.RecordReader {
		batches := make([]arrow.RecordBatch, n)
		for i := range n {
			b := array.NewRecordBuilder(alloc, schema)
			b.Field(0).(*array.Int64Builder).Append(int64(i))
			batches[i] = b.NewRecordBatch()
			b.Release()
		}
		src, err := array.NewRecordReader(schema, batches)
		require.NoError(t, err)
		for _, rec := range batches {
			rec.Release()
		}
		return src
	}

	// Exceeding buffer size (5 batches > buffer 1) must stream without deadlock.
	rdr, err := newStreamingReader(context.Background(), schema, 1, func(ctx context.Context, ch chan<- arrow.RecordBatch) error {
		return pumpRecordBatches(ctx, newSource(5), ch)
	})
	require.NoError(t, err)
	count := 0
	for rdr.Next() {
		count++
	}
	require.Equal(t, 5, count)
	require.NoError(t, rdr.Err())
	rdr.Release()

	// Mid-stream error propagates without send-on-closed-channel panic or leak.
	errBoom := errors.New("boom")
	rdr, err = newStreamingReader(context.Background(), schema, 1, func(ctx context.Context, ch chan<- arrow.RecordBatch) error {
		if err := pumpRecordBatches(ctx, newSource(3), ch); err != nil {
			return err
		}
		return errBoom
	})
	require.NoError(t, err)
	for rdr.Next() {
	}
	require.ErrorIs(t, rdr.Err(), errBoom)
	rdr.Release()

	// Early Release() while producer is blocked drains buffered batches with 0 leaks.
	rdr, err = newStreamingReader(context.Background(), schema, 1, func(ctx context.Context, ch chan<- arrow.RecordBatch) error {
		return pumpRecordBatches(ctx, newSource(10), ch)
	})
	require.NoError(t, err)
	require.True(t, rdr.Next())
	rdr.Release()
}
