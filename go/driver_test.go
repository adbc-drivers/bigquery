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

package bigquery_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
	driver "github.com/adbc-drivers/bigquery/go"
	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/adbc-drivers/driverbase-go/testutil"
	"github.com/adbc-drivers/driverbase-go/validation"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/decimal256"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/api/iterator"
)

type BigQueryQuirks struct {
	ctx    context.Context
	mem    *memory.CheckedAllocator
	client *bigquery.Client
	// catalogName is the same as projectID
	catalogName string
	// schemaName is the same as datasetID
	schemaName string
}

func (q *BigQueryQuirks) CreateSampleTable(tableName string, r arrow.RecordBatch) (err error) {
	var buf bytes.Buffer

	w, err := pqarrow.NewFileWriter(
		r.Schema(),
		&buf,
		parquet.NewWriterProperties(parquet.WithAllocator(q.mem)),
		pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(q.mem)),
	)
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, w.Close())
	}()

	if err = w.Write(r); err != nil {
		return err
	}

	if err = w.Close(); err != nil {
		return err
	}

	src := bigquery.NewReaderSource(&buf)
	src.SourceFormat = bigquery.Parquet

	loader := q.client.Dataset(q.schemaName).Table(tableName).LoaderFrom(src)
	job, err := loader.Run(q.ctx)
	if err != nil {
		return err
	}

	status, err := job.Wait(q.ctx)
	return errors.Join(err, status.Err())
}

func (q *BigQueryQuirks) SetupDriver(t *testing.T) driverbase.DriverWithContext {
	q.mem = memory.NewCheckedAllocator(memory.DefaultAllocator)
	return driver.NewDriver(q.mem)
}

func (q *BigQueryQuirks) TearDownDriver(t *testing.T, _ driverbase.DriverWithContext) {
	q.mem.AssertSize(t, 0)
}

func (q *BigQueryQuirks) DatabaseOptions() map[string]string {
	return map[string]string{
		driver.OptionProjectID: q.catalogName,
		driver.OptionDatasetID: q.schemaName,
	}
}

func getSqlTypeFromArrowField(f arrow.Field) string {
	switch f.Type.ID() {
	case arrow.BOOL:
		return "BOOLEAN"
	case arrow.UINT8, arrow.INT8, arrow.UINT16, arrow.INT16, arrow.UINT32, arrow.INT32, arrow.UINT64, arrow.INT64:
		return "INT64"
	case arrow.FLOAT32, arrow.FLOAT64:
		return "FLOAT64"
	case arrow.STRING:
		return "STRING"
	case arrow.BINARY, arrow.FIXED_SIZE_BINARY:
		return "BYTES"
	case arrow.DATE32, arrow.DATE64:
		return "DATE"
	case arrow.TIMESTAMP:
		if f.Type.(*arrow.TimestampType).TimeZone == "" {
			return "DATETIME"
		}
		return "TIMESTAMP"
	case arrow.TIME32, arrow.TIME64:
		return "TIME"
	case arrow.INTERVAL_MONTHS:
		return "INTERVAL_MONTHS"
	case arrow.DECIMAL128:
		return "NUMERIC"
	case arrow.DECIMAL256:
		return "BIGNUMERIC"
	case arrow.LIST:
		elem := getSqlTypeFromArrowField(f.Type.(*arrow.ListType).ElemField())
		return "ARRAY<" + elem + ">"
	case arrow.STRUCT:
		fields := f.Type.(*arrow.StructType).Fields()
		childTypes := make([]string, len(fields))
		for i, field := range fields {
			childTypes[i] = fmt.Sprintf("%s %s", field.Name, getSqlTypeFromArrowField(field))
		}
		return fmt.Sprintf("STRUCT<%s>", strings.Join(childTypes, ","))
	default:
		return ""
	}
}

func (q *BigQueryQuirks) quoteTblName(name string) string {
	return fmt.Sprintf("`%s.%s`", q.schemaName, strings.ReplaceAll(name, "\"", "\"\""))
}

func (q *BigQueryQuirks) CreateSampleTableWithRecords(tableName string, r arrow.RecordBatch) (err error) {
	var b strings.Builder
	b.WriteString("CREATE OR REPLACE TABLE ")
	b.WriteString(q.quoteTblName(tableName))
	b.WriteString(" (")

	for i := range r.NumCols() {
		if i != 0 {
			b.WriteString(", ")
		}
		f := r.Schema().Field(int(i))
		b.WriteString(f.Name)
		b.WriteByte(' ')
		b.WriteString(getSqlTypeFromArrowField(f))
	}
	b.WriteString(")")

	ctx := context.Background()
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	tmpDriver := driver.NewDriver(mem)
	db, dbErr := tmpDriver.NewDatabaseWithContext(ctx, q.DatabaseOptions())
	if dbErr != nil {
		return dbErr
	}
	defer func() { err = errors.Join(err, db.Close(ctx)) }()

	cnxn, cnxnErr := db.Open(ctx)
	if cnxnErr != nil {
		return cnxnErr
	}
	defer func() { err = errors.Join(err, cnxn.Close(ctx)) }()

	stmt, stmtErr := cnxn.NewStatement(ctx)
	if stmtErr != nil {
		return stmtErr
	}
	defer func() { err = errors.Join(err, stmt.Close(ctx)) }()

	if err = stmt.SetOption(ctx, driver.OptionQueryUseLegacySQL, "false"); err != nil {
		return err
	}

	creationQuery := b.String()
	if err = stmt.SetSqlQuery(ctx, creationQuery); err != nil {
		return err
	}
	if _, err = stmt.ExecuteUpdate(ctx); err != nil {
		return err
	}

	insertQuery := "INSERT INTO " + q.quoteTblName(tableName) + " VALUES ("
	bindings := strings.Repeat("?,", int(r.NumCols()))
	insertQuery += bindings[:len(bindings)-1] + ")"
	if err = stmt.Bind(ctx, r); err != nil {
		return err
	}
	if err = stmt.SetSqlQuery(ctx, insertQuery); err != nil {
		return err
	}
	rdr, _, err := stmt.ExecuteQuery(ctx)
	if err != nil {
		return err
	}

	rdr.Release()
	return nil
}

func (q *BigQueryQuirks) CreateSampleTableWithStreams(tableName string, rdr array.RecordReader) (err error) {
	var b strings.Builder
	b.WriteString("CREATE OR REPLACE TABLE ")
	b.WriteString(q.quoteTblName(tableName))
	b.WriteString(" (")

	for i := range rdr.Schema().NumFields() {
		if i != 0 {
			b.WriteString(", ")
		}
		f := rdr.Schema().Field(i)
		b.WriteString(f.Name)
		b.WriteByte(' ')
		b.WriteString(getSqlTypeFromArrowField(f))
	}
	b.WriteString(")")

	ctx := context.Background()
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	tmpDriver := driver.NewDriver(mem)
	db, dbErr := tmpDriver.NewDatabaseWithContext(ctx, q.DatabaseOptions())
	if dbErr != nil {
		return dbErr
	}
	defer func() { err = errors.Join(err, db.Close(ctx)) }()

	cnxn, cnxnErr := db.Open(ctx)
	if cnxnErr != nil {
		return cnxnErr
	}
	defer func() { err = errors.Join(err, cnxn.Close(ctx)) }()

	stmt, stmtErr := cnxn.NewStatement(ctx)
	if stmtErr != nil {
		return stmtErr
	}
	defer func() { err = errors.Join(err, stmt.Close(ctx)) }()

	if err = stmt.SetOption(ctx, driver.OptionQueryUseLegacySQL, "false"); err != nil {
		return err
	}

	creationQuery := b.String()
	if err = stmt.SetSqlQuery(ctx, creationQuery); err != nil {
		return err
	}
	if _, err = stmt.ExecuteUpdate(ctx); err != nil {
		return err
	}

	insertQuery := "INSERT INTO " + q.quoteTblName(tableName) + " VALUES ("
	bindings := strings.Repeat("?,", rdr.Schema().NumFields())
	insertQuery += bindings[:len(bindings)-1] + ")"
	if err = stmt.BindStream(ctx, rdr); err != nil {
		return err
	}
	if err = stmt.SetSqlQuery(ctx, insertQuery); err != nil {
		return err
	}
	res, _, err := stmt.ExecuteQuery(ctx)
	if err != nil {
		return err
	}

	res.Release()
	return nil
}

func (q *BigQueryQuirks) DropTable(cnxn adbc.ConnectionWithContext, tblname string) (err error) {
	ctx := context.Background()
	stmt, stmtErr := cnxn.NewStatement(ctx)
	if stmtErr != nil {
		return stmtErr
	}
	defer func() { err = errors.Join(err, stmt.Close(ctx)) }()

	if err = stmt.SetSqlQuery(ctx, `DROP TABLE IF EXISTS `+q.quoteTblName(tblname)); err != nil {
		return err
	}

	_, err = stmt.ExecuteUpdate(ctx)
	return err
}

func (q *BigQueryQuirks) Alloc() memory.Allocator                     { return q.mem }
func (q *BigQueryQuirks) BindParameter(_ int) string                  { return "?" }
func (q *BigQueryQuirks) SupportsBulkIngest(string) bool              { return false }
func (q *BigQueryQuirks) SupportsConcurrentStatements() bool          { return false }
func (q *BigQueryQuirks) SupportsCurrentCatalogSchema() bool          { return true }
func (q *BigQueryQuirks) SupportsExecuteSchema() bool                 { return false }
func (q *BigQueryQuirks) SupportsGetSetOptions() bool                 { return true }
func (q *BigQueryQuirks) SupportsGetTableSchema() bool                { return true }
func (q *BigQueryQuirks) SupportsPartitionedData() bool               { return true }
func (q *BigQueryQuirks) SupportsStatistics() bool                    { return true }
func (q *BigQueryQuirks) SupportsTransactions() bool                  { return false }
func (q *BigQueryQuirks) SupportsGetParameterSchema() bool            { return false }
func (q *BigQueryQuirks) SupportsDynamicParameterBinding() bool       { return false }
func (q *BigQueryQuirks) SupportsErrorIngestIncompatibleSchema() bool { return false }
func (q *BigQueryQuirks) Catalog() string                             { return q.catalogName }
func (q *BigQueryQuirks) DBSchema() string                            { return q.schemaName }
func (q *BigQueryQuirks) GetMetadata(code adbc.InfoCode) any {
	switch code {
	case adbc.InfoDriverName:
		return "ADBC Driver Foundry Driver for BigQuery"
	// runtime/debug.ReadBuildInfo doesn't currently work for tests
	// github.com/golang/go/issues/33976
	case adbc.InfoDriverVersion:
		return "(unknown or development build)"
	case adbc.InfoDriverArrowVersion:
		return "v18.9.0"
	case adbc.InfoVendorVersion:
		return "cloud.google.com/go/bigquery v1.86.4"
	case adbc.InfoVendorArrowVersion:
		return "(unknown or development build)"
	case adbc.InfoDriverADBCVersion:
		return adbc.AdbcVersion1_1_0
	case adbc.InfoCode(flightsql.SqlInfoCatalogTerm):
		return "Project"
	case adbc.InfoCode(flightsql.SqlInfoSchemaTerm):
		return "Dataset"
	case adbc.InfoVendorName:
		return "BigQuery"
	}

	return nil
}

func (q *BigQueryQuirks) SampleTableSchemaMetadata(tblName string, dt arrow.DataType) arrow.Metadata {
	metadata := map[string]string{
		"DefaultValueExpression": "",
		"Description":            "",
		"Repeated":               "false",
		"Required":               "false",
	}

	switch dt.ID() {
	case arrow.STRING:
		metadata["Collation"] = ""
		metadata["MaxLength"] = "0"
		metadata["Type"] = "STRING"
		metadata["BIGQUERY:type"] = "STRING"
	case arrow.INT64:
		metadata["Type"] = "INTEGER"
		metadata["BIGQUERY:type"] = "INTEGER"
	}

	return arrow.MetadataFrom(metadata)
}

func createTempSchema(t *testing.T, ctx context.Context, client *bigquery.Client) string {
	t.Helper()
	schemaName := strings.ToUpper("ADBC_TESTING_" + strings.ReplaceAll(uuid.New().String(), "-", "_"))
	dataset := client.Dataset(schemaName)
	if err := dataset.Create(ctx, nil); err != nil {
		t.Fatalf("failed to create temp schema %s: %v", schemaName, err)
	}

	fmt.Printf("Created temp schema %s\n", schemaName)
	return schemaName
}

func dropTempSchema(t *testing.T, ctx context.Context, client *bigquery.Client, schemaName string) {
	t.Helper()
	if err := client.Dataset(schemaName).DeleteWithContents(ctx); err != nil {
		t.Fatalf("failed to drop temp schema %s: %v", schemaName, err)
	}
	fmt.Printf("Dropped temp schema %s\n", schemaName)
}

func samplePrimitiveTypeFields() []arrow.Field {
	return []arrow.Field{
		{
			Name: "col_int64", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
		{
			Name: "col_float64", Type: arrow.PrimitiveTypes.Float64,
			Nullable: true,
		},
		{
			Name: "col_string", Type: arrow.BinaryTypes.String,
			Nullable: true,
		},
		{
			Name: "col_binary", Type: arrow.BinaryTypes.Binary,
			Nullable: true,
		},
		{
			Name: "col_boolean", Type: arrow.FixedWidthTypes.Boolean,
			Nullable: true,
		},
		{
			Name: "col_date32", Type: arrow.FixedWidthTypes.Date32,
			Nullable: true,
		},
		{
			Name: "col_time64ns", Type: arrow.FixedWidthTypes.Time64ns,
			Nullable: true,
		},
		{
			Name: "col_time64us", Type: arrow.FixedWidthTypes.Time64us,
			Nullable: true,
		},
		{
			Name: "col_time32ms", Type: arrow.FixedWidthTypes.Time32ms,
			Nullable: true,
		},
		{
			Name: "col_time32s", Type: arrow.FixedWidthTypes.Time32s,
			Nullable: true,
		},
		{
			Name: "col_timestamp_ns", Type: arrow.FixedWidthTypes.Timestamp_ns,
			Nullable: true,
		},
		{
			Name: "col_timestamp_us", Type: arrow.FixedWidthTypes.Timestamp_us,
			Nullable: true,
		},
		{
			Name: "col_timestamp_s", Type: arrow.FixedWidthTypes.Timestamp_s,
			Nullable: true,
		},
	}
}

func samplePrimitiveTypeSchema() (*arrow.Schema, *arrow.Schema) {
	primitiveFields := samplePrimitiveTypeFields()
	input := arrow.NewSchema(primitiveFields, nil)
	// BigQuery only has time64[us], timestamp[us, tz=UTC] type
	primitiveFields[6].Type = arrow.FixedWidthTypes.Time64us
	primitiveFields[7].Type = arrow.FixedWidthTypes.Time64us
	primitiveFields[8].Type = arrow.FixedWidthTypes.Time64us
	primitiveFields[9].Type = arrow.FixedWidthTypes.Time64us
	primitiveFields[10].Type = arrow.FixedWidthTypes.Timestamp_us
	primitiveFields[11].Type = arrow.FixedWidthTypes.Timestamp_us
	primitiveFields[12].Type = arrow.FixedWidthTypes.Timestamp_us
	expected := arrow.NewSchema(primitiveFields, nil)
	return input, expected
}

func buildSamplePrimitiveTypeRecord(mem memory.Allocator, schema, bigquery *arrow.Schema) (arrow.RecordBatch, arrow.RecordBatch) {
	bldr := array.NewRecordBuilder(mem, schema)
	defer bldr.Release()

	bldr2 := array.NewRecordBuilder(mem, bigquery)
	defer bldr2.Release()

	int64s := []int64{-1, 0, 25}
	float64s := []float64{-1.1, 0, 25.95}
	stringData := []string{"first", "second", "third"}
	bytesData := [][]byte{[]byte("first"), []byte("second"), []byte("third")}
	booleans := []bool{true, false, true}
	date32s := []arrow.Date32{1, 2, 3}
	arrowTime64ns := []arrow.Time64{1000, 2000, 3000}
	arrowTime64us := []arrow.Time64{1, 2, 3}
	arrowTime32s := []arrow.Time32{1, 2, 3}
	arrowTimestampNs := []arrow.Timestamp{1000000000, 2000000000, 3000000000}
	arrowTimestampUs := []arrow.Timestamp{1000000, 2000000, 3000000}
	arrowTimestampS := []arrow.Timestamp{1, 2, 3}

	bldr.Field(0).(*array.Int64Builder).AppendValues(int64s, nil)
	bldr.Field(1).(*array.Float64Builder).AppendValues(float64s, nil)
	bldr.Field(2).(*array.StringBuilder).AppendValues(stringData, nil)
	bldr.Field(3).(*array.BinaryBuilder).AppendValues(bytesData, nil)
	bldr.Field(4).(*array.BooleanBuilder).AppendValues(booleans, nil)
	bldr.Field(5).(*array.Date32Builder).AppendValues(date32s, nil)
	bldr.Field(6).(*array.Time64Builder).AppendValues(arrowTime64ns, nil)
	bldr.Field(7).(*array.Time64Builder).AppendValues(arrowTime64us, nil)
	bldr.Field(8).(*array.Time32Builder).AppendValues(arrowTime32s, nil)
	bldr.Field(9).(*array.Time32Builder).AppendValues(arrowTime32s, nil)
	bldr.Field(10).(*array.TimestampBuilder).AppendValues(arrowTimestampNs, nil)
	bldr.Field(11).(*array.TimestampBuilder).AppendValues(arrowTimestampUs, nil)
	bldr.Field(12).(*array.TimestampBuilder).AppendValues(arrowTimestampS, nil)

	bigQueryTime32msAsTime64us := []arrow.Time64{1000, 2000, 3000}
	bigQueryTime32sAsTime64us := []arrow.Time64{1000000, 2000000, 3000000}
	bigQueryTimestamps := []arrow.Timestamp{1000000, 2000000, 3000000}
	bldr2.Field(0).(*array.Int64Builder).AppendValues(int64s, nil)
	bldr2.Field(1).(*array.Float64Builder).AppendValues(float64s, nil)
	bldr2.Field(2).(*array.StringBuilder).AppendValues(stringData, nil)
	bldr2.Field(3).(*array.BinaryBuilder).AppendValues(bytesData, nil)
	bldr2.Field(4).(*array.BooleanBuilder).AppendValues(booleans, nil)
	bldr2.Field(5).(*array.Date32Builder).AppendValues(date32s, nil)
	// BigQuery only supports microseconds, so nanoseconds come out as microseconds
	bldr2.Field(6).(*array.Time64Builder).AppendValues(arrowTime64us, nil)
	bldr2.Field(7).(*array.Time64Builder).AppendValues(arrowTime64us, nil)
	bldr2.Field(8).(*array.Time64Builder).AppendValues(bigQueryTime32msAsTime64us, nil)
	bldr2.Field(9).(*array.Time64Builder).AppendValues(bigQueryTime32sAsTime64us, nil)
	bldr2.Field(10).(*array.TimestampBuilder).AppendValues(bigQueryTimestamps, nil)
	bldr2.Field(11).(*array.TimestampBuilder).AppendValues(bigQueryTimestamps, nil)
	bldr2.Field(12).(*array.TimestampBuilder).AppendValues(bigQueryTimestamps, nil)

	return bldr.NewRecordBatch(), bldr2.NewRecordBatch()
}

func withQuirks(t *testing.T, fn func(quirks *BigQueryQuirks)) {
	ctx := context.Background()

	// Detect ProjectID from Application Default Credentials
	// See: https://cloud.google.com/docs/authentication/application-default-credentials
	// Can be overridden by setting env var GOOGLE_CLOUD_PROJECT
	client, err := bigquery.NewClient(ctx, bigquery.DetectProjectID)
	if err != nil {
		t.Skipf("failed to detect client config from environment, skip bigquery driver tests: %s", err)
	}

	// avoid multiple runs clashing by operating in a fresh schema and then
	// dropping that schema when we're done.
	q := &BigQueryQuirks{
		ctx:         ctx,
		client:      client,
		catalogName: client.Project(),
		schemaName:  createTempSchema(t, ctx, client),
	}

	t.Cleanup(func() {
		dropTempSchema(t, ctx, client, q.schemaName)
	})

	fn(q)
}

type bigQueryConnectionTests struct {
	validation.ConnectionTests
}

// Skip these tests: they're flaky and redundant with the validation suite
func (t *bigQueryConnectionTests) TestMetadataGetObjectsColumns() {
	t.T().SkipNow()
}

func (t *bigQueryConnectionTests) TestMetadataGetObjectsColumnsXdbc() {
	t.T().SkipNow()
}

func TestValidation(t *testing.T) {
	withQuirks(t, func(q *BigQueryQuirks) {
		suite.Run(t, &BigQueryTests{Quirks: q})

		t.Run("Impersonated", func(t *testing.T) {
			suite.Run(t, &BigQueryImpersonatedTests{Quirks: q})
		})

		t.Run("Database", func(t *testing.T) {
			suite.Run(t, &validation.DatabaseTests{Quirks: q})
		})
		t.Run("Connection", func(t *testing.T) {
			suite.Run(t, &bigQueryConnectionTests{validation.ConnectionTests{Quirks: q}})
		})
		t.Run("Statement", func(t *testing.T) {
			suite.Run(t, &validation.StatementTests{Quirks: q})
		})

		t.Run("Errors", func(t *testing.T) {
			suite.Run(t, &ErrorTestSuite{
				BigQueryTestSuite{
					project: q.catalogName,
					dataset: q.schemaName,
				},
			})
		})
	})
}

// ---- Additional Tests --------------------

type BigQueryTests struct {
	suite.Suite

	Quirks *BigQueryQuirks

	ctx    context.Context
	driver driverbase.DriverWithContext
	db     adbc.DatabaseWithContext
	cnxn   adbc.ConnectionWithContext
	stmt   adbc.StatementWithContext
}

func (suite *BigQueryTests) SetupTest() {
	var err error
	suite.ctx = context.Background()
	suite.driver = suite.Quirks.SetupDriver(suite.T())
	suite.db, err = suite.driver.NewDatabaseWithContext(suite.ctx, suite.Quirks.DatabaseOptions())
	suite.NoError(err)
	suite.cnxn, err = suite.db.Open(suite.ctx)
	suite.NoError(err)
	suite.stmt, err = suite.cnxn.NewStatement(suite.ctx)
	suite.NoError(err)
}

func (suite *BigQueryTests) TearDownTest() {
	if suite.stmt != nil {
		suite.NoError(suite.stmt.Close(suite.ctx))
	}
	if suite.cnxn != nil {
		suite.NoError(suite.cnxn.Close(suite.ctx))
	}
	suite.Quirks.TearDownDriver(suite.T(), suite.driver)
	suite.cnxn = nil
	if suite.db != nil {
		suite.NoError(suite.db.Close(suite.ctx))
	}
	suite.db = nil
	suite.driver = nil
}

func (suite *BigQueryTests) TestDropSchema() {
	// Unique schema name
	schema := fmt.Sprintf("%s_x", suite.Quirks.DBSchema())

	// Create unique schema to drop via a query
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, fmt.Sprintf("CREATE SCHEMA %s", schema)))
	rdr, _, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	rdr.Release()

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, fmt.Sprintf("DROP SCHEMA %s CASCADE", schema)))
	rdr, _, err = suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	rdr.Release()

	// We expect an error as the schema should not exist
	suite.Require().Error(suite.Quirks.client.Dataset(schema).DeleteWithContents(suite.Quirks.ctx))
}

func (suite *BigQueryTests) TestCreateView() {
	// Create unique schema to drop via a query
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "CREATE TABLE IF NOT EXISTS a (id int)"))
	rdr, _, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	rdr.Release()

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "CREATE VIEW IF NOT EXISTS a_view AS SELECT * FROM a"))
	rdr, _, err = suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	rdr.Release()
}

func (suite *BigQueryTests) TestNewDatabaseGetSetOptions() {
	key1, val1 := driver.OptionProjectID, "val1"
	key2, val2 := driver.OptionDatasetID, "val2"
	key3, val3 := driver.OptionCustomUserAgent, "MyCustomToken/1.2.3"

	db, err := suite.driver.NewDatabaseWithContext(suite.ctx, map[string]string{
		key1: val1,
		key2: val2,
		key3: val3,
	})
	suite.NoError(err)
	suite.NotNil(db)
	defer testutil.CheckedCloseWithContext(suite.T(), db, suite.ctx)

	getSetDB, ok := db.(adbc.GetSetOptionsWithContext)
	suite.True(ok)

	optVal1, err := getSetDB.GetOption(suite.ctx, key1)
	suite.NoError(err)
	suite.Equal(optVal1, val1)
	optVal2, err := getSetDB.GetOption(suite.ctx, key2)
	suite.NoError(err)
	suite.Equal(optVal2, val2)

	optVal3, err := getSetDB.GetOption(suite.ctx, key3)
	suite.NoError(err)
	suite.Equal(val3, optVal3)
}

func (suite *BigQueryTests) TestEmptyResultSet() {
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "SELECT * FROM UNNEST([])"))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	recv := int64(0)
	for rdr.Next() {
		recv += rdr.RecordBatch().NumRows()
	}

	// verify that we got the expected number of rows if we sum up
	// all the rows from each record in the stream.
	suite.Equal(n, recv)
	suite.Equal(recv, int64(0))
}

func (suite *BigQueryTests) TestSqlBulkInsertRecords() {
	bulkInsertTableName := "bulk_insertions"
	input, expected := samplePrimitiveTypeSchema()
	rec, expectedRec := buildSamplePrimitiveTypeRecord(suite.Quirks.Alloc(), input, expected)
	defer rec.Release()
	defer expectedRec.Release()

	err := suite.Quirks.CreateSampleTableWithRecords(bulkInsertTableName, rec)
	suite.Require().NoError(err)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, fmt.Sprintf("SELECT * FROM `%s.%s` ORDER BY `col_int64` ASC", suite.Quirks.schemaName, bulkInsertTableName)))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.EqualValues(3, n)
	suite.True(rdr.Next())
	resultBind := rdr.RecordBatch()

	suite.Truef(array.RecordEqual(expectedRec, resultBind), "expected: %s\ngot: %s", expectedRec, resultBind)
	suite.False(rdr.Next())

	suite.Require().NoError(rdr.Err())
}

func (suite *BigQueryTests) TestSqlBulkInsertStreams() {
	bulkInsertTableName := "bulk_insertions_stream"
	input, expected := samplePrimitiveTypeSchema()
	rec, expectedRec := buildSamplePrimitiveTypeRecord(suite.Quirks.Alloc(), input, expected)
	defer rec.Release()
	defer expectedRec.Release()

	stream, err := array.NewRecordReader(input, []arrow.RecordBatch{rec})
	suite.Require().NoError(err)
	defer stream.Release()

	err = suite.Quirks.CreateSampleTableWithStreams(bulkInsertTableName, stream)
	suite.Require().NoError(err)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, fmt.Sprintf("SELECT * FROM `%s.%s` ORDER BY `col_int64` ASC", suite.Quirks.schemaName, bulkInsertTableName)))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.EqualValues(3, n)
	suite.True(rdr.Next())
	resultBindStream := rdr.RecordBatch()

	suite.Truef(array.RecordEqual(expectedRec, resultBindStream), "expected: %s\ngot: %s", expectedRec, resultBindStream)
	suite.False(rdr.Next())

	suite.Require().NoError(rdr.Err())
}

func (suite *BigQueryTests) TestBulkInsertWrite() {
	table := "bulk_insert_write"
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "ints", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "strs", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	rec := testutil.RecordFromJSON(suite.T(), suite.Quirks.Alloc(), schema, `[
{"ints": 1, "strs": "one"},
{"ints": 2, "strs": "two"},
{"ints": 3, "strs": "three"}
]`)
	defer rec.Release()

	rec2 := testutil.RecordFromJSON(suite.T(), suite.Quirks.Alloc(), schema, `[
{"ints": 4, "strs": "four"},
{"ints": 5, "strs": "five"},
{"ints": 6, "strs": "six"}
]`)
	defer rec2.Release()

	stream, err := array.NewRecordReader(schema, []arrow.RecordBatch{rec, rec2})
	suite.Require().NoError(err)
	defer stream.Release()

	suite.Require().NoError(suite.stmt.BindStream(suite.ctx, stream))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, adbc.OptionKeyIngestTargetTable, table))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, adbc.OptionValueIngestTargetDBSchema, suite.Quirks.DBSchema()))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, adbc.OptionKeyIngestMode, adbc.OptionValueIngestModeReplace))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, driver.OptionBulkIngestMethod, driver.OptionValueBulkIngestMethodStorageWrite))
	_, err = suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)

	ctx := context.Background()
	suite.Require().NoError(suite.stmt.SetSqlQuery(ctx, fmt.Sprintf("SELECT strs FROM `%s.%s` ORDER BY `ints` ASC", suite.Quirks.schemaName, table)))
	rdr, _, err := suite.stmt.ExecuteQuery(ctx)
	suite.Require().NoError(err)
	suite.Require().NotNil(rdr)
	defer rdr.Release()
	var results []string
	for rdr.Next() {
		batch := rdr.RecordBatch()
		strs := batch.Column(0).(*array.String)
		for i := range batch.NumRows() {
			results = append(results, strs.Value(int(i)))
		}
	}
	suite.Require().NoError(rdr.Err())
	suite.Equal([]string{"one", "two", "three", "four", "five", "six"}, results)
}

func (suite *BigQueryTests) TestBulkIngestTargetCatalog() {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	}, nil)

	queryIDs := func(table string) []int64 {
		suite.T().Helper()
		suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, fmt.Sprintf("SELECT id FROM `%s.%s` ORDER BY id ASC", suite.Quirks.schemaName, table)))
		rdr, _, err := suite.stmt.ExecuteQuery(suite.ctx)
		suite.Require().NoError(err)
		defer rdr.Release()

		var ids []int64
		for rdr.Next() {
			batch := rdr.RecordBatch()
			col := batch.Column(0).(*array.Int64)
			for i := range int(batch.NumRows()) {
				ids = append(ids, col.Value(i))
			}
		}
		suite.Require().NoError(rdr.Err())
		return ids
	}

	nonexistentProject := fmt.Sprintf("adbc-nonexistent-%s", uuid.New().String()[:8])

	for _, method := range []string{driver.OptionValueBulkIngestMethodLoad, driver.OptionValueBulkIngestMethodStorageWrite} {
		suite.Run(method, func() {
			// Seed a table in the initial project so replace-mode attempts against
			// another catalog prove the initial project's table is not dropped or overwritten.
			seedTable := "bulk_ingest_catalog_seed_" + method
			seedRec := testutil.RecordFromJSON(suite.T(), suite.Quirks.Alloc(), schema, `[{"id": 1}]`)
			defer seedRec.Release()
			suite.Require().NoError(suite.Quirks.CreateSampleTable(seedTable, seedRec))

			suite.Run("SetCurrentCatalog targets switched project", func() {
				cnxn, err := suite.db.Open(suite.ctx)
				suite.Require().NoError(err)
				defer testutil.CheckedCloseWithContext(suite.T(), cnxn, suite.ctx)

				suite.Require().NoError(cnxn.(adbc.GetSetOptionsWithContext).SetOption(suite.ctx, adbc.OptionKeyCurrentCatalog, nonexistentProject))

				stmt, err := cnxn.NewStatement(suite.ctx)
				suite.Require().NoError(err)
				defer testutil.CheckedCloseWithContext(suite.T(), stmt, suite.ctx)

				rec := testutil.RecordFromJSON(suite.T(), suite.Quirks.Alloc(), schema, `[{"id": 99}]`)
				defer rec.Release()
				suite.Require().NoError(stmt.Bind(suite.ctx, rec))
				suite.Require().NoError(stmt.SetOption(suite.ctx, driver.OptionBulkIngestMethod, method))
				suite.Require().NoError(stmt.SetOption(suite.ctx, adbc.OptionKeyIngestTargetTable, seedTable))
				suite.Require().NoError(stmt.SetOption(suite.ctx, adbc.OptionKeyIngestMode, adbc.OptionValueIngestModeReplace))

				_, err = stmt.ExecuteUpdate(suite.ctx)
				suite.Require().ErrorContains(err, "create table")
				suite.Equal([]int64{1}, queryIDs(seedTable))
			})

			suite.Run("statement default_project_id targets overridden project", func() {
				stmt, err := suite.cnxn.NewStatement(suite.ctx)
				suite.Require().NoError(err)
				defer testutil.CheckedCloseWithContext(suite.T(), stmt, suite.ctx)

				rec := testutil.RecordFromJSON(suite.T(), suite.Quirks.Alloc(), schema, `[{"id": 99}]`)
				defer rec.Release()
				suite.Require().NoError(stmt.Bind(suite.ctx, rec))
				suite.Require().NoError(stmt.SetOption(suite.ctx, driver.OptionBulkIngestMethod, method))
				suite.Require().NoError(stmt.SetOption(suite.ctx, driver.OptionQueryDefaultProjectID, nonexistentProject))
				suite.Require().NoError(stmt.SetOption(suite.ctx, adbc.OptionKeyIngestTargetTable, seedTable))
				suite.Require().NoError(stmt.SetOption(suite.ctx, adbc.OptionKeyIngestMode, adbc.OptionValueIngestModeReplace))

				_, err = stmt.ExecuteUpdate(suite.ctx)
				suite.Require().ErrorContains(err, "create table")
				suite.Equal([]int64{1}, queryIDs(seedTable))
			})

			suite.Run("explicit target_catalog overrides SetCurrentCatalog", func() {
				table := "bulk_ingest_catalog_override_" + method
				cnxn, err := suite.db.Open(suite.ctx)
				suite.Require().NoError(err)
				defer testutil.CheckedCloseWithContext(suite.T(), cnxn, suite.ctx)

				suite.Require().NoError(cnxn.(adbc.GetSetOptionsWithContext).SetOption(suite.ctx, adbc.OptionKeyCurrentCatalog, nonexistentProject))

				stmt, err := cnxn.NewStatement(suite.ctx)
				suite.Require().NoError(err)
				defer testutil.CheckedCloseWithContext(suite.T(), stmt, suite.ctx)

				rec := testutil.RecordFromJSON(suite.T(), suite.Quirks.Alloc(), schema, `[{"id": 10}, {"id": 20}]`)
				defer rec.Release()
				suite.Require().NoError(stmt.Bind(suite.ctx, rec))
				suite.Require().NoError(stmt.SetOption(suite.ctx, driver.OptionBulkIngestMethod, method))
				suite.Require().NoError(stmt.SetOption(suite.ctx, adbc.OptionValueIngestTargetCatalog, suite.Quirks.Catalog()))
				suite.Require().NoError(stmt.SetOption(suite.ctx, adbc.OptionValueIngestTargetDBSchema, suite.Quirks.DBSchema()))
				suite.Require().NoError(stmt.SetOption(suite.ctx, adbc.OptionKeyIngestTargetTable, table))
				suite.Require().NoError(stmt.SetOption(suite.ctx, adbc.OptionKeyIngestMode, adbc.OptionValueIngestModeReplace))

				_, err = stmt.ExecuteUpdate(suite.ctx)
				suite.Require().NoError(err)
				suite.Equal([]int64{10, 20}, queryIDs(table))
			})

			suite.Run("cleared default_project_id falls back to client project", func() {
				table := "bulk_ingest_catalog_fallback_" + method
				stmt, err := suite.cnxn.NewStatement(suite.ctx)
				suite.Require().NoError(err)
				defer testutil.CheckedCloseWithContext(suite.T(), stmt, suite.ctx)

				rec := testutil.RecordFromJSON(suite.T(), suite.Quirks.Alloc(), schema, `[{"id": 30}, {"id": 40}]`)
				defer rec.Release()
				suite.Require().NoError(stmt.Bind(suite.ctx, rec))
				suite.Require().NoError(stmt.SetOption(suite.ctx, driver.OptionBulkIngestMethod, method))
				suite.Require().NoError(stmt.SetOption(suite.ctx, driver.OptionQueryDefaultProjectID, ""))
				suite.Require().NoError(stmt.SetOption(suite.ctx, adbc.OptionKeyIngestTargetTable, table))
				suite.Require().NoError(stmt.SetOption(suite.ctx, adbc.OptionKeyIngestMode, adbc.OptionValueIngestModeReplace))

				_, err = stmt.ExecuteUpdate(suite.ctx)
				suite.Require().NoError(err)
				suite.Equal([]int64{30, 40}, queryIDs(table))
			})

			suite.Run("missing dataset returns invalid state", func() {
				opts := maps.Clone(suite.Quirks.DatabaseOptions())
				delete(opts, driver.OptionDatasetID)
				db, err := suite.driver.NewDatabaseWithContext(suite.ctx, opts)
				suite.Require().NoError(err)
				defer testutil.CheckedCloseWithContext(suite.T(), db, suite.ctx)

				cnxn, err := db.Open(suite.ctx)
				suite.Require().NoError(err)
				defer testutil.CheckedCloseWithContext(suite.T(), cnxn, suite.ctx)

				stmt, err := cnxn.NewStatement(suite.ctx)
				suite.Require().NoError(err)
				defer testutil.CheckedCloseWithContext(suite.T(), stmt, suite.ctx)

				rec := testutil.RecordFromJSON(suite.T(), suite.Quirks.Alloc(), schema, `[{"id": 1}]`)
				defer rec.Release()
				suite.Require().NoError(stmt.Bind(suite.ctx, rec))
				suite.Require().NoError(stmt.SetOption(suite.ctx, driver.OptionBulkIngestMethod, method))
				suite.Require().NoError(stmt.SetOption(suite.ctx, adbc.OptionKeyIngestTargetTable, "missing_schema_tbl"))

				_, err = stmt.ExecuteUpdate(suite.ctx)
				var adbcErr adbc.Error
				suite.Require().ErrorAs(err, &adbcErr)
				suite.Equal(adbc.StatusInvalidState, adbcErr.Code)
			})
		})
	}
}

func (suite *BigQueryTests) TestSqlIngestTimestampTypes() {
	tableName := "bulk_ingest_timestamps"
	suite.Require().NoError(suite.Quirks.DropTable(suite.cnxn, tableName))

	sc := arrow.NewSchema([]arrow.Field{
		{
			Name: "col_int64", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
		{
			Name: "col_timestamp_ns", Type: arrow.FixedWidthTypes.Timestamp_ns,
			Nullable: true,
		},
		{
			Name: "col_timestamp_us", Type: arrow.FixedWidthTypes.Timestamp_us,
			Nullable: true,
		},
		{
			Name: "col_timestamp_ms", Type: arrow.FixedWidthTypes.Timestamp_ms,
			Nullable: true,
		},
		{
			Name: "col_timestamp_s", Type: arrow.FixedWidthTypes.Timestamp_s,
			Nullable: true,
		},
		{
			Name: "col_timestamp_s_tz", Type: &arrow.TimestampType{Unit: arrow.Second, TimeZone: "EST"},
			Nullable: true,
		},
		{
			Name: "col_timestamp_s_ntz", Type: &arrow.TimestampType{Unit: arrow.Second},
			Nullable: true,
		},
	}, nil)

	bldr := array.NewRecordBuilder(suite.Quirks.Alloc(), sc)
	defer bldr.Release()

	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)
	bldr.Field(1).(*array.TimestampBuilder).AppendValues([]arrow.Timestamp{1000, 2000, 3000}, nil)
	bldr.Field(2).(*array.TimestampBuilder).AppendValues([]arrow.Timestamp{1, 2, 3}, nil)
	bldr.Field(3).(*array.TimestampBuilder).AppendValues([]arrow.Timestamp{1, 2, 3}, nil)
	bldr.Field(4).(*array.TimestampBuilder).AppendValues([]arrow.Timestamp{1, 2, 3}, nil)
	bldr.Field(5).(*array.TimestampBuilder).AppendValues([]arrow.Timestamp{1, 2, 3}, nil)
	bldr.Field(6).(*array.TimestampBuilder).AppendValues([]arrow.Timestamp{1, 2, 3}, nil)

	rec := bldr.NewRecordBatch()
	defer rec.Release()

	err := suite.Quirks.CreateSampleTableWithRecords(tableName, rec)
	suite.Require().NoError(err)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, fmt.Sprintf("SELECT * FROM `%s.%s` ORDER BY `col_int64` ASC", suite.Quirks.schemaName, tableName)))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.EqualValues(3, n)
	suite.True(rdr.Next())
	result := rdr.RecordBatch()

	expectedSchema := arrow.NewSchema([]arrow.Field{
		{
			Name: "col_int64", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
		{
			Name: "col_timestamp_ns", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"},
			Nullable: true,
		},
		{
			Name: "col_timestamp_us", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"},
			Nullable: true,
		},
		{
			Name: "col_timestamp_ms", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"},
			Nullable: true,
		},
		{
			Name: "col_timestamp_s", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"},
			Nullable: true,
		},
		{
			Name: "col_timestamp_s_tz", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"},
			Nullable: true,
		},
		{
			Name: "col_timestamp_s_ntz", Type: &arrow.TimestampType{Unit: arrow.Microsecond},
			Nullable: true,
			Metadata: arrow.MetadataFrom(map[string]string{
				"ARROW:extension:name": "google:sqlType:datetime",
			}),
		},
	}, nil)

	expectedRecord, _, err := array.RecordFromJSON(suite.Quirks.Alloc(), expectedSchema, bytes.NewReader([]byte(`
	[
		{
			"col_int64": 1,
			"col_timestamp_ns": 1,
			"col_timestamp_us": 1,
			"col_timestamp_ms": 1000,
			"col_timestamp_s": 1000000,
			"col_timestamp_s_tz": 1000000,
			"col_timestamp_s_ntz": 1000000
		},
		{
			"col_int64": 2,
			"col_timestamp_ns": 2,
			"col_timestamp_us": 2,
			"col_timestamp_ms": 2000,
			"col_timestamp_s": 2000000,
			"col_timestamp_s_tz": 2000000,
			"col_timestamp_s_ntz": 2000000
		},
		{
			"col_int64": 3,
			"col_timestamp_ns": 3,
			"col_timestamp_us": 3,
			"col_timestamp_ms": 3000,
			"col_timestamp_s": 3000000,
			"col_timestamp_s_tz": 3000000,
			"col_timestamp_s_ntz": 3000000
		}
	]
	`)))
	suite.Require().NoError(err)
	defer expectedRecord.Release()

	suite.Truef(array.RecordEqual(expectedRecord, result), "expected: %s\ngot: %s", expectedRecord, result)

	suite.False(rdr.Next())
	suite.Require().NoError(rdr.Err())
}

func (suite *BigQueryTests) TestSqlIngestDate64Type() {
	tableName := "bulk_ingest_date64"
	suite.Require().NoError(suite.Quirks.DropTable(suite.cnxn, tableName))

	sc := arrow.NewSchema([]arrow.Field{
		{
			Name: "col_int64", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
		{
			Name: "col_date64", Type: arrow.FixedWidthTypes.Date64,
			Nullable: true,
		},
	}, nil)

	bldr := array.NewRecordBuilder(suite.Quirks.Alloc(), sc)
	defer bldr.Release()

	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)
	bldr.Field(1).(*array.Date64Builder).AppendValues([]arrow.Date64{86400000, 172800000, 259200000}, nil) // 1,2,3 days of milliseconds

	rec := bldr.NewRecordBatch()
	defer rec.Release()

	err := suite.Quirks.CreateSampleTableWithRecords(tableName, rec)
	suite.Require().NoError(err)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, fmt.Sprintf("SELECT * FROM `%s.%s` ORDER BY `col_int64` ASC", suite.Quirks.schemaName, tableName)))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.EqualValues(3, n)
	suite.True(rdr.Next())
	result := rdr.RecordBatch()

	expectedSchema := arrow.NewSchema([]arrow.Field{
		{
			Name: "col_int64", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
		{
			Name: "col_date64", Type: arrow.FixedWidthTypes.Date32,
			Nullable: true,
		},
	}, nil)

	expectedRecord, _, err := array.RecordFromJSON(suite.Quirks.Alloc(), expectedSchema, bytes.NewReader([]byte(`
	[
		{
			"col_int64": 1,
			"col_date64": 1
		},
		{
			"col_int64": 2,
			"col_date64": 2
		},
		{
			"col_int64": 3,
			"col_date64": 3
		}
	]
	`)))
	suite.Require().NoError(err)
	defer expectedRecord.Release()

	suite.Truef(array.RecordEqual(expectedRecord, result), "expected: %s\ngot: %s", expectedRecord, result)

	suite.False(rdr.Next())
	suite.Require().NoError(rdr.Err())
}

func (suite *BigQueryTests) TestSqlIngestDecimal() {
	tableName := "bulk_ingest_decimal"
	suite.Require().NoError(suite.Quirks.DropTable(suite.cnxn, tableName))

	sc := arrow.NewSchema([]arrow.Field{
		{
			Name: "col_int64", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
		{
			Name: "col_float64", Type: arrow.PrimitiveTypes.Float64,
			Nullable: true,
		},
		{
			Name: "col_decimal128_whole", Type: &arrow.Decimal128Type{Precision: 38, Scale: 0},
			Nullable: true,
		},
		{
			Name: "col_decimal128_fractional", Type: &arrow.Decimal128Type{Precision: 38, Scale: 2},
			Nullable: true,
		},
		{
			Name: "col_decimal256_whole", Type: &arrow.Decimal256Type{Precision: 76, Scale: 0},
			Nullable: true,
		},
		{
			Name: "col_decimal256_fractional", Type: &arrow.Decimal256Type{Precision: 76, Scale: 4},
			Nullable: true,
		},
	}, nil)

	bldr := array.NewRecordBuilder(suite.Quirks.Alloc(), sc)
	defer bldr.Release()

	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)
	bldr.Field(1).(*array.Float64Builder).AppendValues([]float64{1.2, 2.34, 3.456}, nil)
	bldr.Field(2).(*array.Decimal128Builder).AppendValues([]decimal128.Num{decimal128.FromI64(123), decimal128.FromI64(456), decimal128.FromI64(789)}, nil)
	num1, err := decimal128.FromString("123", 38, 2)
	suite.Require().NoError(err)
	num2, err := decimal128.FromString("456.7", 38, 2)
	suite.Require().NoError(err)
	num3, err := decimal128.FromString("891.01", 38, 2)
	suite.Require().NoError(err)
	bldr.Field(3).(*array.Decimal128Builder).AppendValues([]decimal128.Num{num1, num2, num3}, nil)

	bldr.Field(4).(*array.Decimal256Builder).AppendValues([]decimal256.Num{decimal256.FromI64(123), decimal256.FromI64(456), decimal256.FromI64(789)}, nil)
	d256num1, err := decimal256.FromString("123", 76, 4)
	suite.Require().NoError(err)
	d256num2, err := decimal256.FromString("456.7", 76, 4)
	suite.Require().NoError(err)
	d256num3, err := decimal256.FromString("891.01", 76, 4)
	suite.Require().NoError(err)
	bldr.Field(5).(*array.Decimal256Builder).AppendValues([]decimal256.Num{d256num1, d256num2, d256num3}, nil)

	rec := bldr.NewRecordBatch()
	defer rec.Release()

	err = suite.Quirks.CreateSampleTableWithRecords(tableName, rec)
	suite.Require().NoError(err)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, fmt.Sprintf("SELECT * FROM `%s.%s` ORDER BY `col_int64` ASC", suite.Quirks.schemaName, tableName)))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.EqualValues(3, n)
	suite.True(rdr.Next())
	result := rdr.RecordBatch()

	expectedSchema := arrow.NewSchema([]arrow.Field{
		{
			Name: "col_int64", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
		{
			Name: "col_float64", Type: arrow.PrimitiveTypes.Float64,
			Nullable: true,
		},
		{
			Name: "col_decimal128_whole", Type: &arrow.Decimal128Type{Precision: 38, Scale: 9},
			Nullable: true,
		},
		{
			Name: "col_decimal128_fractional", Type: &arrow.Decimal128Type{Precision: 38, Scale: 9},
			Nullable: true,
		},
		{
			Name: "col_decimal256_whole", Type: &arrow.Decimal256Type{Precision: 76, Scale: 38},
			Nullable: true,
		},
		{
			Name: "col_decimal256_fractional", Type: &arrow.Decimal256Type{Precision: 76, Scale: 38},
			Nullable: true,
		},
	}, nil)

	bldr2 := array.NewRecordBuilder(suite.Quirks.Alloc(), expectedSchema)
	defer bldr2.Release()

	bldr2.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)
	bldr2.Field(1).(*array.Float64Builder).AppendValues([]float64{1.2, 2.34, 3.456}, nil)

	expectedWholeD128Num1, err := decimal128.FromString("123", 38, 9)
	suite.Require().NoError(err)
	expectedWholeD128Num2, err := decimal128.FromString("456", 38, 9)
	suite.Require().NoError(err)
	expectedWholeD128Num3, err := decimal128.FromString("789", 38, 9)
	suite.Require().NoError(err)
	bldr2.Field(2).(*array.Decimal128Builder).AppendValues([]decimal128.Num{expectedWholeD128Num1, expectedWholeD128Num2, expectedWholeD128Num3}, nil)

	expectedD128Num1, err := decimal128.FromString("123", 38, 9)
	suite.Require().NoError(err)
	expectedD128Num2, err := decimal128.FromString("456.7", 38, 9)
	suite.Require().NoError(err)
	expectedD128Num3, err := decimal128.FromString("891.01", 38, 9)
	suite.Require().NoError(err)
	bldr2.Field(3).(*array.Decimal128Builder).AppendValues([]decimal128.Num{expectedD128Num1, expectedD128Num2, expectedD128Num3}, nil)

	expectedWholeD256Num1, err := decimal256.FromString("123", 76, 38)
	suite.Require().NoError(err)
	expectedWholeD256Num2, err := decimal256.FromString("456", 76, 38)
	suite.Require().NoError(err)
	expectedWholeD256Num3, err := decimal256.FromString("789", 76, 38)
	suite.Require().NoError(err)
	bldr2.Field(4).(*array.Decimal256Builder).AppendValues([]decimal256.Num{expectedWholeD256Num1, expectedWholeD256Num2, expectedWholeD256Num3}, nil)

	expectedD256Num1, err := decimal256.FromString("123", 76, 38)
	suite.Require().NoError(err)
	expectedD256Num2, err := decimal256.FromString("456.7", 76, 38)
	suite.Require().NoError(err)
	expectedD256Num3, err := decimal256.FromString("891.01", 76, 38)
	suite.Require().NoError(err)
	bldr2.Field(5).(*array.Decimal256Builder).AppendValues([]decimal256.Num{expectedD256Num1, expectedD256Num2, expectedD256Num3}, nil)

	expectedRec := bldr2.NewRecordBatch()
	defer expectedRec.Release()

	suite.Truef(array.RecordEqual(expectedRec, result), "expected: %s\ngot: %s", expectedRec, result)

	suite.False(rdr.Next())
	suite.Require().NoError(rdr.Err())
}

func (suite *BigQueryTests) TestSqlIngestListType() {
	tableName := "bulk_ingest_list"
	suite.Require().NoError(suite.Quirks.DropTable(suite.cnxn, tableName))

	sc := arrow.NewSchema([]arrow.Field{
		{
			Name: "col_int64", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
		{
			Name: "col_list_float64", Type: arrow.ListOf(arrow.PrimitiveTypes.Float64),
			Nullable: true,
		},
		{
			Name: "col_list_str", Type: arrow.ListOf(arrow.BinaryTypes.String),
			Nullable: true,
		},
	}, nil)

	bldr := array.NewRecordBuilder(suite.Quirks.Alloc(), sc)
	defer bldr.Release()

	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)

	f64listbldr := bldr.Field(1).(*array.ListBuilder)
	f64listvalbldr := f64listbldr.ValueBuilder().(*array.Float64Builder)
	f64Row1 := []float64{100.1, 100.2, 100.3}
	f64Row2 := []float64{200.1, 200.2}
	f64Row3 := []float64{300.1, 300.2, 300.3, 300.4}
	f64listvalbldr.AppendValues(f64Row1, nil)
	f64listvalbldr.AppendValues(f64Row2, nil)
	f64listvalbldr.AppendValues(f64Row3, nil)
	offsets := []int32{0, 3, 5, 9}
	valid := []bool{true, true, true}
	f64listbldr.AppendValues(offsets, valid)

	listbldr := bldr.Field(2).(*array.ListBuilder)
	listvalbldr := listbldr.ValueBuilder().(*array.StringBuilder)
	strRow1 := []string{"first_row_elem_1", "first_row_elem_2", "first_row_elem_3"}
	strRow2 := []string{"second_row_elem_1", "second_row_elem_2"}
	strRow3 := []string{"third_row_elem_1", "third_row_elem_2", "third_row_elem_3", "third_row_elem_4"}
	listvalbldr.AppendValues(strRow1, nil)
	listvalbldr.AppendValues(strRow2, nil)
	listvalbldr.AppendValues(strRow3, nil)
	listbldr.AppendValues(offsets, valid)

	rec := bldr.NewRecordBatch()
	defer rec.Release()

	err := suite.Quirks.CreateSampleTableWithRecords(tableName, rec)
	suite.Require().NoError(err)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, fmt.Sprintf("SELECT * FROM `%s.%s` ORDER BY `col_int64` ASC", suite.Quirks.schemaName, tableName)))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.EqualValues(3, n)
	suite.True(rdr.Next())
	result := rdr.RecordBatch()

	// Array cannot be NULL
	expectedSchema := arrow.NewSchema([]arrow.Field{
		{
			Name: "col_int64", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
		{
			Name: "col_list_float64", Type: arrow.ListOf(arrow.PrimitiveTypes.Float64),
			Nullable: false,
		},
		{
			Name: "col_list_str", Type: arrow.ListOf(arrow.BinaryTypes.String),
			Nullable: false,
		},
	}, nil)

	expectedRecord, _, err := array.RecordFromJSON(suite.Quirks.Alloc(), expectedSchema, bytes.NewReader([]byte(`
	[
		{
			"col_int64": 1,
			"col_list_float64": [100.1, 100.2, 100.3],
			"col_list_str": ["first_row_elem_1", "first_row_elem_2", "first_row_elem_3"]
		},
		{
			"col_int64": 2,
			"col_list_float64": [200.1, 200.2],
			"col_list_str": ["second_row_elem_1", "second_row_elem_2"]
		},
		{
			"col_int64": 3,
			"col_list_float64": [300.1, 300.2, 300.3, 300.4],
			"col_list_str": ["third_row_elem_1", "third_row_elem_2", "third_row_elem_3", "third_row_elem_4"]
		}
	]
	`)))
	suite.Require().NoError(err)
	defer expectedRecord.Release()

	suite.Truef(array.RecordEqual(expectedRecord, result), "expected: %s\ngot: %s", expectedRecord, result)

	suite.False(rdr.Next())
	suite.Require().NoError(rdr.Err())
}

func (suite *BigQueryTests) TestSqlIngestStructType() {
	tableName := "bulk_ingest_struct"
	suite.Require().NoError(suite.Quirks.DropTable(suite.cnxn, tableName))

	sc := arrow.NewSchema([]arrow.Field{
		{
			Name: "col_int64", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
		{
			Name: "col_struct", Type: arrow.StructOf([]arrow.Field{
				{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
				{Name: "age", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
			}...),
			Nullable: true,
		},
		{
			Name: "col_struct_of_struct", Type: arrow.StructOf([]arrow.Field{
				{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
				{Name: "nested", Type: arrow.StructOf([]arrow.Field{
					{Name: "nested_id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
					{Name: "ready", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
				}...),
					Nullable: true,
				},
			}...),
			Nullable: true,
		},
	}, nil)

	bldr := array.NewRecordBuilder(suite.Quirks.Alloc(), sc)
	defer bldr.Release()

	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)

	struct1bldr := bldr.Field(1).(*array.StructBuilder)
	struct1bldr.AppendValues([]bool{true, true, true})
	struct1bldr.FieldBuilder(0).(*array.StringBuilder).AppendValues([]string{"one", "two", "three"}, nil)
	struct1bldr.FieldBuilder(1).(*array.Int64Builder).AppendValues([]int64{10, 20, 30}, nil)

	struct2bldr := bldr.Field(2).(*array.StructBuilder)
	struct2bldr.AppendValues([]bool{true, true, true})
	struct2bldr.FieldBuilder(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)

	struct3bldr := struct2bldr.FieldBuilder(1).(*array.StructBuilder)
	struct3bldr.AppendValues([]bool{true, true, true})
	struct3bldr.FieldBuilder(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)
	struct3bldr.FieldBuilder(1).(*array.BooleanBuilder).AppendValues([]bool{true, false, false}, nil)

	rec := bldr.NewRecordBatch()
	defer rec.Release()

	err := suite.Quirks.CreateSampleTableWithRecords(tableName, rec)
	suite.Require().NoError(err)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, fmt.Sprintf("SELECT * FROM `%s.%s` ORDER BY `col_int64` ASC", suite.Quirks.schemaName, tableName)))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.EqualValues(3, n)
	suite.True(rdr.Next())
	result := rdr.RecordBatch()

	expectedRecord, _, err := array.RecordFromJSON(suite.Quirks.Alloc(), sc, bytes.NewReader([]byte(`
	[
		{
			"col_int64": 1,
			"col_struct": {
				"age": 10,
				"name": "one"
			},
			"col_struct_of_struct": {
				"id": 1,
				"nested": {
					"nested_id": 1,
					"ready": true
				}
			}
		},
		{
			"col_int64": 2,
			"col_struct": {
				"age": 20,
				"name": "two"
			},
			"col_struct_of_struct": {
				"id": 2,
				"nested": {
					"nested_id": 2,
					"ready": false
				}
			}
		},
		{
			"col_int64": 3,
			"col_struct": {
				"age": 30,
	           "name": "three"
			},
			"col_struct_of_struct": {
				"id": 3,
				"nested": {
					"nested_id": 3,
					"ready": false
				}
			}
		}
	]
	`)))
	suite.Require().NoError(err)
	defer expectedRecord.Release()

	suite.Truef(array.RecordEqual(expectedRecord, result), "expected: %s\ngot: %s", expectedRecord, result)

	suite.False(rdr.Next())
	suite.Require().NoError(rdr.Err())
}

func (suite *BigQueryTests) TestJobCreationOptionalQuery() {
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "SELECT 42 AS THEANSWER"))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, "bigquery.query.job_creation_mode", "optional"))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.Equal(-1, rdr.Schema().Metadata().FindKey("BIGQUERY:job_creation_reason"))

	suite.EqualValues(1, n)
	suite.True(rdr.Next())
	result := rdr.RecordBatch()

	expectedSchema := arrow.NewSchema([]arrow.Field{
		{
			Name: "THEANSWER", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
	}, nil)
	expected := testutil.RecordFromJSON(suite.T(), suite.Quirks.Alloc(), expectedSchema, `[{"THEANSWER": 42}]`)
	defer expected.Release()

	md := rdr.Schema().Metadata().ToMap()
	suite.T().Logf("schema metadata: %v", md)
	for _, key := range []string{
		"BIGQUERY:statistics:creation_time",
		"BIGQUERY:statistics:start_time",
		"BIGQUERY:statistics:end_time",
		"BIGQUERY:statistics:query:total_bytes_billed",
		"BIGQUERY:statistics:query:total_bytes_processed",
		"BIGQUERY:statistics:query:cache_hit",
		"BIGQUERY:statistics:query:num_dml_affected_rows",
	} {
		_, ok := md[key]
		suite.Truef(ok, "expected metadata key %s to be present", key)
	}

	suite.Truef(array.RecordEqual(expected, result), "expected: %s\ngot: %s", expected, result)

	suite.False(rdr.Next())
	suite.Require().NoError(rdr.Err())
}

func (suite *BigQueryTests) TestJobCreationOptionalFallback() {
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "SELECT * FROM `bigquery-public-data`.google_books_ngrams_2020.eng_fiction_1 LIMIT 5000"))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, "bigquery.query.job_creation_mode", "optional"))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	expectedSchema := arrow.NewSchema([]arrow.Field{
		{Name: "term", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "term_frequency", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "document_frequency", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "tokens", Type: arrow.ListOf(arrow.BinaryTypes.String), Nullable: false},
		{Name: "has_tag", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
		{Name: "years", Type: arrow.ListOf(arrow.StructOf([]arrow.Field{
			{Name: "year", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
			{Name: "term_frequency", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
			{Name: "document_frequency", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		}...)), Nullable: false},
	}, nil)

	reason, ok := rdr.Schema().Metadata().GetValue("BIGQUERY:job_creation_reason")
	suite.True(ok)
	suite.T().Log("job creation reason:", reason)
	suite.NotEmpty(reason)

	// We don't know how many rows are in the stream when we fall back
	suite.EqualValues(-1, n)
	nrows := 0
	for rdr.Next() {
		suite.Truef(expectedSchema.Equal(rdr.RecordBatch().Schema()), "expected: %s\ngot: %s", expectedSchema, rdr.Schema())
		nrows += int(rdr.RecordBatch().NumRows())
	}
	suite.Equal(5000, nrows)
	suite.Require().NoError(rdr.Err())
}

func (suite *BigQueryTests) TestJobCreationOptionalBufferCompression() {
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "SELECT * FROM `bigquery-public-data`.google_books_ngrams_2020.eng_fiction_1 LIMIT 50"))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, "bigquery.query.arrow_serialization_options.buffer_compression", "zstd"))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	expectedSchema := arrow.NewSchema([]arrow.Field{
		{Name: "term", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "term_frequency", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "document_frequency", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "tokens", Type: arrow.ListOf(arrow.BinaryTypes.String), Nullable: false},
		{Name: "has_tag", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
		{Name: "years", Type: arrow.ListOf(arrow.StructOf([]arrow.Field{
			{Name: "year", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
			{Name: "term_frequency", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
			{Name: "document_frequency", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		}...)), Nullable: false},
	}, nil)

	reason, ok := rdr.Schema().Metadata().GetValue("BIGQUERY:job_creation_reason")
	suite.Falsef(ok, "expected no job creation reason, got: %s", reason)

	suite.EqualValues(50, n)
	nrows := 0
	for rdr.Next() {
		suite.Truef(expectedSchema.Equal(rdr.RecordBatch().Schema()), "expected: %s\ngot: %s", expectedSchema, rdr.Schema())
		nrows += int(rdr.RecordBatch().NumRows())
	}
	suite.Equal(50, nrows)
	suite.Require().NoError(rdr.Err())
}

func (suite *BigQueryTests) TestJobCreationOptionalPseudocolumns() {
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "CREATE TABLE pseudotest (tid INT64) PARTITION BY _PARTITIONDATE"))
	_, err := suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "INSERT INTO pseudotest (tid) SELECT tid FROM UNNEST(GENERATE_ARRAY(1, 1000)) AS tid"))
	_, err = suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "SELECT tid, _PARTITIONTIME AS PT FROM pseudotest"))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, "bigquery.query.job_creation_mode", "optional"))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	reason, ok := rdr.Schema().Metadata().GetValue("BIGQUERY:job_creation_reason")
	suite.Falsef(ok, "expected no job creation reason, got: %s", reason)

	expectedSchema := arrow.NewSchema([]arrow.Field{
		{
			Name:     "tid",
			Type:     arrow.PrimitiveTypes.Int64,
			Nullable: true,
			Metadata: arrow.MetadataFrom(map[string]string{"BIGQUERY:type": "INTEGER"}),
		},
		{
			Name:     "PT",
			Type:     &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"},
			Nullable: true,
			Metadata: arrow.MetadataFrom(map[string]string{"BIGQUERY:type": "TIMESTAMP"}),
		},
	}, nil)

	suite.EqualValues(1000, n)
	suite.Truef(expectedSchema.Equal(rdr.Schema()), "expected: %s\ngot: %s", expectedSchema, rdr.Schema())
	nrows := 0
	for rdr.Next() {
		suite.Truef(expectedSchema.Equal(rdr.RecordBatch().Schema()), "expected: %s\ngot: %s", expectedSchema, rdr.Schema())
		nrows += int(rdr.RecordBatch().NumRows())
	}
	suite.Equal(1000, nrows)
	suite.Require().NoError(rdr.Err())
}

func (suite *BigQueryTests) TestJobCreationOptionalFallbackPseudocolumns() {
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "CREATE TABLE pseudotest2 (tid INT64) PARTITION BY _PARTITIONDATE"))
	_, err := suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "INSERT INTO pseudotest2 (tid) SELECT tid FROM UNNEST(GENERATE_ARRAY(1, 500000)) AS tid"))
	_, err = suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "SELECT tid, _PARTITIONTIME AS PT FROM pseudotest2"))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, "bigquery.query.job_creation_mode", "optional"))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	reason, ok := rdr.Schema().Metadata().GetValue("BIGQUERY:job_creation_reason")
	suite.True(ok)
	suite.T().Log("job creation reason:", reason)
	suite.NotEmpty(reason)

	expectedSchema := arrow.NewSchema([]arrow.Field{
		{Name: "tid", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "PT", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}, Nullable: true},
	}, nil)

	suite.EqualValues(-1, n)
	suite.Truef(expectedSchema.Equal(rdr.Schema()), "expected: %s\ngot: %s", expectedSchema, rdr.Schema())
	nrows := 0
	for rdr.Next() {
		suite.Truef(expectedSchema.Equal(rdr.RecordBatch().Schema()), "expected: %s\ngot: %s", expectedSchema, rdr.Schema())
		nrows += int(rdr.RecordBatch().NumRows())
	}
	suite.Equal(500000, nrows)
	suite.Require().NoError(rdr.Err())
}

func (suite *BigQueryTests) TestQueryOptionInheritance() {
	for _, tc := range []struct {
		key, value, expected string
	}{
		{driver.OptionQueryResultsFormat, "arrow", driver.ResultsFormatArrow},
		{driver.OptionQueryResultsFormat, "ARROW", driver.ResultsFormatArrow},
		{driver.OptionQueryJobCreationMode, "optional", driver.JobCreationModeOptional},
		{driver.OptionQueryJobCreationMode, "JOB_CREATION_OPTIONAL", driver.JobCreationModeOptional},
		{driver.OptionQueryArrowSerializationOptionsBufferCompression, "LZ4_FRAME", driver.ResultsCompressionLz4},
	} {
		suite.Run(tc.key, func() {
			opts := suite.Quirks.DatabaseOptions()
			opts[tc.key] = tc.value
			db, err := suite.driver.NewDatabaseWithContext(suite.ctx, opts)
			suite.Require().NoError(err)
			defer testutil.CheckedCloseWithContext(suite.T(), db, suite.ctx)

			val, err := db.(adbc.GetSetOptionsWithContext).GetOption(suite.ctx, tc.key)
			suite.Require().NoError(err)
			suite.Equal(tc.expected, val)

			conn, err := db.Open(suite.ctx)
			suite.Require().NoError(err)
			defer testutil.CheckedCloseWithContext(suite.T(), conn, suite.ctx)
			val, err = conn.(adbc.GetSetOptionsWithContext).GetOption(suite.ctx, tc.key)
			suite.Require().NoError(err)
			suite.Equal(tc.expected, val)

			stmt, err := conn.NewStatement(suite.ctx)
			suite.Require().NoError(err)
			defer testutil.CheckedCloseWithContext(suite.T(), stmt, suite.ctx)
			val, err = stmt.(adbc.GetSetOptionsWithContext).GetOption(suite.ctx, tc.key)
			suite.Require().NoError(err)
			suite.Equal(tc.expected, val)
		})
	}
}

func (suite *BigQueryTests) TestRowsAffectedJobMode() {
	type query struct {
		sql        string
		affected   int64
		fallback   bool
		hasResults bool
	}
	for _, jobMode := range []string{"required", "optional"} {
		tableName := fmt.Sprintf("test_rows_affected_%s", jobMode)
		for i, query := range []query{
			{sql: fmt.Sprintf("DROP TABLE IF EXISTS %s", tableName), affected: 0, fallback: true},
			{sql: fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (id INT64)", tableName), affected: 0, fallback: true},
			{sql: fmt.Sprintf("INSERT INTO %s (id) VALUES (1), (2), (3)", tableName), affected: 3, fallback: true},
			{sql: fmt.Sprintf("SELECT * FROM %s", tableName), affected: 3, hasResults: true},
			{sql: fmt.Sprintf("UPDATE %s SET id = id + 1 WHERE id < 3", tableName), affected: 2, fallback: true},
			{sql: fmt.Sprintf("DELETE FROM %s WHERE id > 2", tableName), affected: 2, fallback: true},
			// SCRIPT type
			// use nonexistent tables to try to avoid rate limit issues
			{sql: fmt.Sprintf("DROP TABLE IF EXISTS %s_foobaz; DROP TABLE IF EXISTS %s_foobar", tableName, tableName), affected: 0, fallback: true},
			{sql: "SELECT 1; SELECT 2", affected: 1, fallback: true, hasResults: true},
		} {
			suite.Run(fmt.Sprintf("%s_%d_%s", jobMode, i, query.sql), func() {
				ctx := context.Background()
				stmt, err := suite.cnxn.NewStatement(ctx)
				suite.Require().NoError(err)
				defer testutil.CheckedCloseWithContext(suite.T(), stmt, ctx)

				suite.Require().NoError(suite.stmt.SetSqlQuery(ctx, query.sql))
				suite.Require().NoError(suite.stmt.SetOption(ctx, "bigquery.query.job_creation_mode", jobMode))
				rdr, n, err := suite.stmt.ExecuteQuery(ctx)
				suite.Require().NoError(err)
				defer rdr.Release()

				if jobMode == "optional" {
					reason, ok := rdr.Schema().Metadata().GetValue("BIGQUERY:job_creation_reason")
					if query.fallback {
						suite.True(ok)
					} else {
						suite.Falsef(ok, "expected no job creation reason, got: %s", reason)
					}
				}

				if jobMode == "optional" && query.hasResults && query.fallback {
					// When we fall back to reading the default stream, the driver has no row count info
					suite.EqualValues(-1, n)
				} else {
					suite.EqualValues(query.affected, n)
				}

				numRows := int64(0)
				for rdr.Next() {
					batch := rdr.RecordBatch()
					numRows += batch.NumRows()
				}
				suite.Require().NoError(rdr.Err())
				if query.hasResults {
					suite.EqualValues(query.affected, numRows)
				} else {
					suite.EqualValues(0, numRows)
				}
			})
		}
	}
}

func (suite *BigQueryTests) TestMetadataGetObjectsColumnsXdbc() {

	suite.Require().NoError(suite.Quirks.DropTable(suite.cnxn, "bulk_ingest"))

	bldr := array.NewRecordBuilder(suite.Quirks.Alloc(), arrow.NewSchema(
		[]arrow.Field{
			{Name: "int64s", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
			{Name: "decs", Type: &arrow.Decimal128Type{Precision: 10, Scale: 2}, Nullable: false},
			{Name: "strings", Type: arrow.BinaryTypes.String, Nullable: true},
			{Name: "timestamps", Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
		}, nil))
	defer bldr.Release()

	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{42, -42, 0}, nil)
	bldr.Field(1).(*array.Decimal128Builder).AppendValues([]decimal128.Num{decimal128.FromI64(42), decimal128.FromI64(-42), decimal128.FromI64(0)}, nil)
	bldr.Field(2).(*array.StringBuilder).AppendValues([]string{"foo", "", ""}, []bool{true, false, true})
	bldr.Field(3).(*array.TimestampBuilder).AppendValues([]arrow.Timestamp{arrow.Timestamp(1), arrow.Timestamp(2), arrow.Timestamp(3)}, nil)

	rec := bldr.NewRecordBatch()
	defer rec.Release()

	suite.Require().NoError(suite.Quirks.CreateSampleTable("bulk_ingest", rec))
	suite.Require().NoError(suite.Quirks.CreateSampleTable("bulk_ingest2", rec))

	for _, stmt := range []string{
		fmt.Sprintf(
			"ALTER TABLE %s.bulk_ingest ADD PRIMARY KEY (int64s, decs) NOT ENFORCED",
			suite.Quirks.schemaName),
		fmt.Sprintf(
			"ALTER TABLE %s.bulk_ingest2 ADD PRIMARY KEY (int64s, decs) NOT ENFORCED",
			suite.Quirks.schemaName),
		fmt.Sprintf(
			`ALTER TABLE %[1]s.bulk_ingest
		         ADD CONSTRAINT test_fk_name FOREIGN KEY (int64s, decs)
		         REFERENCES %[1]s.bulk_ingest2(int64s, decs) NOT ENFORCED`,
			suite.Quirks.schemaName),
	} {
		job, err := suite.Quirks.client.Query(stmt).Run(suite.ctx)
		suite.NoError(err)

		js, err := job.Wait(suite.ctx)
		suite.NoError(err)

		suite.NoError(js.Err())
	}

	var (
		expectedColnames              = []string{"int64s", "decs", "strings", "timestamps"}
		expectedPositions             = []string{"1", "2", "3", "4"}
		expectedComments              = []string{"", "", "", ""}
		expectedXdbcDataType          = []string{"9", "23", "13", "18"}
		expectedXdbcTypeName          = []string{"INTEGER", "NUMERIC", "STRING", "TIMESTAMP"}
		expectedXdbcColumnSize        = []string{"0", "0", "0", "0"} // TODO: Should be supported, not included in API resp
		expectedXdbcDecimalDigits     = []string{"0", "0", "0", "0"} // TODO: Should be supported, not included in API resp
		expectedXdbcNumPrecRadix      = []string{"0", "0", "0", "0"} // Not supported
		expectedXdbcNullable          = []string{"0", "0", "1", "1"}
		expectedXdbcColumnDef         = []string{"", "", "", ""} // Not supported
		expectedXdbcSqlDataType       = []string{"-5", "3", "12", "93"}
		expectedXdbcDateTimeSub       = []string{"0", "0", "0", "0"} // Only for RANGE
		expectedXdbcCharOctetLen      = []string{"0", "0", "0", "0"} // Only for BYTES
		expectedXdbcIsNullable        = []string{"NO", "NO", "YES", "YES"}
		expectedXdbcScopeCatalog      = []string{suite.Quirks.catalogName, suite.Quirks.catalogName, suite.Quirks.catalogName, suite.Quirks.catalogName}
		expectedXdbcScopeSchema       = []string{suite.Quirks.schemaName, suite.Quirks.schemaName, suite.Quirks.schemaName, suite.Quirks.schemaName}
		expectedXdbcScopeTable        = []string{"bulk_ingest", "bulk_ingest", "bulk_ingest", "bulk_ingest"}
		expectedXdbcIsAutoIncrement   = []bool{false, false, false, false} // Not supported
		expectedXdbcIsGeneratedColumn = []bool{false, false, false, false} // Not supported
		expectedConstraints           = []struct {
			Name, Type string
		}{
			{Type: "PRIMARY KEY"},
			{Name: "test_fk_name", Type: "FOREIGN KEY"},
		}
	)

	rdr, err := suite.cnxn.GetObjects(suite.ctx, adbc.ObjectDepthColumns, nil, nil, nil, nil, nil)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.Truef(adbc.GetObjectsSchema.Equal(rdr.Schema()), "expected: %s\ngot: %s", adbc.GetObjectsSchema, rdr.Schema())
	suite.True(rdr.Next())
	rec = rdr.RecordBatch()
	suite.Greater(rec.NumRows(), int64(0))
	suite.True(rec.Schema().Equal(adbc.GetObjectsSchema))
	var (
		foundExpected        = false
		catalogDbSchemasList = rec.Column(1).(*array.List)
		catalogDbSchemas     = catalogDbSchemasList.ListValues().(*array.Struct)
		dbSchemaNames        = catalogDbSchemas.Field(0).(*array.String)
		dbSchemaTablesList   = catalogDbSchemas.Field(1).(*array.List)
		dbSchemaTables       = dbSchemaTablesList.ListValues().(*array.Struct)
		tableColumnsList     = dbSchemaTables.Field(2).(*array.List)
		tableColumns         = tableColumnsList.ListValues().(*array.Struct)
		tableConstraintsList = dbSchemaTables.Field(3).(*array.List)
		tableConstraints     = tableConstraintsList.ListValues().(*array.Struct)

		colnames              = make([]string, 0)
		positions             = make([]string, 0)
		comments              = make([]string, 0)
		constraints           = make([]struct{ Name, Type string }, 0)
		xdbcDataTypes         = make([]string, 0)
		xdbcTypeNames         = make([]string, 0)
		xdbcColumnSize        = make([]string, 0)
		xdbcDecimalDigits     = make([]string, 0)
		xdbcNumPrecRadixs     = make([]string, 0)
		xdbcNullables         = make([]string, 0)
		xdbcColumnDef         = make([]string, 0)
		xdbcSqlDataTypes      = make([]string, 0)
		xdbcDateTimeSub       = make([]string, 0)
		xdbcCharOctetLen      = make([]string, 0)
		xdbcIsNullables       = make([]string, 0)
		xdbcScopeCatalog      = make([]string, 0)
		xdbcScopeSchema       = make([]string, 0)
		xdbcScopeTable        = make([]string, 0)
		xdbcIsAutoIncrement   = make([]bool, 0)
		xdbcIsGeneratedColumn = make([]bool, 0)
	)
	for row := range int(rec.NumRows()) {
		dbSchemaIdxStart, dbSchemaIdxEnd := catalogDbSchemasList.ValueOffsets(row)
		for dbSchemaIdx := dbSchemaIdxStart; dbSchemaIdx < dbSchemaIdxEnd; dbSchemaIdx++ {
			schemaName := dbSchemaNames.Value(int(dbSchemaIdx))
			tblIdxStart, tblIdxEnd := dbSchemaTablesList.ValueOffsets(int(dbSchemaIdx))
			for tblIdx := tblIdxStart; tblIdx < tblIdxEnd; tblIdx++ {
				tableName := dbSchemaTables.Field(0).(*array.String).Value(int(tblIdx))

				if strings.EqualFold(schemaName, suite.Quirks.DBSchema()) && strings.EqualFold("bulk_ingest", tableName) {
					foundExpected = true

					colIdxStart, colIdxEnd := tableColumnsList.ValueOffsets(int(tblIdx))
					for colIdx := colIdxStart; colIdx < colIdxEnd; colIdx++ {
						name := tableColumns.Field(0).(*array.String).Value(int(colIdx))
						colnames = append(colnames, strings.ToLower(name))

						pos := tableColumns.Field(1).(*array.Int32).Value(int(colIdx))
						positions = append(positions, strconv.Itoa(int(pos)))

						comments = append(comments, tableColumns.Field(2).(*array.String).Value(int(colIdx)))

						xdt := tableColumns.Field(3).(*array.Int16).Value(int(colIdx))
						xdbcDataTypes = append(xdbcDataTypes, strconv.Itoa(int(xdt)))

						dataType := tableColumns.Field(4).(*array.String).Value(int(colIdx))
						xdbcTypeNames = append(xdbcTypeNames, dataType)

						// these are column size attributes used for either precision for numbers OR the length for text
						maxLenOrPrecision := tableColumns.Field(5).(*array.Int32).Value(int(colIdx))
						xdbcColumnSize = append(xdbcColumnSize, strconv.Itoa(int(maxLenOrPrecision)))

						scale := tableColumns.Field(6).(*array.Int16).Value(int(colIdx))
						xdbcDecimalDigits = append(xdbcDecimalDigits, strconv.Itoa(int(scale)))

						radix := tableColumns.Field(7).(*array.Int16).Value(int(colIdx))
						xdbcNumPrecRadixs = append(xdbcNumPrecRadixs, strconv.Itoa(int(radix)))

						isnull := tableColumns.Field(8).(*array.Int16).Value(int(colIdx))
						xdbcNullables = append(xdbcNullables, strconv.Itoa(int(isnull)))

						xdbcColumnDef = append(xdbcColumnDef, tableColumns.Field(9).(*array.String).Value(int(colIdx)))

						sqlType := tableColumns.Field(10).(*array.Int16).Value(int(colIdx))
						xdbcSqlDataTypes = append(xdbcSqlDataTypes, strconv.Itoa(int(sqlType)))

						dtPrec := tableColumns.Field(11).(*array.Int16).Value(int(colIdx))
						xdbcDateTimeSub = append(xdbcDateTimeSub, strconv.Itoa(int(dtPrec)))

						charOctetLen := tableColumns.Field(12).(*array.Int32).Value(int(colIdx))
						xdbcCharOctetLen = append(xdbcCharOctetLen, strconv.Itoa(int(charOctetLen)))

						xdbcIsNullables = append(xdbcIsNullables, tableColumns.Field(13).(*array.String).Value(int(colIdx)))

						xdbcScopeCatalog = append(xdbcScopeCatalog, tableColumns.Field(14).(*array.String).Value(int(colIdx)))
						xdbcScopeSchema = append(xdbcScopeSchema, tableColumns.Field(15).(*array.String).Value(int(colIdx)))
						xdbcScopeTable = append(xdbcScopeTable, tableColumns.Field(16).(*array.String).Value(int(colIdx)))

						xdbcIsAutoIncrement = append(xdbcIsAutoIncrement, tableColumns.Field(17).(*array.Boolean).Value(int(colIdx)))
						xdbcIsGeneratedColumn = append(xdbcIsGeneratedColumn, tableColumns.Field(18).(*array.Boolean).Value(int(colIdx)))
					}

					conIdxStart, conIdxEnd := tableConstraintsList.ValueOffsets(int(tblIdx))
					for conIdx := conIdxStart; conIdx < conIdxEnd; conIdx++ {
						constraints = append(
							constraints,
							struct {
								Name string
								Type string
							}{
								Name: tableConstraints.Field(0).(*array.String).Value(int(conIdx)),
								Type: tableConstraints.Field(1).(*array.String).Value(int(conIdx)),
							})

					}
				}
			}
		}
	}

	suite.False(rdr.Next())
	suite.True(foundExpected)
	suite.ElementsMatch(expectedColnames, colnames)
	suite.ElementsMatch(expectedPositions, positions)
	suite.ElementsMatch(expectedComments, comments)
	suite.ElementsMatch(expectedXdbcDataType, xdbcDataTypes)
	suite.ElementsMatch(expectedXdbcTypeName, xdbcTypeNames)
	suite.ElementsMatch(expectedXdbcColumnSize, xdbcColumnSize)
	suite.ElementsMatch(expectedXdbcDecimalDigits, xdbcDecimalDigits)
	suite.ElementsMatch(expectedXdbcNumPrecRadix, xdbcNumPrecRadixs)
	suite.ElementsMatch(expectedXdbcNullable, xdbcNullables)
	suite.ElementsMatch(expectedXdbcColumnDef, xdbcColumnDef)
	suite.ElementsMatch(expectedXdbcSqlDataType, xdbcSqlDataTypes)
	suite.ElementsMatch(expectedXdbcDateTimeSub, xdbcDateTimeSub)
	suite.ElementsMatch(expectedXdbcCharOctetLen, xdbcCharOctetLen)
	suite.ElementsMatch(expectedXdbcIsNullable, xdbcIsNullables)
	suite.ElementsMatch(expectedXdbcScopeCatalog, xdbcScopeCatalog)
	suite.ElementsMatch(expectedXdbcScopeSchema, xdbcScopeSchema)
	suite.ElementsMatch(expectedXdbcScopeTable, xdbcScopeTable)
	suite.ElementsMatch(expectedXdbcIsAutoIncrement, xdbcIsAutoIncrement)
	suite.ElementsMatch(expectedXdbcIsGeneratedColumn, xdbcIsGeneratedColumn)
	suite.ElementsMatch(expectedConstraints, constraints)

}

var _ validation.DriverQuirks = (*BigQueryQuirks)(nil)

// TestAuthTypeConsolidation tests that all auth type values are handled
// correctly in the consolidated switch statement.
func TestAuthTypeConsolidation(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	drv := driver.NewDriver(mem)
	ctx := context.Background()
	db, err := drv.NewDatabaseWithContext(ctx, nil)
	if err != nil {
		t.Fatalf("Failed to create database: %v", err)
	}
	defer testutil.CheckedCloseWithContext(t, db, ctx)

	// Test all valid auth types
	validAuthTypes := []string{
		driver.OptionValueAuthTypeDefault,
		driver.OptionValueAuthTypeJSONCredentialFile,
		driver.OptionValueAuthTypeJSONCredentialString,
		driver.OptionValueAuthTypeUserAuthentication,
		driver.OptionValueAuthTypeAccessToken,
		driver.OptionValueAuthTypeAppDefaultCredentials,
	}

	for _, authType := range validAuthTypes {
		err := db.SetOptions(ctx, map[string]string{driver.OptionAuthType: authType})
		if err != nil {
			t.Errorf("Failed to set auth type %s: %v", authType, err)
		}
	}

	// Test invalid auth type
	err = db.SetOptions(ctx, map[string]string{driver.OptionAuthType: "invalid_auth_type"})
	if err == nil {
		t.Error("Expected error for invalid auth type")
	} else if !strings.Contains(err.Error(), "unknown database auth type value") {
		t.Errorf("Expected error message to contain 'unknown database auth type value', got: %v", err)
	}
}

type BigQueryTestSuite struct {
	suite.Suite

	project string
	dataset string
	mem     *memory.CheckedAllocator
	ctx     context.Context
	driver  driverbase.DriverWithContext
	db      adbc.DatabaseWithContext
	cnxn    adbc.ConnectionWithContext
	stmt    adbc.StatementWithContext
}

func (s *BigQueryTestSuite) SetupSuite() {
	var err error

	s.ctx = context.Background()
	s.mem = memory.NewCheckedAllocator(memory.DefaultAllocator)

	s.driver = driver.NewDriver(s.mem)
	s.db, err = s.driver.NewDatabaseWithContext(s.ctx, map[string]string{
		driver.OptionProjectID: s.project,
		driver.OptionDatasetID: s.dataset,
	})
	s.NoError(err)

	handler := slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
		AddSource: true,
		Level:     slog.LevelDebug,
	})
	logger := slog.New(handler)
	s.db.(adbc.DatabaseLogging).SetLogger(logger)

	s.cnxn, err = s.db.Open(s.ctx)
	s.NoError(err)

	s.stmt, err = s.cnxn.NewStatement(s.ctx)
	s.NoError(err)
}

func (s *BigQueryTestSuite) TearDownSuite() {
	if s.stmt != nil {
		s.NoError(s.stmt.Close(s.ctx))
	}
	if s.cnxn != nil {
		s.NoError(s.cnxn.Close(s.ctx))
	}
	if s.db != nil {
		s.NoError(s.db.Close(s.ctx))
	}
	s.mem.AssertSize(s.T(), 0)
}

func TestInvalidURIDoesNotExposeSecrets(t *testing.T) {
	const password = "private-password-sentinel"
	const token = "private-token-sentinel"
	for _, tc := range []struct {
		name, uri, diagnostic string
		forbidden             []string
	}{
		{"escape", "bigquery://user:" + password + "@localhost/project%zz?token=" + token, "invalid URL escape", nil},
		{"port", "bigquery://user:" + password + "@localhost:bad/project?token=" + token, "invalid port", nil},
		{"missing userinfo separator and host", "bigquery://user:" + password + "/project?token=" + token, "invalid port", nil},
		{"auth credentials file escape", "bigquery://localhost/project?OAuthType=1&AuthCredentials=/path/%ZZ/" + token, "invalid BigQuery URI query format: invalid URL escape", []string{"%ZZ"}},
		{"auth credentials json escape", "bigquery://localhost/project?OAuthType=2&AuthCredentials=%7B%22k%22:%22%9G" + token + "%22%7D", "invalid BigQuery URI query format: invalid URL escape", []string{"%9G"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			drv := driver.NewDriver(memory.DefaultAllocator)
			_, err := drv.NewDatabaseWithContext(context.Background(), map[string]string{adbc.OptionKeyURI: tc.uri})
			require.Error(t, err)
			assert.NotContains(t, err.Error(), password)
			assert.NotContains(t, err.Error(), token)
			assert.NotContains(t, err.Error(), tc.uri)
			for _, s := range tc.forbidden {
				assert.NotContains(t, err.Error(), s)
			}
			assert.Contains(t, err.Error(), tc.diagnostic)
			var adbcErr adbc.Error
			require.ErrorAs(t, err, &adbcErr)
			assert.Equal(t, adbc.StatusInvalidArgument, adbcErr.Code)
		})
	}
}

func TestBigQueryURIParsing(t *testing.T) {
	tests := []struct {
		name                         string
		uri                          string
		expectedProjectID            string
		expectedDatasetID            string
		expectedAuthType             string
		expectedCredentials          string
		expectedClientID             string
		expectedClientSecret         string
		expectedRefreshToken         string
		expectedLocation             string
		expectedEndpoint             string
		expectedQuotaProject         string
		expectedImpersonateTarget    string
		expectedImpersonateLifetime  string
		expectedImpersonateDelegates string
		expectedImpersonateScopes    string
		shouldError                  bool
		errorContains                string
	}{
		{
			name:              "application default credentials basic",
			uri:               "bigquery:///my-project-123?OAuthType=0",
			expectedProjectID: "my-project-123",
			expectedAuthType:  driver.OptionValueAuthTypeAppDefaultCredentials,
		},
		{
			name:              "adc with dataset and location",
			uri:               "bigquery:///my-project-123?OAuthType=0&DatasetId=test_dataset&Location=EU",
			expectedProjectID: "my-project-123",
			expectedDatasetID: "test_dataset",
			expectedAuthType:  driver.OptionValueAuthTypeAppDefaultCredentials,
			expectedLocation:  "EU",
		},
		{
			name:                "service account json file",
			uri:                 "bigquery://bigquery.googleapis.com/my-project-123?OAuthType=1&AuthCredentials=/path/to/key.json",
			expectedProjectID:   "my-project-123",
			expectedAuthType:    driver.OptionValueAuthTypeJSONCredentialFile,
			expectedCredentials: "/path/to/key.json",
		},
		{
			name:                "service account json file with encoded percent and plus",
			uri:                 "bigquery:///my-project-123?OAuthType=1&AuthCredentials=/path/keys%2Bbackup/%25ZZ.json",
			expectedProjectID:   "my-project-123",
			expectedAuthType:    driver.OptionValueAuthTypeJSONCredentialFile,
			expectedCredentials: "/path/keys+backup/%ZZ.json",
		},
		{
			name:                "service account with dataset",
			uri:                 "bigquery:///my-project-123?OAuthType=1&AuthCredentials=/path/to/key.json&DatasetId=prod",
			expectedProjectID:   "my-project-123",
			expectedDatasetID:   "prod",
			expectedAuthType:    driver.OptionValueAuthTypeJSONCredentialFile,
			expectedCredentials: "/path/to/key.json",
		},
		{
			name:                "service account json string",
			uri:                 "bigquery:///my-project-123?OAuthType=2&AuthCredentials=%7B%22type%22%3A%22service_account%22%7D",
			expectedProjectID:   "my-project-123",
			expectedAuthType:    driver.OptionValueAuthTypeJSONCredentialString,
			expectedCredentials: `{"type":"service_account"}`,
		},
		{
			name:                "service account json string with encoded percent and plus",
			uri:                 "bigquery:///my-project-123?OAuthType=2&AuthCredentials=%7B%22type%22%3A%22service_account%22%2C%22private_key%22%3A%22a%2Bb%25ZZ%2Fc%3D%3D%22%7D",
			expectedProjectID:   "my-project-123",
			expectedAuthType:    driver.OptionValueAuthTypeJSONCredentialString,
			expectedCredentials: `{"type":"service_account","private_key":"a+b%ZZ/c=="}`,
		},
		{
			name:                 "user oauth authentication",
			uri:                  "bigquery:///my-project-123?OAuthType=3&AuthClientId=client_id&AuthClientSecret=secret&AuthRefreshToken=token",
			expectedProjectID:    "my-project-123",
			expectedAuthType:     driver.OptionValueAuthTypeUserAuthentication,
			expectedClientID:     "client_id",
			expectedClientSecret: "secret",
			expectedRefreshToken: "token",
		},
		{
			name:              "minimal uri with default auth",
			uri:               "bigquery:///my-project-123",
			expectedProjectID: "my-project-123",
			expectedAuthType:  driver.OptionValueAuthTypeAppDefaultCredentials,
		},
		{
			name:              "default auth with dataset",
			uri:               "bigquery:///my-project-123?DatasetId=analytics",
			expectedProjectID: "my-project-123",
			expectedDatasetID: "analytics",
			expectedAuthType:  driver.OptionValueAuthTypeAppDefaultCredentials,
		},
		{
			name:              "default auth with multiple params",
			uri:               "bigquery:///my-project-123?DatasetId=test&Location=EU",
			expectedProjectID: "my-project-123",
			expectedDatasetID: "test",
			expectedAuthType:  driver.OptionValueAuthTypeAppDefaultCredentials,
			expectedLocation:  "EU",
		},
		{
			name:              "custom endpoint with port",
			uri:               "bigquery://custom-endpoint.googleapis.com:443/my-project-123?OAuthType=0",
			expectedProjectID: "my-project-123",
			expectedAuthType:  driver.OptionValueAuthTypeAppDefaultCredentials,
			expectedEndpoint:  "custom-endpoint.googleapis.com:443",
		},
		{
			name:              "custom endpoint without port",
			uri:               "bigquery://localhost/my-project-123?OAuthType=0",
			expectedProjectID: "my-project-123",
			expectedAuthType:  driver.OptionValueAuthTypeAppDefaultCredentials,
			expectedEndpoint:  "localhost:443",
		},
		{
			name:              "bigquery googleapis endpoint",
			uri:               "bigquery://bigquery.googleapis.com/my-project-123?OAuthType=0&DatasetId=test",
			expectedProjectID: "my-project-123",
			expectedDatasetID: "test",
			expectedAuthType:  driver.OptionValueAuthTypeAppDefaultCredentials,
			expectedEndpoint:  "bigquery.googleapis.com:443",
		},
		{
			name:              "default endpoint no host specified",
			uri:               "bigquery:///my-project-123?OAuthType=0&DatasetId=test",
			expectedProjectID: "my-project-123",
			expectedDatasetID: "test",
			expectedAuthType:  driver.OptionValueAuthTypeAppDefaultCredentials,
			expectedEndpoint:  "bigquery.googleapis.com:443",
		},
		{
			name:              "multiple parameters",
			uri:               "bigquery:///my-project-123?OAuthType=0&DatasetId=analytics&Location=US",
			expectedProjectID: "my-project-123",
			expectedDatasetID: "analytics",
			expectedAuthType:  driver.OptionValueAuthTypeAppDefaultCredentials,
			expectedLocation:  "US",
		},
		{
			name:                 "quota project parameter",
			uri:                  "bigquery:///my-project-123?OAuthType=0&DatasetId=test&QuotaProject=billing-project",
			expectedProjectID:    "my-project-123",
			expectedDatasetID:    "test",
			expectedAuthType:     driver.OptionValueAuthTypeAppDefaultCredentials,
			expectedQuotaProject: "billing-project",
		},
		{
			name:              "table id parameter",
			uri:               "bigquery:///my-project-123?OAuthType=0&DatasetId=test",
			expectedProjectID: "my-project-123",
			expectedDatasetID: "test",
			expectedAuthType:  driver.OptionValueAuthTypeAppDefaultCredentials,
		},
		{
			name:                        "impersonation parameters",
			uri:                         "bigquery:///my-project-123?OAuthType=0&DatasetId=test&ImpersonateTargetPrincipal=service@example.com&ImpersonateLifetime=3600s",
			expectedProjectID:           "my-project-123",
			expectedDatasetID:           "test",
			expectedAuthType:            driver.OptionValueAuthTypeAppDefaultCredentials,
			expectedImpersonateTarget:   "service@example.com",
			expectedImpersonateLifetime: "3600s",
		},
		{
			name:                         "impersonation delegates parameter",
			uri:                          "bigquery:///my-project-123?OAuthType=0&DatasetId=test&ImpersonateDelegates=delegate1@example.com,delegate2@example.com",
			expectedProjectID:            "my-project-123",
			expectedDatasetID:            "test",
			expectedAuthType:             driver.OptionValueAuthTypeAppDefaultCredentials,
			expectedImpersonateDelegates: "delegate1@example.com,delegate2@example.com",
		},
		{
			name:                      "impersonation scopes parameter",
			uri:                       "bigquery:///my-project-123?OAuthType=0&DatasetId=test&ImpersonateScopes=https://www.googleapis.com/auth/bigquery,https://www.googleapis.com/auth/cloud-platform",
			expectedProjectID:         "my-project-123",
			expectedDatasetID:         "test",
			expectedAuthType:          driver.OptionValueAuthTypeAppDefaultCredentials,
			expectedImpersonateScopes: "https://www.googleapis.com/auth/bigquery,https://www.googleapis.com/auth/cloud-platform",
		},
		{
			name:                         "all impersonation parameters",
			uri:                          "bigquery:///my-project-123?OAuthType=0&DatasetId=test&ImpersonateTargetPrincipal=service@example.com&ImpersonateDelegates=delegate@example.com&ImpersonateScopes=https://www.googleapis.com/auth/bigquery&ImpersonateLifetime=1800s",
			expectedProjectID:            "my-project-123",
			expectedDatasetID:            "test",
			expectedAuthType:             driver.OptionValueAuthTypeAppDefaultCredentials,
			expectedImpersonateTarget:    "service@example.com",
			expectedImpersonateDelegates: "delegate@example.com",
			expectedImpersonateScopes:    "https://www.googleapis.com/auth/bigquery",
			expectedImpersonateLifetime:  "1800s",
		},
		{
			name:                      "all optional parameters",
			uri:                       "bigquery:///my-project-123?OAuthType=0&DatasetId=analytics&Location=EU&QuotaProject=billing&ImpersonateTargetPrincipal=svc@example.com",
			expectedProjectID:         "my-project-123",
			expectedDatasetID:         "analytics",
			expectedAuthType:          driver.OptionValueAuthTypeAppDefaultCredentials,
			expectedLocation:          "EU",
			expectedQuotaProject:      "billing",
			expectedImpersonateTarget: "svc@example.com",
		},
		{
			name:          "missing project id",
			uri:           "bigquery:///?OAuthType=0",
			shouldError:   true,
			errorContains: "project ID is required in URI path",
		},
		{
			name:          "invalid oauth type",
			uri:           "bigquery:///my-project-123?OAuthType=999",
			shouldError:   true,
			errorContains: "invalid OAuthType value",
		},
		{
			name:          "missing auth credentials for service account file",
			uri:           "bigquery:///my-project-123?OAuthType=1",
			shouldError:   true,
			errorContains: "AuthCredentials required for service account authentication",
		},
		{
			name:          "missing auth credentials for service account string",
			uri:           "bigquery:///my-project-123?OAuthType=2",
			shouldError:   true,
			errorContains: "AuthCredentials required for service account authentication",
		},
		{
			name:          "missing oauth credentials",
			uri:           "bigquery:///my-project-123?OAuthType=3&AuthClientId=client",
			shouldError:   true,
			errorContains: "AuthClientId, AuthClientSecret and AuthRefreshToken required for OAuth authentication",
		},
		{
			name:          "invalid scheme",
			uri:           "mysql://localhost/db",
			shouldError:   true,
			errorContains: "invalid BigQuery URI scheme",
		},
		{
			name:          "malformed uri",
			uri:           "bigquery://[invalid",
			shouldError:   true,
			errorContains: "invalid BigQuery URI format",
		},
		{
			name:          "empty project id",
			uri:           "bigquery:///?OAuthType=0",
			shouldError:   true,
			errorContains: "project ID is required in URI path",
		},
		{
			name:          "unknown parameter",
			uri:           "bigquery:///my-project-123?OAuthType=0&UnknownParam=value",
			shouldError:   true,
			errorContains: "unknown parameter 'UnknownParam' in URI",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			params, err := driver.ParseBigQueryURIToParams(tt.uri)

			if tt.shouldError {
				require.ErrorContains(t, err, tt.errorContains)
				return
			}

			require.NoError(t, err, "unexpected error during URI parsing")

			if tt.expectedProjectID != "" {
				assert.Equal(t, tt.expectedProjectID, params[driver.OptionProjectID], "project ID mismatch")
			}

			if tt.expectedDatasetID != "" {
				assert.Equal(t, tt.expectedDatasetID, params[driver.OptionDatasetID], "dataset ID mismatch")
			}

			if tt.expectedAuthType != "" {
				assert.Equal(t, tt.expectedAuthType, params[driver.OptionAuthType], "auth type mismatch")
			}

			if tt.expectedCredentials != "" {
				assert.Equal(t, tt.expectedCredentials, params[driver.OptionAuthCredentials], "credentials mismatch")
			}

			if tt.expectedClientID != "" {
				assert.Equal(t, tt.expectedClientID, params[driver.OptionAuthClientID], "client ID mismatch")
			}

			if tt.expectedClientSecret != "" {
				assert.Equal(t, tt.expectedClientSecret, params[driver.OptionAuthClientSecret], "client secret mismatch")
			}

			if tt.expectedRefreshToken != "" {
				assert.Equal(t, tt.expectedRefreshToken, params[driver.OptionAuthRefreshToken], "refresh token mismatch")
			}

			if tt.expectedLocation != "" {
				assert.Equal(t, tt.expectedLocation, params[driver.OptionLocation], "location mismatch")
			}
			if tt.expectedEndpoint != "" {
				assert.Equal(t, tt.expectedEndpoint, params[driver.OptionEndpoint], "endpoint mismatch")
			}
			if tt.expectedQuotaProject != "" {
				assert.Equal(t, tt.expectedQuotaProject, params[driver.OptionAuthQuotaProject], "quota project mismatch")
			}
			if tt.expectedImpersonateTarget != "" {
				assert.Equal(t, tt.expectedImpersonateTarget, params[driver.OptionImpersonateTargetPrincipal], "impersonate target mismatch")
			}
			if tt.expectedImpersonateLifetime != "" {
				assert.Equal(t, tt.expectedImpersonateLifetime, params[driver.OptionImpersonateLifetime], "impersonate lifetime mismatch")
			}
			if tt.expectedImpersonateDelegates != "" {
				assert.Equal(t, tt.expectedImpersonateDelegates, params[driver.OptionImpersonateDelegates], "impersonate delegates mismatch")
			}
			if tt.expectedImpersonateScopes != "" {
				assert.Equal(t, tt.expectedImpersonateScopes, params[driver.OptionImpersonateScopes], "impersonate scopes mismatch")
			}
		})
	}
}

func (suite *BigQueryTests) TestGetStatistics() {
	// Create a persistent test table (if not exists) to ensure consistent results
	// across test runs despite INFORMATION_SCHEMA staleness
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `
		CREATE TABLE IF NOT EXISTS statistics_test (
			id INT64,
			category STRING,
			name STRING,
			value FLOAT64
		)
	`))
	_, err := suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)

	// Check if table is empty, if so populate it with 300 rows
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `SELECT COUNT(*) FROM statistics_test`))
	countRdr, _, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	suite.Require().True(countRdr.Next())
	count := countRdr.RecordBatch().Column(0).(*array.Int64).Value(0)
	countRdr.Release()

	if count == 0 {
		suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `
			INSERT INTO statistics_test
			SELECT
				row_num as id,
				CASE MOD(row_num, 3) WHEN 0 THEN 'A' WHEN 1 THEN 'B' ELSE 'C' END as category,
				CONCAT('test_', CAST(row_num AS STRING)) as name,
				RAND() * 300 as value
			FROM UNNEST(GENERATE_ARRAY(1, 300)) as row_num
		`))
		_, err = suite.stmt.ExecuteUpdate(suite.ctx)
		suite.Require().NoError(err)
	}

	project := suite.Quirks.Catalog()
	dataset := suite.Quirks.DBSchema()

	statsCnxn, ok := suite.cnxn.(adbc.ConnectionGetStatistics)
	suite.Require().True(ok, "BigQuery must implement ConnectionGetStatistics")

	// Test Get statistics with specific table filter
	tableName := "statistics_test"
	statsRdr, err := statsCnxn.GetStatistics(suite.ctx, &project, &dataset, &tableName, false)
	suite.Require().NoError(err)
	defer statsRdr.Release()

	// Verify schema matches ADBC spec
	suite.True(adbc.GetStatisticsSchema.Equal(statsRdr.Schema()),
		"Schema should match ADBC spec\nexpected: %s\ngot: %s",
		adbc.GetStatisticsSchema, statsRdr.Schema())

	// Read and extract statistics for our table
	var allStats []testutil.Statistic
	for statsRdr.Next() {
		rec := statsRdr.RecordBatch()
		suite.Greater(rec.NumRows(), int64(0), "Should have at least one catalog")
		stats := testutil.ExtractStatisticsForTable(rec, project, dataset, tableName)
		allStats = append(allStats, stats...)
	}
	suite.NoError(statsRdr.Err())

	suite.Greater(len(allStats), 0, "Should find statistics for statistics_test table")

	// Convert to lookup map for easier assertions
	statsMap := testutil.StatisticsToLookupMap(allStats)

	// Row count: We inserted 300 rows
	rowCount, ok := statsMap[int16(6)].StatisticValue.(float64)
	suite.True(ok, "row_count statistic should be present as float64")
	suite.GreaterOrEqual(rowCount, float64(300), "Row count should be at least 300")
	suite.True(statsMap[int16(6)].IsApproximate, "row_count should be approximate (cached)")
	suite.T().Logf("Row count: %.0f (note: may be stale due to INFORMATION_SCHEMA caching)", rowCount)

	// Bytes: Should be > 0, reasonable size for 300 rows with data
	totalLogicalBytes, ok := statsMap[int16(1024)].StatisticValue.(int64)
	suite.True(ok, "total_logical_bytes statistic should be present")
	suite.Greater(totalLogicalBytes, int64(0), "Total logical bytes should be > 0")
	suite.True(statsMap[int16(1024)].IsApproximate, "total_logical_bytes should be approximate (cached)")
	suite.T().Logf("Total logical bytes: %d", totalLogicalBytes)

	// Partition count: Unpartitioned table should have 1 partition
	partitionCount, ok := statsMap[int16(1030)].StatisticValue.(int64)
	suite.True(ok, "partition_count statistic should be present")
	suite.Equal(int64(1), partitionCount, "Unpartitioned table should have partition count of 1")
	suite.False(statsMap[int16(1030)].IsApproximate, "partition_count should be exact (not approximate)")
	suite.T().Logf("Partition count: %d", partitionCount)

	// Check for other BigQuery-specific statistics (may not all be present)
	if totalBillableBytes, ok := statsMap[int16(1025)].StatisticValue.(int64); ok {
		suite.T().Logf("Total billable bytes found: %d", totalBillableBytes)
		suite.GreaterOrEqual(totalBillableBytes, int64(0), "Total billable bytes should be non-negative")
		suite.True(statsMap[int16(1025)].IsApproximate, "total_billable_bytes should be approximate")
	}

	if totalPhysicalBytes, ok := statsMap[int16(1026)].StatisticValue.(int64); ok {
		suite.T().Logf("Total physical bytes found: %d", totalPhysicalBytes)
		suite.GreaterOrEqual(totalPhysicalBytes, int64(0), "Total physical bytes should be non-negative")
		// TABLE_STORAGE stats are always approximate
		suite.True(statsMap[int16(1026)].IsApproximate, "total_physical_bytes should be approximate")
	}

	if activeLogicalBytes, ok := statsMap[int16(1027)].StatisticValue.(int64); ok {
		suite.T().Logf("Active logical bytes found: %d", activeLogicalBytes)
		suite.GreaterOrEqual(activeLogicalBytes, int64(0), "Active logical bytes should be non-negative")
		suite.True(statsMap[int16(1027)].IsApproximate, "active_logical_bytes should be approximate")
	}

	if longTermLogicalBytes, ok := statsMap[int16(1028)].StatisticValue.(int64); ok {
		suite.T().Logf("Long-term logical bytes found: %d", longTermLogicalBytes)
		suite.GreaterOrEqual(longTermLogicalBytes, int64(0), "Long-term logical bytes should be non-negative")
		suite.True(statsMap[int16(1028)].IsApproximate, "long_term_logical_bytes should be approximate")
	}

	if timeTravelPhysicalBytes, ok := statsMap[int16(1029)].StatisticValue.(int64); ok {
		suite.T().Logf("Time travel physical bytes found: %d", timeTravelPhysicalBytes)
		suite.GreaterOrEqual(timeTravelPhysicalBytes, int64(0), "Time travel physical bytes should be non-negative")
		suite.True(statsMap[int16(1029)].IsApproximate, "time_travel_physical_bytes should be approximate")
	}

	if lastModifiedTime, ok := statsMap[int16(1031)].StatisticValue.([]byte); ok {
		suite.T().Logf("Last modified time found: %s", string(lastModifiedTime))
		suite.Greater(len(lastModifiedTime), 0, "Last modified time should not be empty")
		suite.False(statsMap[int16(1031)].IsApproximate, "last_modified_time should be exact")
	}

	// Note: We intentionally don't drop the table to keep it for subsequent test runs,
	// ensuring consistent results despite INFORMATION_SCHEMA caching
}

func (suite *BigQueryTests) TestGetStatisticsHiddenDataset() {
	// INFORMATION_SCHEMA is not supported for hidden datasets; return an empty result but do not blow up
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `
		CREATE SCHEMA IF NOT EXISTS _hidden_test;
	`))
	_, err := suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `
		CREATE TABLE IF NOT EXISTS _hidden_test.statistics_test (
			id INT64
		);
	`))
	_, err = suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)

	rdr, err := suite.cnxn.(adbc.ConnectionGetStatisticsWithContext).GetStatistics(suite.ctx, new(suite.Quirks.Catalog()), new("_hidden_test"), new("statistics_test"), false)
	suite.Require().NoError(err)
	defer rdr.Release()
	for rdr.Next() {
	}
	suite.NoError(rdr.Err())
}

func (suite *BigQueryTests) TestGetStatisticsLakehouseDataset() {
	// 4-part Project.Catalog.Namespace.Table (Lakehouse Iceberg) datasets do not
	// support INFORMATION_SCHEMA queries and use the BigQuery Tables REST API instead.
	// Test against Google Cloud's public Lakehouse Iceberg dataset.
	catalog := "bigquery-public-data"
	dataset := "lakehouse-public-data.austin_bikeshare"
	tableName := "bikeshare_trips"

	statsCnxn, ok := suite.cnxn.(adbc.ConnectionGetStatistics)
	suite.Require().True(ok, "BigQuery must implement ConnectionGetStatistics")

	statsRdr, err := statsCnxn.GetStatistics(suite.ctx, &catalog, &dataset, &tableName, true)
	suite.Require().NoError(err)
	defer statsRdr.Release()

	suite.True(adbc.GetStatisticsSchema.Equal(statsRdr.Schema()),
		"Schema should match ADBC spec\nexpected: %s\ngot: %s",
		adbc.GetStatisticsSchema, statsRdr.Schema())

	var allStats []testutil.Statistic
	for statsRdr.Next() {
		rec := statsRdr.RecordBatch()
		stats := testutil.ExtractStatisticsForTable(rec, catalog, dataset, tableName)
		allStats = append(allStats, stats...)
	}
	suite.Require().NoError(statsRdr.Err())
	suite.Require().NotEmpty(allStats, "Should find statistics for %s.%s.%s", catalog, dataset, tableName)

	statsMap := testutil.StatisticsToLookupMap(allStats)

	lastModifiedStat, ok := statsMap[driver.StatisticLastModifiedTimeKey]
	suite.Require().True(ok, "last_modified_time statistic should be present")
	lastModifiedBytes, ok := lastModifiedStat.StatisticValue.([]byte)
	suite.Require().True(ok, "last_modified_time should be binary")
	_, err = time.Parse(time.RFC3339Nano, string(lastModifiedBytes))
	suite.NoError(err, "last_modified_time should be valid RFC3339Nano")
	suite.False(lastModifiedStat.IsApproximate, "last_modified_time should be exact")

	// BigQuery Tables REST API omits numRows/numBytes for BigLake Iceberg tables;
	// ensure we do not falsely report 0 rows for a non-empty Iceberg table.
	if rowCountStat, hasRowCount := statsMap[int16(adbc.StatisticRowCountKey)]; hasRowCount {
		rowCount, ok := rowCountStat.StatisticValue.(float64)
		suite.True(ok, "row_count statistic should be float64")
		suite.Greater(rowCount, float64(0), "non-empty Iceberg table should not report 0 rows")
	}
}

func (suite *BigQueryTests) TestGetStatisticNames() {
	statsCnxn, ok := suite.cnxn.(adbc.ConnectionGetStatistics)
	suite.Require().True(ok, "BigQuery must implement ConnectionGetStatistics")

	rdr, err := statsCnxn.GetStatisticNames(suite.ctx)
	suite.NoError(err)
	defer rdr.Release()

	suite.True(adbc.GetStatisticNamesSchema.Equal(rdr.Schema()),
		"expected: %s\ngot: %s", adbc.GetStatisticNamesSchema, rdr.Schema())

	// Verify exactly 8 BigQuery-specific rows (keys >= 1024)
	suite.True(rdr.Next())
	rec := rdr.RecordBatch()
	suite.Equal(int64(8), rec.NumRows())
}

func (suite *BigQueryTests) TestOldOptionNames() {
	ctx := context.Background()
	stmtGS := suite.stmt.(adbc.GetSetOptionsWithContext)
	for _, k := range []string{
		"adbc.bigquery.sql.query.max_billing_tier",
		"adbc.bigquery.sql.query.max_bytes_billed",
		"adbc.bigquery.sql.query.job_timeout",
		"adbc.bigquery.sql.query.result_buffer_size",
		"adbc.bigquery.sql.query.prefetch_concurrency",
	} {
		suite.Run("int/"+k, func() {
			expected := int64(12)
			suite.NoError(stmtGS.SetOptionInt(ctx, k, expected))
			v, err := stmtGS.GetOptionInt(ctx, k)
			suite.NoError(err)
			suite.Equal(expected, v)
		})
	}

	type opt struct {
		k, v string
		a    *string
	}

	for _, o := range []opt{
		{k: "adbc.bigquery.sql.query.default_dataset_id", v: "foobar"},
		{k: "adbc.bigquery.sql.query.default_project_id", v: "foobar"},
		{k: "adbc.bigquery.sql.query.destination_table", v: "foobar", a: new(fmt.Sprintf("%s.%s.foobar", suite.Quirks.catalogName, suite.Quirks.schemaName))},
		{k: "adbc.bigquery.sql.query.destination_table", v: "proj.cat.ns.foobar", a: new("proj.cat.ns.foobar")},
		{k: "adbc.bigquery.sql.query.parameter_mode", v: "adbc.bigquery.sql.query.parameter_mode_named", a: new("named")},
		{k: "adbc.bigquery.sql.query.parameter_mode", v: "adbc.bigquery.sql.query.parameter_mode_positional", a: new("positional")},
		{k: "adbc.bigquery.sql.query.create_disposition", v: "CREATE_IF_NEEDED"},
		{k: "adbc.bigquery.sql.query.write_disposition", v: "WRITE_APPEND"},
		{k: "adbc.bigquery.sql.query.disable_query_cache", v: "true"},
		{k: "adbc.bigquery.sql.query.disable_flattened_results", v: "true"},
		{k: "adbc.bigquery.sql.query.allow_large_results", v: "true"},
		{k: "adbc.bigquery.sql.query.priority", v: "BATCH"},
		{k: "adbc.bigquery.sql.query.use_legacy_sql", v: "true"},
		{k: "adbc.bigquery.sql.query.dry_run", v: "true"},
		{k: "adbc.bigquery.sql.query.create_session", v: "true"},
	} {
		suite.Run("string/"+o.k, func() {
			suite.NoError(stmtGS.SetOption(ctx, o.k, o.v))
			v, err := stmtGS.GetOption(ctx, o.k)
			suite.NoError(err)
			expected := o.v
			if o.a != nil {
				expected = *o.a
			}
			suite.Equal(expected, v)
		})
	}

	cnxnGS := suite.cnxn.(adbc.GetSetOptionsWithContext)
	for _, k := range []string{
		"adbc.bigquery.sql.query.result_buffer_size",
		"adbc.bigquery.sql.query.prefetch_concurrency",
	} {
		suite.Run("connection/int/"+k, func() {
			expected := int64(12)
			suite.NoError(cnxnGS.SetOptionInt(ctx, k, expected))
			v, err := cnxnGS.GetOptionInt(ctx, k)
			suite.NoError(err)
			suite.Equal(expected, v)
		})
	}

	for _, o := range []opt{
		{k: "adbc.bigquery.sql.auth_type", v: "adbc.bigquery.sql.auth_type.anonymous", a: new("anonymous")},
		{k: "adbc.bigquery.sql.auth.client_id", v: "client"},
		{k: "adbc.bigquery.sql.auth.quota_project", v: "quota"},
		{k: "adbc.bigquery.sql.impersonate.lifetime", v: "1800s", a: new("30m0s")},
	} {
		suite.Run("connection/string/"+o.k, func() {
			suite.NoError(cnxnGS.SetOption(ctx, o.k, o.v))
			v, err := cnxnGS.GetOption(ctx, o.k)
			suite.NoError(err)
			expected := o.v
			if o.a != nil {
				expected = *o.a
			}
			suite.Equal(expected, v)
		})
	}

	for _, o := range []opt{
		{k: "adbc.bigquery.sql.auth_credentials", v: "credentials"},
		{k: "adbc.bigquery.sql.auth.client_secret", v: "secret"},
		{k: "adbc.bigquery.sql.auth.refresh_token", v: "token"},
	} {
		suite.Run("connection/writeonly/"+o.k, func() {
			suite.NoError(cnxnGS.SetOption(ctx, o.k, o.v))
			_, err := cnxnGS.GetOption(ctx, o.k)
			var adbcErr adbc.Error
			suite.Require().ErrorAs(err, &adbcErr)
			suite.Equal(adbc.StatusNotFound, adbcErr.Code)
		})
	}

	for _, o := range []opt{
		{k: "adbc.bigquery.sql.project_id", a: new(suite.Quirks.catalogName)},
		{k: "adbc.bigquery.sql.dataset_id", a: new(suite.Quirks.schemaName)},
	} {
		suite.Run("connection/get/"+o.k, func() {
			v, err := cnxnGS.GetOption(ctx, o.k)
			suite.NoError(err)
			suite.Equal(*o.a, v)

			stmtVal, err := stmtGS.GetOption(ctx, o.k)
			suite.NoError(err)
			suite.Equal(*o.a, stmtVal)
		})
	}

	db, err := suite.driver.NewDatabaseWithContext(ctx, nil)
	suite.Require().NoError(err)
	defer testutil.CheckedCloseWithContext(suite.T(), db, ctx)
	dbGS := db.(adbc.GetSetOptionsWithContext)

	for _, o := range []opt{
		{k: "adbc.bigquery.sql.auth_type", v: "adbc.bigquery.sql.auth_type.anonymous", a: new("anonymous")},
		{k: "adbc.bigquery.sql.auth.client_id", v: "client"},
		{k: "adbc.bigquery.sql.auth.quota_project", v: "quota"},
		{k: "adbc.bigquery.sql.location", v: "US"},
		{k: "adbc.bigquery.sql.project_id", v: "project"},
		{k: "adbc.bigquery.sql.dataset_id", v: "dataset"},
		{k: "adbc.bigquery.sql.endpoint", v: "bigquery.googleapis.com:443"},
		{k: "adbc.bigquery.sql.storage_endpoint", v: "storage.googleapis.com:443"},
		{k: "adbc.bigquery.sql.impersonate.lifetime", v: "1800s", a: new("30m0s")},
	} {
		suite.Run("database/string/"+o.k, func() {
			suite.NoError(dbGS.SetOption(ctx, o.k, o.v))
			v, err := dbGS.GetOption(ctx, o.k)
			suite.NoError(err)
			expected := o.v
			if o.a != nil {
				expected = *o.a
			}
			suite.Equal(expected, v)
		})
	}

	for _, o := range []opt{
		{k: "adbc.bigquery.sql.auth_credentials", v: "credentials"},
		{k: "adbc.bigquery.sql.auth.client_secret", v: "secret"},
		{k: "adbc.bigquery.sql.auth.refresh_token", v: "token"},
	} {
		suite.Run("database/writeonly/"+o.k, func() {
			suite.NoError(dbGS.SetOption(ctx, o.k, o.v))
			_, err := dbGS.GetOption(ctx, o.k)
			var adbcErr adbc.Error
			suite.Require().ErrorAs(err, &adbcErr)
			suite.Equal(adbc.StatusNotFound, adbcErr.Code)
		})
	}
}

func (suite *BigQueryTests) TestUserJob403() {
	// Create an anonymous dataset implicitly by running a query, then try
	// to list tables from another user - this generates a 403 but this
	// should not cause the whole operation to error
	targetPrincipal, ok := os.LookupEnv("BIGQUERY_IMPERSONATE_TARGET_PRINCIPAL")
	if !ok || targetPrincipal == "" {
		suite.T().Skip("BIGQUERY_IMPERSONATE_TARGET_PRINCIPAL not set, skipping impersonation test")
	}

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "SELECT 42"))
	rdr, _, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	ctx := context.Background()
	options := maps.Clone(suite.Quirks.DatabaseOptions())
	options["bigquery.auth.credentials_type"] = "impersonated_service_account"
	options["bigquery.impersonate.target_principal"] = targetPrincipal
	options["bigquery.impersonate.scopes"] = "https://www.googleapis.com/auth/cloud-platform"

	db, err := suite.driver.NewDatabaseWithContext(ctx, options)
	suite.Require().NoError(err)
	defer testutil.CheckedCloseWithContext(suite.T(), db, context.Background())

	handler := slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
		AddSource: true,
		Level:     slog.LevelDebug,
	})
	logger := slog.New(handler)
	db.(adbc.DatabaseLogging).SetLogger(logger)

	cnxn, err := db.Open(ctx)
	suite.Require().NoError(err)
	defer testutil.CheckedCloseWithContext(suite.T(), cnxn, context.Background())

	obj, err := cnxn.GetObjects(ctx, adbc.ObjectDepthTables, &suite.Quirks.catalogName, nil, nil, nil, nil)
	suite.Require().NoError(err)
	defer obj.Release()
	for obj.Next() {
	}
	suite.NoError(obj.Err())
}

// GetObjects lists the tables of cached query results and of a user's hidden
// datasets, unless the skip options leave them out.
func (suite *BigQueryTests) TestMetadataGetObjectsSkipOptions() {
	ctx := suite.ctx
	client := suite.Quirks.client
	schema := bigquery.Schema{{Name: "id", Type: bigquery.IntegerFieldType}}

	suite.Require().NoError(client.Dataset(suite.Quirks.schemaName).Table("skip_options").Create(ctx, &bigquery.TableMetadata{Schema: schema}))
	userTable := suite.Quirks.schemaName + ".skip_options"

	// A user's hidden dataset, with a table named like a query result table.
	hidden := "_" + suite.Quirks.schemaName
	suite.Require().NoError(client.Dataset(hidden).Create(ctx, nil))
	defer func() {
		suite.NoError(client.Dataset(hidden).DeleteWithContents(context.Background()))
	}()
	suite.Require().NoError(client.Dataset(hidden).Table("anon_kept").Create(ctx, &bigquery.TableMetadata{Schema: schema}))
	hiddenTable := hidden + ".anon_kept"

	// BigQuery caches a query's result in a table of a hidden dataset.
	job, err := client.Query("SELECT 42").Run(ctx)
	suite.Require().NoError(err)
	status, err := job.Wait(ctx)
	suite.Require().NoError(err)
	suite.Require().NoError(status.Err())
	config, err := job.Config()
	suite.Require().NoError(err)
	result := config.(*bigquery.QueryConfig).Dst
	suite.Require().NotNil(result, "the query has no destination table")
	suite.Require().Regexp(`^_[0-9a-f]{40}$`, result.DatasetID)
	suite.Require().True(strings.HasPrefix(result.TableID, "anon"), "query result table %s", result.TableID)
	resultTable := result.DatasetID + "." + result.TableID

	for _, tc := range []struct {
		option string
		want   []string
	}{
		{"", []string{userTable, hiddenTable, resultTable}},
		{driver.OptionSkipQueryResultTables, []string{userTable, hiddenTable}},
		{driver.OptionSkipHiddenDatasets, []string{userTable}},
	} {
		suite.Run(tc.option, func() {
			options := maps.Clone(suite.Quirks.DatabaseOptions())
			if tc.option != "" {
				options[tc.option] = adbc.OptionValueEnabled
			}
			db, err := suite.driver.NewDatabaseWithContext(ctx, options)
			suite.Require().NoError(err)
			defer testutil.CheckedCloseWithContext(suite.T(), db, context.Background())
			cnxn, err := db.Open(ctx)
			suite.Require().NoError(err)
			defer testutil.CheckedCloseWithContext(suite.T(), cnxn, context.Background())

			var got []string
			for _, ref := range []*bigquery.Table{
				client.Dataset(suite.Quirks.schemaName).Table("skip_options"),
				client.Dataset(hidden).Table("anon_kept"),
				result,
			} {
				got = append(got, suite.listedTables(cnxn, ref.DatasetID, ref.TableID)...)
			}
			suite.Equal(tc.want, got)
		})
	}
}

// listedTables returns "dataset.table" for each table GetObjects lists in
// the given dataset with the given name. "_" in either name is a wildcard
// to GetObjects, so other names it matches are left out.
func (suite *BigQueryTests) listedTables(cnxn adbc.ConnectionWithContext, dataset string, table string) []string {
	rdr, err := cnxn.GetObjects(suite.ctx, adbc.ObjectDepthTables, &suite.Quirks.catalogName, &dataset, &table, nil, nil)
	suite.Require().NoError(err)
	defer rdr.Release()

	var got []string
	for rdr.Next() {
		rec := rdr.RecordBatch()
		schemasList := rec.Column(1).(*array.List)
		schemas := schemasList.ListValues().(*array.Struct)
		schemaNames := schemas.Field(0).(*array.String)
		tablesList := schemas.Field(1).(*array.List)
		tableNames := tablesList.ListValues().(*array.Struct).Field(0).(*array.String)
		for row := range int(rec.NumRows()) {
			schemaStart, schemaEnd := schemasList.ValueOffsets(row)
			for s := int(schemaStart); s < int(schemaEnd); s++ {
				tableStart, tableEnd := tablesList.ValueOffsets(s)
				for t := int(tableStart); t < int(tableEnd); t++ {
					if schemaNames.Value(s) == dataset && tableNames.Value(t) == table {
						got = append(got, dataset+"."+table)
					}
				}
			}
		}
	}
	suite.Require().NoError(rdr.Err())
	return got
}

func (suite *BigQueryTests) TestCleanUpOldDatasets() {
	// Best-effort clean up of old datasets
	ctx := context.Background()
	datasets := suite.Quirks.client.Datasets(ctx)
	for {
		ds, err := datasets.Next()
		if err == iterator.Done {
			break
		} else if err != nil {
			suite.T().Logf("Error listing datasets: %v", err)
			break
		}

		if !strings.HasPrefix(ds.DatasetID, "ADBC_TESTING_") {
			continue
		}

		meta, err := ds.Metadata(ctx)
		if err != nil {
			suite.T().Logf("Error getting metadata for dataset %s: %v", ds.DatasetID, err)
			continue
		}

		if meta.CreationTime.Before(time.Now().Add(-24 * time.Hour)) {
			suite.T().Logf("Deleting old test dataset: %s", ds.DatasetID)
			err = ds.DeleteWithContents(ctx)
			if err != nil {
				suite.T().Logf("Error deleting dataset %s: %v", ds.DatasetID, err)
			}
		}
	}
}

func TestOldOptionNamesURI(t *testing.T) {
	params, err := driver.ParseBigQueryURIToParams("bigquery:///project?OAuthType=3&AuthClientId=client&AuthClientSecret=secret&AuthRefreshToken=token&DatasetId=dataset&Location=US&QuotaProject=quota&ImpersonateTargetPrincipal=svc@example.com&ImpersonateDelegates=delegate@example.com&ImpersonateScopes=scope&ImpersonateLifetime=1800s")
	require.NoError(t, err)

	assert.Equal(t, "project", params[driver.OptionProjectID])
	assert.Equal(t, driver.OptionValueAuthTypeUserAuthentication, params[driver.OptionAuthType])
	assert.Equal(t, "client", params[driver.OptionAuthClientID])
	assert.Equal(t, "secret", params[driver.OptionAuthClientSecret])
	assert.Equal(t, "token", params[driver.OptionAuthRefreshToken])
	assert.Equal(t, "dataset", params[driver.OptionDatasetID])
	assert.Equal(t, "US", params[driver.OptionLocation])
	assert.Equal(t, "quota", params[driver.OptionAuthQuotaProject])
	assert.Equal(t, "svc@example.com", params[driver.OptionImpersonateTargetPrincipal])
	assert.Equal(t, "delegate@example.com", params[driver.OptionImpersonateDelegates])
	assert.Equal(t, "scope", params[driver.OptionImpersonateScopes])
	assert.Equal(t, "1800s", params[driver.OptionImpersonateLifetime])

	for _, oldKey := range []string{
		"adbc.bigquery.sql.project_id",
		"adbc.bigquery.sql.auth_type",
		"adbc.bigquery.sql.auth.client_id",
		"adbc.bigquery.sql.auth.client_secret",
		"adbc.bigquery.sql.auth.refresh_token",
		"adbc.bigquery.sql.dataset_id",
		"adbc.bigquery.sql.location",
		"adbc.bigquery.sql.auth.quota_project",
		"adbc.bigquery.sql.impersonate.target_principal",
		"adbc.bigquery.sql.impersonate.delegates",
		"adbc.bigquery.sql.impersonate.scopes",
		"adbc.bigquery.sql.impersonate.lifetime",
	} {
		assert.NotContains(t, params, oldKey)
	}
}

// BigQueryImpersonatedTests runs tests that impersonate a service account
// which doesn't have readSessionUser.
type BigQueryImpersonatedTests struct {
	suite.Suite

	Quirks *BigQueryQuirks

	ctx    context.Context
	driver driverbase.DriverWithContext
	db     adbc.DatabaseWithContext
	cnxn   adbc.ConnectionWithContext
	stmt   adbc.StatementWithContext
}

func (suite *BigQueryImpersonatedTests) SetupTest() {
	// Ensure we return a proper error when we try to create a read
	// session without the permission.
	targetPrincipal, ok := os.LookupEnv("BIGQUERY_IMPERSONATE_TARGET_PRINCIPAL")
	if !ok || targetPrincipal == "" {
		suite.T().Skip("BIGQUERY_IMPERSONATE_TARGET_PRINCIPAL not set, skipping impersonation test")
	}

	options := maps.Clone(suite.Quirks.DatabaseOptions())
	options["bigquery.auth.credentials_type"] = "impersonated_service_account"
	options["bigquery.impersonate.target_principal"] = targetPrincipal
	options["bigquery.impersonate.scopes"] = "https://www.googleapis.com/auth/cloud-platform"

	var err error
	suite.ctx = context.Background()
	suite.driver = suite.Quirks.SetupDriver(suite.T())
	suite.db, err = suite.driver.NewDatabaseWithContext(suite.ctx, options)
	suite.NoError(err)

	handler := slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
		AddSource: true,
		Level:     slog.LevelDebug,
	})
	logger := slog.New(handler)
	suite.db.(adbc.DatabaseLogging).SetLogger(logger)

	suite.cnxn, err = suite.db.Open(suite.ctx)
	suite.NoError(err)
	suite.stmt, err = suite.cnxn.NewStatement(suite.ctx)
	suite.NoError(err)
}

func (suite *BigQueryImpersonatedTests) TearDownTest() {
	if suite.stmt != nil {
		suite.NoError(suite.stmt.Close(suite.ctx))
	}
	if suite.cnxn != nil {
		suite.NoError(suite.cnxn.Close(suite.ctx))
	}
	suite.Quirks.TearDownDriver(suite.T(), suite.driver)
	suite.cnxn = nil
	if suite.db != nil {
		suite.NoError(suite.db.Close(suite.ctx))
	}
	suite.db = nil
	suite.driver = nil
}

func (suite *BigQueryImpersonatedTests) TestImpersonation() {
	// will fail as this service account doesn't have permissions
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "SELECT 42"))
	_, _, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.ErrorContains(err, "Could not read Arrow query results: (PermissionDenied) request failed: the user does not have 'bigquery.readsessions.create' permission")
	suite.ErrorContains(err, "Arrow reader requires roles/bigquery.readSessionUser, see https://github.com/apache/arrow-adbc/issues/3282")
}

func (suite *BigQueryImpersonatedTests) TestJobCreationOptionalNoReadSessionUser() {
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "SELECT 42 AS THEANSWER"))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, "bigquery.query.job_creation_mode", "optional"))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.Equal(-1, rdr.Schema().Metadata().FindKey("BIGQUERY:job_creation_reason"))

	suite.EqualValues(1, n)
	suite.True(rdr.Next())
	result := rdr.RecordBatch()

	expectedSchema := arrow.NewSchema([]arrow.Field{
		{
			Name: "THEANSWER", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
	}, nil)
	expected := testutil.RecordFromJSON(suite.T(), suite.Quirks.Alloc(), expectedSchema, `[{"THEANSWER": 42}]`)
	defer expected.Release()
	suite.Truef(array.RecordEqual(expected, result), "expected: %s\ngot: %s", expected, result)
	suite.False(rdr.Next())
	suite.Require().NoError(rdr.Err())
}

func (suite *BigQueryImpersonatedTests) TestJobCreationOptionalNoReadSessionUserFallback() {
	// The fallback uses a read stream, which we have been informed should not require readSessionUser - make sure it actually works
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "SELECT * FROM `bigquery-public-data`.google_books_ngrams_2020.eng_fiction_1 LIMIT 5000"))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, "bigquery.query.job_creation_mode", "optional"))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	expectedSchema := arrow.NewSchema([]arrow.Field{
		{Name: "term", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "term_frequency", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "document_frequency", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "tokens", Type: arrow.ListOf(arrow.BinaryTypes.String), Nullable: false},
		{Name: "has_tag", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
		{Name: "years", Type: arrow.ListOf(arrow.StructOf([]arrow.Field{
			{Name: "year", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
			{Name: "term_frequency", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
			{Name: "document_frequency", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		}...)), Nullable: false},
	}, nil)

	reason, ok := rdr.Schema().Metadata().GetValue("BIGQUERY:job_creation_reason")
	suite.True(ok)
	suite.T().Log("job creation reason:", reason)
	suite.NotEmpty(reason)

	// We don't know how many rows are in the stream when we fall back
	suite.EqualValues(-1, n)
	nrows := 0
	for rdr.Next() {
		suite.Truef(expectedSchema.Equal(rdr.RecordBatch().Schema()), "expected: %s\ngot: %s", expectedSchema, rdr.Schema())
		nrows += int(rdr.RecordBatch().NumRows())
	}
	suite.Equal(5000, nrows)
	suite.Require().NoError(rdr.Err())
}

func (suite *BigQueryTests) TestPartitionsSchemaAndRows() {
	const rowCount = 10000
	query := `SELECT i, JSON '{"value":1}' AS json_value,
		ST_GEOGPOINT(1, 2) AS geography_value,
		STRUCT(JSON '{"value":1}' AS json_value,
			[ST_GEOGPOINT(1, 2)] AS geography_values) AS nested_value,
		[JSON '{"value":1}'] AS json_values
		FROM UNNEST(GENERATE_ARRAY(1, 10000)) AS i`
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, query))
	options := suite.stmt.(adbc.GetSetOptionsWithContext)
	suite.Require().NoError(options.SetOptionInt(suite.ctx, driver.OptionQueryPartitionsMaxStreams, 2))
	suite.Require().NoError(options.SetOptionInt(suite.ctx, driver.OptionQueryPartitionsTargetRowsPerStream, rowCount/2))
	schema, partitions, rows, err := suite.stmt.ExecutePartitions(suite.ctx)
	suite.Require().NoError(err)
	suite.EqualValues(rowCount, rows)
	suite.Require().NotEmpty(partitions.PartitionIDs)
	suite.LessOrEqual(partitions.NumPartitions, uint64(2))
	suite.EqualValues(len(partitions.PartitionIDs), partitions.NumPartitions)

	jsonExtension := schema.Field(1).Type.(arrow.ExtensionType).ExtensionName()
	suite.Equal("arrow.json", jsonExtension)
	geoExtension, _ := schema.Field(2).Metadata.GetValue("ARROW:extension:name")
	suite.Equal("geoarrow.wkt", geoExtension)
	nested := schema.Field(3).Type.(*arrow.StructType)
	nestedJSON := nested.Field(0).Type.(arrow.ExtensionType).ExtensionName()
	suite.Equal("arrow.json", nestedJSON)
	nestedGeo, _ := nested.Field(1).Type.(*arrow.ListType).ElemField().Metadata.GetValue("ARROW:extension:name")
	suite.Equal("geoarrow.wkt", nestedGeo)
	listJSON := schema.Field(4).Type.(*arrow.ListType).Elem().(arrow.ExtensionType).ExtensionName()
	suite.Equal("arrow.json", listJSON)

	other, err := suite.db.Open(suite.ctx)
	suite.Require().NoError(err)
	defer testutil.CheckedCloseWithContext(suite.T(), other, suite.ctx)
	seen := make(map[int64]bool, rowCount)
	for _, partition := range partitions.PartitionIDs {
		rdr, err := other.ReadPartition(suite.ctx, partition)
		suite.Require().NoError(err)
		func() {
			defer rdr.Release()
			for rdr.Next() {
				record := rdr.RecordBatch()
				ids := record.Column(0).(*array.Int64)
				for i := range int(record.NumRows()) {
					id := ids.Value(i)
					suite.False(seen[id], "duplicate row %d", id)
					seen[id] = true
					suite.Equal(`{"value":1}`, record.Column(1).ValueStr(i))
					suite.Equal("POINT(1 2)", record.Column(2).(*array.String).Value(i))
				}
			}
			suite.NoError(rdr.Err())
		}()
	}
	suite.Len(seen, rowCount)
	for i := int64(1); i <= rowCount; i++ {
		suite.True(seen[i], "missing row %d", i)
	}
}

func (suite *BigQueryTests) TestPartitionsEmpty() {
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "SELECT i FROM UNNEST(ARRAY<INT64>[]) AS i"))
	schema, partitions, rows, err := suite.stmt.ExecutePartitions(suite.ctx)
	suite.Require().NoError(err)
	suite.Zero(rows)
	suite.Require().NotNil(schema)
	suite.Require().Equal(1, schema.NumFields())
	suite.Equal("i", schema.Field(0).Name)
	suite.Equal(arrow.PrimitiveTypes.Int64, schema.Field(0).Type)
	suite.Zero(partitions.NumPartitions)
	suite.Empty(partitions.PartitionIDs)
}
