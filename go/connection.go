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
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"cloud.google.com/go/bigquery"
	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"golang.org/x/oauth2"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/impersonate"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type connectionImpl struct {
	driverbase.ConnectionImplBase

	authType        string
	credentialsType option.CredentialsType
	credentials     string
	clientID        string
	clientSecret    string
	refreshToken    string
	accessToken     string
	quotaProject    string

	impersonateTargetPrincipal string
	impersonateDelegates       []string
	impersonateScopes          []string
	impersonateLifetime        time.Duration
	impersonateSubject         string

	// the default location to use for all BigQuery requests
	location string
	// catalog is the same as the project id in BigQuery
	catalog string
	// dbSchema is the same as the dataset id in BigQuery
	dbSchema string
	// endpoint is the custom BigQuery API endpoint
	endpoint        string
	storageEndpoint string

	sessionID *string

	resultRecordBufferSize int
	prefetchConcurrency    int

	queryDefaults queryDefaults

	bulkIngestMethod      string
	bulkIngestCompression string

	customUserAgent string

	skipHiddenDatasets    bool
	skipQueryResultTables bool

	// tableMetadataLimit bounds the tables.get calls this connection makes at
	// once; see tableMetadataConcurrency.
	tableMetadataLimit *semaphore.Weighted

	client             *bigquery.Client
	storageAuthOptions []option.ClientOption
}

func (c *connectionImpl) GetCatalogs(ctx context.Context, catalogFilter *string) ([]string, error) {
	catalogPattern, err := driverbase.PatternToRegexp(catalogFilter)
	if err != nil {
		return nil, err
	}
	if catalogPattern == nil {
		catalogPattern = driverbase.AcceptAll
	}

	// Connections to BQ are scoped to a particular Project, which corresponds to catalog-level namespacing.
	// TODO: Consider enumerating projects with ResourceManager API, but this may not be "idiomatic" usage.
	project := c.client.Project()
	res := make([]string, 0)
	if catalogPattern.MatchString(project) {
		res = append(res, project)
	}

	return res, nil
}

func (c *connectionImpl) GetDBSchemasForCatalog(ctx context.Context, catalog string, schemaFilter *string) ([]string, error) {
	schemaPattern, err := driverbase.PatternToRegexp(schemaFilter)
	if err != nil {
		return nil, err
	}
	if schemaPattern == nil {
		schemaPattern = driverbase.AcceptAll
	}

	it := c.client.Datasets(ctx)
	it.ProjectID = catalog
	it.ListHidden = !c.skipHiddenDatasets

	res := make([]string, 0)
	for {
		ds, err := it.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, errToAdbcErr(adbc.StatusInternal, err, "list datasets in %s", catalog)
		}
		if schemaPattern.MatchString(ds.DatasetID) {
			res = append(res, ds.DatasetID)
		}
	}

	return res, nil
}

func (c *connectionImpl) GetTablesForDBSchema(ctx context.Context, catalog string, schema string, tableFilter *string, columnFilter *string, _ []string, includeColumns bool) ([]driverbase.TableInfo, error) {
	tablePattern, err := driverbase.PatternToRegexp(tableFilter)
	if err != nil {
		return nil, err
	}
	if tablePattern == nil {
		tablePattern = driverbase.AcceptAll
	}

	it := c.client.DatasetInProject(catalog, schema).Tables(ctx)

	tables := make([]*bigquery.Table, 0)
	for {
		table, err := it.Next()
		if apiErr, ok := errors.AsType[*googleapi.Error](err); ok && apiErr.Code == http.StatusNotFound {
			// TOC/TOU - skip, don't error
			return []driverbase.TableInfo{}, nil
		}
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, errToAdbcErr(adbc.StatusInternal, err, "list tables in %s.%s", catalog, schema)
		}
		if c.skipQueryResultTables && isQueryResultTable(schema, table.TableID) {
			continue
		}
		if tablePattern.MatchString(table.TableID) {
			tables = append(tables, table)
		}
	}

	var columnPattern *regexp.Regexp
	if includeColumns {
		columnPattern, err = driverbase.PatternToRegexp(columnFilter)
		if err != nil {
			return nil, err
		}
		if columnPattern == nil {
			columnPattern = driverbase.AcceptAll
		}
	}

	return getTableInfos(ctx, c.tableMetadataLimit, catalog, schema, tables, func(ctx context.Context, table *bigquery.Table) (*driverbase.TableInfo, error) {
		md, err := table.Metadata(ctx, bigquery.WithMetadataView(bigquery.BasicMetadataView))
		if err != nil {
			if isInaccessibleTable(err) {
				return nil, nil
			}
			return nil, errToAdbcErr(adbc.StatusInternal, err, "get table metadata for %s.%s.%s", catalog, schema, table.TableID)
		}
		info, err := tableInfoFromMetadata(catalog, schema, table.TableID, md, columnPattern)
		if err != nil {
			return nil, err
		}
		return &info, nil
	})
}

// tableInfoFromMetadata converts a table's metadata. columnPattern selects the
// columns to include; nil includes none.
func tableInfoFromMetadata(catalog string, schema string, tableID string, md *bigquery.TableMetadata, columnPattern *regexp.Regexp) (driverbase.TableInfo, error) {
	var constraints []driverbase.ConstraintInfo
	if md.TableConstraints != nil {
		constraints = make([]driverbase.ConstraintInfo, 0)
		if md.TableConstraints.PrimaryKey != nil {
			constraints = append(constraints, driverbase.ConstraintInfo{
				// BigQuery Primary Keys are unnamed
				ConstraintType:        driverbase.PrimaryKey,
				ConstraintColumnNames: driverbase.RequiredList(md.TableConstraints.PrimaryKey.Columns),
			})
		}

		for _, fk := range md.TableConstraints.ForeignKeys {
			var columnUsage []driverbase.ConstraintColumnUsage
			columnNames := make([]string, len(fk.ColumnReferences))
			if len(fk.ColumnReferences) > 0 {
				columnUsage = make([]driverbase.ConstraintColumnUsage, len(fk.ColumnReferences))
			}
			for i, ref := range fk.ColumnReferences {
				columnNames[i] = ref.ReferencingColumn
				columnUsage[i] = driverbase.ConstraintColumnUsage{
					ForeignKeyCatalog:  new(fk.ReferencedTable.ProjectID),
					ForeignKeyDbSchema: new(fk.ReferencedTable.DatasetID),
					ForeignKeyTable:    fk.ReferencedTable.TableID,
					ForeignKeyColumn:   ref.ReferencedColumn,
				}
			}
			constraints = append(constraints, driverbase.ConstraintInfo{
				ConstraintName:        new(fk.Name),
				ConstraintType:        driverbase.ForeignKey,
				ConstraintColumnNames: columnNames,
				ConstraintColumnUsage: columnUsage,
			})
		}
	}

	var columns []driverbase.ColumnInfo
	if columnPattern != nil {
		columns = make([]driverbase.ColumnInfo, 0)
		for pos, fieldschema := range md.Schema {
			if columnPattern.MatchString(fieldschema.Name) {
				xdbcIsNullable := "YES"
				xdbcNullable := int16(1)
				if fieldschema.Required {
					xdbcIsNullable = "NO"
					xdbcNullable = 0
				}

				xdbcColumnSize := fieldschema.MaxLength
				if xdbcColumnSize == 0 {
					xdbcColumnSize = fieldschema.Precision
				}

				var xdbcCharOctetLength int32
				if fieldschema.Type == bigquery.BytesFieldType {
					xdbcCharOctetLength = int32(fieldschema.MaxLength)
				}

				field, err := buildField(fieldschema, 0)
				if err != nil {
					return driverbase.TableInfo{}, err
				}
				xdbcDataType := driverbase.ToXdbcDataType(field.Type)

				columns = append(columns, driverbase.ColumnInfo{
					ColumnName:          fieldschema.Name,
					OrdinalPosition:     new(int32(pos + 1)),
					Remarks:             new(fieldschema.Description),
					XdbcDataType:        new(int16(field.Type.ID())),
					XdbcTypeName:        new(string(fieldschema.Type)),
					XdbcNullable:        new(xdbcNullable),
					XdbcSqlDataType:     new(int16(xdbcDataType)),
					XdbcIsNullable:      new(xdbcIsNullable),
					XdbcDecimalDigits:   new(int16(fieldschema.Scale)),
					XdbcColumnSize:      new(int32(xdbcColumnSize)),
					XdbcCharOctetLength: new(xdbcCharOctetLength),
					XdbcScopeCatalog:    new(catalog),
					XdbcScopeSchema:     new(schema),
					XdbcScopeTable:      new(tableID),
				})
			}
		}
	}

	return driverbase.TableInfo{
		TableName:        tableID,
		TableType:        canonicalTableType(string(md.Type)),
		TableConstraints: constraints,
		TableColumns:     columns,
	}, nil
}

// tableMetadataConcurrency bounds the tables.get calls a connection makes at
// once, across all the datasets GetObjects lists in parallel. That keeps the
// request rate near tableMetadataConcurrency per call latency, under BigQuery's
// per-user, per-method API limit; the client retries rate-limited calls.
const tableMetadataConcurrency = 8

// getTableInfos calls get for each table concurrently, since tables.list
// returns neither a table's type nor its constraints or columns. limit, shared
// by all of a connection's calls, bounds the get calls in flight. The result
// keeps the order of tables and leaves out the tables for which get returns
// nil.
func getTableInfos(ctx context.Context, limit *semaphore.Weighted, catalog string, schema string, tables []*bigquery.Table, get func(context.Context, *bigquery.Table) (*driverbase.TableInfo, error)) ([]driverbase.TableInfo, error) {
	infos := make([]*driverbase.TableInfo, len(tables))
	g, gctx := errgroup.WithContext(ctx)
	for i, table := range tables {
		// Take the permit before starting a worker, so that a listing waiting
		// for one parks only this goroutine, not a worker per table. Acquire
		// fails once a call has failed or the caller has cancelled.
		if err := limit.Acquire(gctx, 1); err != nil {
			break
		}
		g.Go(func() error {
			defer limit.Release(1)
			info, err := get(gctx, table)
			if err != nil {
				return err
			}
			infos[i] = info
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	// The loop stops early when the caller cancels, even if no call reported
	// it, so the remaining tables have no metadata.
	if err := ctx.Err(); err != nil {
		return nil, errToAdbcErr(adbc.StatusCancelled, err, "get table metadata for %s.%s", catalog, schema)
	}
	res := make([]driverbase.TableInfo, 0, len(tables))
	for _, info := range infos {
		if info != nil {
			res = append(res, *info)
		}
	}
	return res, nil
}

// queryResultDataset matches the names BigQuery gives the hidden datasets that
// hold cached query results: an underscore and 40 hex digits.
var queryResultDataset = regexp.MustCompile(`^_[0-9a-f]{40}$`)

// isQueryResultTable reports whether a table holds cached query results:
// BigQuery names those tables "anon…" and keeps them in datasets that
// queryResultDataset matches. A table in any other dataset, including a user's
// hidden dataset, is not a query result table.
func isQueryResultTable(dataset string, table string) bool {
	return queryResultDataset.MatchString(dataset) && strings.HasPrefix(table, "anon")
}

// isInaccessibleTable reports whether a tables.get error lets the listing skip
// the table instead of failing: a 403 accessDenied, which BigQuery answers for
// a table the caller may not read (such as "User does not have permission to
// access results of another user's job"), or a 404 for a table deleted after
// tables.list listed it. Any other error, including a 403 for an exceeded
// quota, fails the listing rather than leaving out a readable table.
func isInaccessibleTable(err error) bool {
	apiErr, ok := errors.AsType[*googleapi.Error](err)
	if !ok {
		return false
	}
	switch apiErr.Code {
	case http.StatusNotFound:
		return true
	case http.StatusForbidden:
		return len(apiErr.Errors) > 0 && apiErr.Errors[0].Reason == "accessDenied"
	default:
		return false
	}
}

type bigQueryTokenResponse struct {
	AccessToken      string `json:"access_token"`
	ExpiresIn        int    `json:"expires_in"`
	Scope            string `json:"scope"`
	TokenType        string `json:"token_type"`
	Error            string `json:"error"`
	ErrorDescription string `json:"error_description"`
	ErrorURI         string `json:"error_uri"`
}

// GetCurrentCatalog implements driverbase.CurrentNamespacer.
func (c *connectionImpl) GetCurrentCatalog(ctx context.Context) (string, error) {
	return c.catalog, nil
}

// GetCurrentDbSchema implements driverbase.CurrentNamespacer.
func (c *connectionImpl) GetCurrentDbSchema(ctx context.Context) (string, error) {
	return c.dbSchema, nil
}

// SetCurrentCatalog implements driverbase.CurrentNamespacer.
func (c *connectionImpl) SetCurrentCatalog(ctx context.Context, value string) error {
	if value == "" || strings.TrimSpace(value) != value || value == bigquery.DetectProjectID {
		return adbc.Error{
			Code: adbc.StatusInvalidArgument,
			Msg:  fmt.Sprintf("[bq] invalid catalog name %q", value),
		}
	}
	// Update the default data catalog without recreating c.client so the
	// connection preserves its original job/billing project and active handles.
	c.catalog = value
	return nil
}

// SetCurrentDbSchema implements driverbase.CurrentNamespacer.
func (c *connectionImpl) SetCurrentDbSchema(ctx context.Context, value string) error {
	sanitized, err := sanitizeDataset(value)
	if err != nil {
		return err
	}
	c.dbSchema = sanitized
	// Check that the dataset exists
	if _, err := c.client.DatasetInProject(c.catalog, c.dbSchema).Metadata(ctx); err != nil {
		return errToAdbcErr(adbc.StatusInvalidArgument, err, "set current db schema to %s", quoteIdentifier(value))
	}
	return nil
}

// ListTableTypes implements driverbase.TableTypeLister.
func (c *connectionImpl) ListTableTypes(ctx context.Context) ([]string, error) {
	return []string{
		string(bigquery.RegularTable),
		string(bigquery.ViewTable),
		string(bigquery.ExternalTable),
		canonicalTableType(string(bigquery.MaterializedView)),
		string(bigquery.Snapshot),
	}, nil
}

func (c *connectionImpl) exec(ctx context.Context, stmt string, config func(*bigquery.QueryConfig)) (*bigquery.JobStatus, error) {
	query := c.client.Query(stmt)
	query.DefaultProjectID = c.catalog
	query.DefaultDatasetID = c.dbSchema
	if c.sessionID != nil {
		query.ConnectionProperties = append(query.ConnectionProperties, &bigquery.ConnectionProperty{
			Key:   "session_id",
			Value: *c.sessionID,
		})
	}
	if config != nil {
		config(&query.QueryConfig)
	}

	// Do NOT use errToAdbcErr here since we don't have context. Expect
	// the caller to do that.
	job, err := query.Run(ctx)
	if err != nil {
		return nil, err
	}
	status, err := safeWaitForJob(ctx, c.Logger, job)
	if err != nil {
		return nil, err
	} else if err := status.Err(); err != nil {
		return nil, err

	}
	return status, nil
}

// SetAutocommit implements driverbase.AutocommitSetter.
func (c *connectionImpl) SetAutocommit(ctx context.Context, enabled bool) error {
	if enabled {
		if c.sessionID == nil {
			// This should never happen
			return adbc.Error{
				Code: adbc.StatusInvalidState,
				Msg:  "[bq] SetAutocommit to `false` called, but sessionID is not set",
			}
		}

		_, err := c.exec(ctx, "COMMIT TRANSACTION", nil)
		if err != nil {
			return errToAdbcErr(adbc.StatusInternal, err, "commit transaction")
		}
		_, err = c.exec(ctx, fmt.Sprintf("CALL BQ.ABORT_SESSION('%s')", *c.sessionID), nil)
		if err != nil {
			return errToAdbcErr(adbc.StatusInternal, err, "close session")
		}
		c.sessionID = nil
		return nil
	} else {
		if c.sessionID != nil {
			// This should never happen
			return adbc.Error{
				Code: adbc.StatusInvalidState,
				Msg:  "[bq] SetAutocommit to `true` called, but sessionID is already set",
			}
		}

		status, err := c.exec(ctx, "SELECT 1", func(config *bigquery.QueryConfig) {
			config.CreateSession = true
		})
		if err != nil {
			return errToAdbcErr(adbc.StatusInternal, err, "create session")
		} else if status.Statistics.SessionInfo == nil {
			return adbc.Error{
				Code: adbc.StatusInternal,
				Msg:  "[bq] could not create session: no session info in job status",
			}
		}
		c.sessionID = &status.Statistics.SessionInfo.SessionID

		_, err = c.exec(ctx, "BEGIN TRANSACTION", nil)
		if err != nil {
			return errToAdbcErr(adbc.StatusInternal, err, "begin transaction")
		}
		return nil
	}
}

// Commit commits any pending transactions on this connection, it should
// only be used if autocommit is disabled.
//
// Behavior is undefined if this is mixed with SQL transaction statements.
func (c *connectionImpl) Commit(ctx context.Context) error {
	_, err := c.exec(ctx, "COMMIT TRANSACTION", nil)
	if err != nil {
		return errToAdbcErr(adbc.StatusInternal, err, "commit transaction")
	}
	_, err = c.exec(ctx, "BEGIN TRANSACTION", nil)
	if err != nil {
		return errToAdbcErr(adbc.StatusInternal, err, "begin transaction")
	}
	return nil
}

// Rollback rolls back any pending transactions. Only used if autocommit
// is disabled.
//
// Behavior is undefined if this is mixed with SQL transaction statements.
func (c *connectionImpl) Rollback(ctx context.Context) error {
	_, err := c.exec(ctx, "ROLLBACK TRANSACTION", nil)
	if err != nil {
		return errToAdbcErr(adbc.StatusInternal, err, "rollback transaction")
	}
	_, err = c.exec(ctx, "BEGIN TRANSACTION", nil)
	if err != nil {
		return errToAdbcErr(adbc.StatusInternal, err, "begin transaction")
	}
	return nil
}

// Close closes this connection and releases any associated resources.
func (c *connectionImpl) Close(ctx context.Context) error {
	err := c.client.Close()
	if err != nil {
		return errToAdbcErr(adbc.StatusIO, err, "close client")
	}
	return nil
}

// Metadata methods
// Generally these methods return an array.RecordReader that
// can be consumed to retrieve metadata about the database as Arrow
// data. The returned metadata has an expected schema given in the
// doc strings of the specific methods. Schema fields are nullable
// unless otherwise marked. While no Statement is used in these
// methods, the result set may count as an active statement to the
// driver for the purposes of concurrency management (e.g. if the
// driver has a limit on concurrent active statements and it must
// execute a SQL query internally in order to implement the metadata
// method).
//
// Some methods accept "search pattern" arguments, which are strings
// that can contain the special character "%" to match zero or more
// characters, or "_" to match exactly one character. (See the
// documentation of DatabaseMetaData in JDBC or "Pattern Value Arguments"
// in the ODBC documentation.) Escaping is not currently supported.
// GetObjects gets a hierarchical view of all catalogs, database schemas,
// tables, and columns.
//
// The result is an Arrow Dataset with the following schema:
//
//	Field Name                  | Field Type
//	----------------------------|----------------------------
//	catalog_name                | utf8
//	catalog_db_schemas          | list<DB_SCHEMA_SCHEMA>
//
// DB_SCHEMA_SCHEMA is a Struct with the fields:
//
//	Field Name                  | Field Type
//	----------------------------|----------------------------
//	db_schema_name              | utf8
//	db_schema_tables            | list<TABLE_SCHEMA>
//
// TABLE_SCHEMA is a Struct with the fields:
//
//	Field Name                  | Field Type
//	----------------------------|----------------------------
//	table_name                  | utf8 not null
//	table_type                  | utf8 not null
//	table_columns               | list<COLUMN_SCHEMA>
//	table_constraints           | list<CONSTRAINT_SCHEMA>
//
// COLUMN_SCHEMA is a Struct with the fields:
//
//	Field Name                  | Field Type          | Comments
//	----------------------------|---------------------|---------
//	column_name                 | utf8 not null       |
//	ordinal_position            | int32               | (1)
//	remarks                     | utf8                | (2)
//	xdbc_data_type              | int16               | (3)
//	xdbc_type_name              | utf8                | (3)
//	xdbc_column_size            | int32               | (3)
//	xdbc_decimal_digits         | int16               | (3)
//	xdbc_num_prec_radix         | int16               | (3)
//	xdbc_nullable               | int16               | (3)
//	xdbc_column_def             | utf8                | (3)
//	xdbc_sql_data_type          | int16               | (3)
//	xdbc_datetime_sub           | int16               | (3)
//	xdbc_char_octet_length      | int32               | (3)
//	xdbc_is_nullable            | utf8                | (3)
//	xdbc_scope_catalog          | utf8                | (3)
//	xdbc_scope_schema           | utf8                | (3)
//	xdbc_scope_table            | utf8                | (3)
//	xdbc_is_autoincrement       | bool                | (3)
//	xdbc_is_generatedcolumn     | utf8                | (3)
//
// 1. The column's ordinal position in the table (starting from 1).
// 2. Database-specific description of the column.
// 3. Optional Value. Should be null if not supported by the driver.
//    xdbc_values are meant to provide JDBC/ODBC-compatible metadata
//    in an agnostic manner.
//
// CONSTRAINT_SCHEMA is a Struct with the fields:
//
//	Field Name                  | Field Type          | Comments
//	----------------------------|---------------------|---------
//	constraint_name             | utf8                |
//	constraint_type             | utf8 not null       | (1)
//	constraint_column_names     | list<utf8> not null | (2)
//	constraint_column_usage     | list<USAGE_SCHEMA>  | (3)
//
// 1. One of 'CHECK', 'FOREIGN KEY', 'PRIMARY KEY', or 'UNIQUE'.
// 2. The columns on the current table that are constrained, in order.
// 3. For FOREIGN KEY only, the referenced table and columns.
//
// USAGE_SCHEMA is a Struct with fields:
//
//	Field Name                  | Field Type
//	----------------------------|----------------------------
//	fk_catalog                  | utf8
//	fk_db_schema                | utf8
//	fk_table                    | utf8 not null
//	fk_column_name              | utf8 not null
//
// For the parameters: If nil is passed, then that parameter will not
// be filtered by at all. If an empty string, then only objects without
// that property (ie: catalog or db schema) will be returned.
//
// tableName and columnName must be either nil (do not filter by
// table name or column name) or non-empty.
//
// All non-empty, non-nil strings should be a search pattern (as described
// earlier).

func (c *connectionImpl) GetTableSchema(ctx context.Context, catalog *string, dbSchema *string, tableName string) (*arrow.Schema, error) {
	return c.getTableSchemaWithFilter(ctx, catalog, dbSchema, tableName, nil)
}

func (c *connectionImpl) ReadPartition(ctx context.Context, descriptor []byte) (array.RecordReader, error) {
	streamName, err := decodePartitionDescriptor(descriptor)
	if err != nil {
		return nil, err
	}
	return readPartitionRecordReader(ctx, c.client, streamName, c.Alloc, c.resultRecordBufferSize)
}

// NewStatement initializes a new statement object tied to this connection
func (c *connectionImpl) NewStatement(ctx context.Context) (adbc.StatementWithContext, error) {
	return &statement{
		alloc:                  c.Alloc,
		cnxn:                   c,
		parameterMode:          OptionValueQueryParameterModePositional,
		resultRecordBufferSize: c.resultRecordBufferSize,
		prefetchConcurrency:    c.prefetchConcurrency,
		ingest:                 driverbase.NewBulkIngestOptions(),
		queryConfig: bigquery.QueryConfig{
			JobCreationMode:              c.queryDefaults.config.JobCreationMode,
			QueryResultsFormat:           c.queryDefaults.config.QueryResultsFormat,
			QueryResultsCompressionCodec: c.queryDefaults.config.QueryResultsCompressionCodec,
			DefaultProjectID:             c.catalog,
			DefaultDatasetID:             c.dbSchema,
		},
	}, nil
}

func (c *connectionImpl) GetOption(ctx context.Context, key string) (string, error) {
	key = remapOption(key)
	if handled, value, err := c.queryDefaults.getOption(key); handled {
		return value, err
	}
	switch key {
	case OptionAuthType:
		return c.authType, nil
	case OptionAuthCredentialsType:
		return string(c.credentialsType), nil
	case OptionAuthCredentials, OptionAuthClientSecret, OptionAuthRefreshToken, OptionAuthAccessToken:
		return "", adbc.Error{
			Code: adbc.StatusNotFound,
			Msg:  fmt.Sprintf("[bq] option '%s' is write-only", key),
		}
	case OptionAuthClientID:
		return c.clientID, nil
	case OptionAuthQuotaProject:
		return c.quotaProject, nil
	case OptionProjectID:
		return c.catalog, nil
	case OptionDatasetID:
		return c.dbSchema, nil
	case OptionImpersonateSubject:
		return c.impersonateSubject, nil
	case OptionImpersonateLifetime:
		if c.impersonateLifetime == 0 {
			// If no lifetime is set but impersonation is enabled, return the default
			if c.hasImpersonationOptions() {
				return (3600 * time.Second).String(), nil
			}
			return "", nil
		}
		return c.impersonateLifetime.String(), nil
	case OptionBulkIngestMethod:
		if c.bulkIngestMethod == "" {
			return OptionValueBulkIngestMethodLoad, nil
		}
		return c.bulkIngestMethod, nil
	case OptionBulkIngestCompression:
		if c.bulkIngestCompression == "" {
			return OptionValueCompressionNone, nil
		}
		return c.bulkIngestCompression, nil
	case OptionCustomUserAgent:
		return c.customUserAgent, nil
	case OptionSkipHiddenDatasets:
		return strconv.FormatBool(c.skipHiddenDatasets), nil
	case OptionSkipQueryResultTables:
		return strconv.FormatBool(c.skipQueryResultTables), nil
	default:
		return c.ConnectionImplBase.GetOption(ctx, key)
	}
}

func (c *connectionImpl) SetOption(ctx context.Context, key string, value string) error {
	key = remapOption(key)
	if handled, err := c.queryDefaults.setOption(key, value); handled {
		return err
	}
	switch key {
	case OptionAuthType:
		value = remapOption(value)
		c.authType = value
	case OptionAuthCredentialsType:
		// N.B. ExternalAccountAuthorizedUser, GDCHServiceAccount aren't re-exported by google.golang.org/api/option
		switch value {
		case string(option.ServiceAccount):
			c.credentialsType = option.ServiceAccount
		case string(option.AuthorizedUser):
			c.credentialsType = option.AuthorizedUser
		case string(option.ImpersonatedServiceAccount):
			c.credentialsType = option.ImpersonatedServiceAccount
		case string(option.ExternalAccount):
			c.credentialsType = option.ExternalAccount
		default:
			return adbc.Error{
				Code: adbc.StatusInvalidArgument,
				Msg:  fmt.Sprintf("[bq] unknown %s=%s", key, value),
			}
		}
	case OptionAuthCredentials:
		c.credentials = value
	case OptionAuthClientID:
		c.clientID = value
	case OptionAuthClientSecret:
		c.clientSecret = value
	case OptionAuthRefreshToken:
		c.refreshToken = value
	case OptionAuthAccessToken:
		c.accessToken = value
	case OptionAuthQuotaProject:
		c.quotaProject = value
	case OptionImpersonateTargetPrincipal:
		c.impersonateTargetPrincipal = value
	case OptionImpersonateSubject:
		c.impersonateSubject = value
	case OptionImpersonateDelegates:
		// Guard against strings.Split("", ",") yielding [""], which would look
		// like one empty delegate/scope rather than none.
		if value != "" {
			c.impersonateDelegates = strings.Split(value, ",")
		}
	case OptionImpersonateScopes:
		if value != "" {
			c.impersonateScopes = strings.Split(value, ",")
		}
	case OptionImpersonateLifetime:
		dur, err := time.ParseDuration(value)
		if err != nil {
			return adbc.Error{
				Code: adbc.StatusInvalidArgument,
				Msg:  fmt.Sprintf("Invalid duration string for %s: %s", OptionImpersonateLifetime, err.Error()),
			}
		}
		c.impersonateLifetime = dur
	case OptionBulkIngestMethod:
		if value != OptionValueBulkIngestMethodLoad &&
			value != OptionValueBulkIngestMethodStorageWrite {
			return adbc.Error{
				Code: adbc.StatusInvalidArgument,
				Msg:  fmt.Sprintf("[bq] invalid bulk ingest method: %s (expected %s or %s)", value, OptionValueBulkIngestMethodLoad, OptionValueBulkIngestMethodStorageWrite),
			}
		}
		c.bulkIngestMethod = value
	case OptionBulkIngestCompression:
		if value != OptionValueCompressionNone &&
			value != OptionValueCompressionLZ4 &&
			value != OptionValueCompressionZSTD {
			return adbc.Error{
				Code: adbc.StatusInvalidArgument,
				Msg:  fmt.Sprintf("[bq] invalid bulk ingest compression: %s (expected %s, %s, or %s)", value, OptionValueCompressionNone, OptionValueCompressionLZ4, OptionValueCompressionZSTD),
			}
		}
		c.bulkIngestCompression = value
	case OptionCustomUserAgent:
		c.customUserAgent = value
	case OptionSkipHiddenDatasets:
		return parseBoolOption(key, value, &c.skipHiddenDatasets)
	case OptionSkipQueryResultTables:
		return parseBoolOption(key, value, &c.skipQueryResultTables)
	case OptionQueryResultBufferSize, OptionQueryPrefetchConcurrency:
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return adbc.Error{
				Code: adbc.StatusInvalidArgument,
				Msg:  fmt.Sprintf("[bq] could not parse '%s' as int for option '%s'", value, key),
			}
		}
		return c.SetOptionInt(ctx, key, n)
	default:
		return c.ConnectionImplBase.SetOption(ctx, key, value)
	}
	return nil
}

func (c *connectionImpl) GetOptionInt(ctx context.Context, key string) (int64, error) {
	key = remapOption(key)
	switch key {
	case OptionQueryResultBufferSize:
		return int64(c.resultRecordBufferSize), nil
	case OptionQueryPrefetchConcurrency:
		return int64(c.prefetchConcurrency), nil
	default:
		return c.ConnectionImplBase.GetOptionInt(ctx, key)
	}
}

func (c *connectionImpl) SetOptionInt(ctx context.Context, key string, value int64) error {
	key = remapOption(key)
	switch key {
	case OptionQueryResultBufferSize:
		v, err := validatePositiveIntOption(key, value, maxQueryResultBufferSize)
		if err != nil {
			return err
		}
		c.resultRecordBufferSize = v
		return nil
	case OptionQueryPrefetchConcurrency:
		v, err := validatePositiveIntOption(key, value, math.MaxInt)
		if err != nil {
			return err
		}
		c.prefetchConcurrency = v
		return nil
	default:
		return c.ConnectionImplBase.SetOptionInt(ctx, key, value)
	}
}

func (c *connectionImpl) newClient(ctx context.Context) error {
	if c.catalog == "" {
		return adbc.Error{
			Code: adbc.StatusInvalidArgument,
			Msg:  "[bq] ProjectID is empty",
		}
	}

	authOptions := []option.ClientOption{}

	if c.accessToken != "" && c.authType != OptionValueAuthTypeAccessToken {
		return adbc.Error{
			Code: adbc.StatusInvalidArgument,
			Msg:  fmt.Sprintf("[bq] `%s` requires `%s=%s`", OptionAuthAccessToken, OptionAuthType, OptionValueAuthTypeAccessToken),
		}
	}

	// First, establish base authentication
	switch c.authType {
	case OptionValueAuthTypeJSONCredentialFile:
		if strings.TrimSpace(c.credentials) == "" {
			return adbc.Error{
				Code: adbc.StatusInvalidArgument,
				Msg:  fmt.Sprintf("[bq] `%s` parameter is empty", OptionAuthCredentials),
			}
		}
		if strings.HasPrefix(strings.TrimSpace(c.credentials), "{") {
			return adbc.Error{
				Code: adbc.StatusInvalidArgument,
				Msg:  "[bq] credential file path appears to be inline JSON; use json_credential_string auth type",
			}
		}
		if strings.ContainsAny(c.credentials, "\r\n") {
			return adbc.Error{
				Code: adbc.StatusInvalidArgument,
				Msg:  "[bq] credential file path must be a single-line file path",
			}
		}
		data, err := readCredentialFile(c.credentials)
		if err != nil {
			return adbc.Error{
				Code: adbc.StatusInvalidArgument,
				Msg:  fmt.Sprintf("[bq] failed to read credential file: %s", err.Error()),
			}
		}
		credType, err := validateCredentialsJSON(data, c.credentialsType)
		if err != nil {
			return adbc.Error{
				Code: adbc.StatusInvalidArgument,
				Msg:  fmt.Sprintf("[bq] invalid credential file %q: %s", c.credentials, err.Error()),
			}
		}
		c.credentialsType = credType
		c.Logger.Debug("Using JSON credential file", "file", c.credentials, "credentialType", string(credType))
		authOptions = append(authOptions, option.WithAuthCredentialsJSON(credType, data))
	case OptionValueAuthTypeJSONCredentialString:
		if strings.TrimSpace(c.credentials) == "" {
			return adbc.Error{
				Code: adbc.StatusInvalidArgument,
				Msg:  fmt.Sprintf("[bq] `%s` parameter is empty", OptionAuthCredentials),
			}
		}
		credType, err := validateCredentialsJSON([]byte(c.credentials), c.credentialsType)
		if err != nil {
			return adbc.Error{
				Code: adbc.StatusInvalidArgument,
				Msg:  fmt.Sprintf("[bq] invalid credentials: %s", err.Error()),
			}
		}
		c.credentialsType = credType
		c.Logger.Debug("Using JSON credential string", "credentialType", string(credType))
		authOptions = append(authOptions, option.WithAuthCredentialsJSON(credType, []byte(c.credentials)))
	case OptionValueAuthTypeUserAuthentication:
		if c.clientID == "" {
			return adbc.Error{
				Code: adbc.StatusInvalidArgument,
				Msg:  fmt.Sprintf("[bq] `%s` parameter is empty", OptionAuthClientID),
			}
		}
		if c.clientSecret == "" {
			return adbc.Error{
				Code: adbc.StatusInvalidArgument,
				Msg:  fmt.Sprintf("[bq] `%s` parameter is empty", OptionAuthClientSecret),
			}
		}
		if c.refreshToken == "" {
			return adbc.Error{
				Code: adbc.StatusInvalidArgument,
				Msg:  fmt.Sprintf("[bq] `%s` parameter is empty", OptionAuthRefreshToken),
			}
		}
		c.Logger.Debug("Using user OAuth authentication")
		authOptions = append(authOptions, option.WithTokenSource(c))
	case OptionValueAuthTypeAccessToken:
		if c.accessToken == "" {
			return adbc.Error{
				Code: adbc.StatusInvalidArgument,
				Msg:  fmt.Sprintf("[bq] `%s` parameter is empty", OptionAuthAccessToken),
			}
		}
		// Impersonation below replaces the base credential with ADC, which would drop this token.
		if c.hasImpersonationOptions() {
			return adbc.Error{
				Code: adbc.StatusInvalidArgument,
				Msg:  fmt.Sprintf("[bq] `%s` cannot be combined with impersonation", OptionAuthAccessToken),
			}
		}
		c.Logger.Debug("Using a static OAuth access token")
		authOptions = append(authOptions, option.WithTokenSource(oauth2.StaticTokenSource(&oauth2.Token{AccessToken: c.accessToken})))
	case OptionValueAuthTypeAppDefaultCredentials, OptionValueAuthTypeDefault, "":
		c.Logger.Debug("Using Application Default Credentials (ADC)", "authType", c.authType)
		// Use Application Default Credentials (default behavior)
		// No additional options needed - ADC is used by default
	case OptionValueAuthTypeAnonymous:
		if c.hasImpersonationOptions() {
			return adbc.Error{
				Code: adbc.StatusInvalidArgument,
				Msg:  "[bq] service account impersonation cannot be used with anonymous authentication",
			}
		}
		c.Logger.Debug("Using anonymous authentication")
		authOptions = append(authOptions, option.WithoutAuthentication())
	default:
		return adbc.Error{
			Code: adbc.StatusInvalidArgument,
			Msg:  fmt.Sprintf("[bq] unknown auth type: %s", c.authType),
		}
	}

	// Then, apply impersonation if configured (as a credential transformation layer)
	if c.hasImpersonationOptions() {
		if c.impersonateTargetPrincipal == "" {
			return adbc.Error{
				Code: adbc.StatusInvalidArgument,
				Msg:  fmt.Sprintf("[bq] `%s` parameter is empty for impersonation", OptionImpersonateTargetPrincipal),
			}
		}

		impCfg := c.impersonationConfig()
		impOpts := c.impersonationAuthOptions(authOptions)
		tokenSource, err := impersonate.CredentialsTokenSource(ctx, impCfg, impOpts...)
		if err != nil {
			return errToAdbcErr(adbc.StatusInvalidArgument, err, "create impersonated token source")
		}
		// Replace any existing token source with the impersonated one
		authOptions = []option.ClientOption{option.WithTokenSource(tokenSource)}
	}

	// Set quota project id after impersonation so it applies to BigQuery and Storage clients alike
	if c.quotaProject != "" {
		authOptions = append(authOptions, option.WithQuotaProject(c.quotaProject))
	}

	// Add custom endpoint if specified for BigQuery API client
	bigQueryAuthOptions := slices.Clone(authOptions)
	if c.endpoint != "" {
		bigQueryAuthOptions = append(bigQueryAuthOptions, option.WithEndpoint(c.endpoint))
	}

	driverUserAgent := stringToCustomUserAgent(c.customUserAgent)
	bigQueryAuthOptions = append(bigQueryAuthOptions, option.WithUserAgent(driverUserAgent))

	client, err := bigquery.NewClient(ctx, c.catalog, bigQueryAuthOptions...)
	if err != nil {
		return errToAdbcErr(adbc.StatusIO, err, "create client")
	}

	if c.location != "" {
		client.Location = c.location
	}

	// Use original authOptions without custom endpoint for Storage Read API
	storageAuthOptions := slices.Clone(authOptions)
	storageAuthOptions = append(storageAuthOptions, option.WithUserAgent(driverUserAgent))
	if c.storageEndpoint != "" {
		storageAuthOptions = append(storageAuthOptions, option.WithEndpoint(c.storageEndpoint))
		if c.authType == OptionValueAuthTypeAnonymous {
			// Local emulators typically serve without TLS.
			storageAuthOptions = append(storageAuthOptions, option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())))
		}
	}
	err = client.EnableStorageReadClient(ctx, storageAuthOptions...)
	if err != nil {
		_ = client.Close()
		return errToAdbcErr(adbc.StatusIO, err, "enable storage read client")
	}

	c.client = client
	c.storageAuthOptions = storageAuthOptions
	c.catalog = client.Project()
	return nil
}

func (c *connectionImpl) getStorageAuthOptions() []option.ClientOption {
	return slices.Clone(c.storageAuthOptions)
}

func (c *connectionImpl) impersonationAuthOptions(baseOpts []option.ClientOption) []option.ClientOption {
	impOpts := slices.Clone(baseOpts)
	if c.quotaProject != "" {
		impOpts = append(impOpts, option.WithQuotaProject(c.quotaProject))
	}
	return impOpts
}

func (c *connectionImpl) hasImpersonationOptions() bool {
	return c.impersonateTargetPrincipal != "" ||
		len(c.impersonateDelegates) > 0 ||
		len(c.impersonateScopes) > 0 ||
		c.impersonateSubject != ""
}

func (c *connectionImpl) impersonationConfig() impersonate.CredentialsConfig {
	return impersonate.CredentialsConfig{
		TargetPrincipal: c.impersonateTargetPrincipal,
		Delegates:       c.impersonateDelegates,
		Scopes:          c.impersonateScopes,
		// Unset (0) lets the impersonate package refresh 1h tokens; any explicit lifetime yields a static token
		Lifetime: c.impersonateLifetime,
		Subject:  c.impersonateSubject,
	}
}

var (
	// Dataset:
	//
	// https://cloud.google.com/bigquery/docs/datasets#dataset-naming
	//
	// When you create a dataset in BigQuery, the dataset name must be unique for each project.
	// The dataset name can contain the following:
	//   - Up to 1,024 characters.
	//   - Letters (uppercase or lowercase), numbers, and underscores.
	// Dataset names are case-sensitive by default. mydataset and MyDataset can coexist in the same project,
	// unless one of them has case-sensitivity turned off.
	// Dataset names cannot contain spaces or special characters such as -, &, @, or %.
	datasetRegex = regexp.MustCompile("^[a-zA-Z0-9_-]")
)

func sanitizeDataset(value string) (string, error) {
	if value == "" {
		return value, nil
	}

	if datasetRegex.MatchString(value) {
		if len(value) > 1024 {
			return "", adbc.Error{
				Code: adbc.StatusInvalidArgument,
				Msg:  "[bq] Dataset name cannot exceed 1024 characters",
			}
		}
		return value, nil
	}

	return "", adbc.Error{
		Code: adbc.StatusInvalidArgument,
		Msg:  fmt.Sprintf("[bq] invalid characters in dataset `%s`", value),
	}
}

// encodeJson serializes v as a JSON string. Returns "" when v is empty or
// serialization fails. Used to publish list/map metadata (Clustering.Fields,
// ExternalDataConfig.SourceURIs, Labels, ResourceTags, PrimaryKey.Columns)
// as Arrow schema metadata values.
func encodeJson[S ~[]E | ~map[string]E, E any](v S) string {
	ret := ""
	if len(v) > 0 {
		encoded, err := json.Marshal(v)
		if err == nil {
			ret = string(encoded)
		}
	}
	return ret
}

var legacyKeysMap = map[string]string{
	"BIGQUERY:name":                                               "Name",
	"BIGQUERY:location":                                           "Location",
	"BIGQUERY:description":                                        "Description",
	"BIGQUERY:materialized_view:enable_refresh":                   "MaterializedView.EnableRefresh",
	"BIGQUERY:materialized_view:last_refresh_time":                "MaterializedView.LastRefreshTime",
	"BIGQUERY:materialized_view:query":                            "MaterializedView.Query",
	"BIGQUERY:materialized_view:refresh_interval":                 "MaterializedView.RefreshInterval",
	"BIGQUERY:materialized_view:allow_non_incremental_definition": "MaterializedView.AllowNonIncrementalDefinition",
	"BIGQUERY:materialized_view:max_staleness":                    "MaterializedView.MaxStaleness",
	"BIGQUERY:time_partitioning:type":                             "TimePartitioning.Type",
	"BIGQUERY:time_partitioning:expiration":                       "TimePartitioning.Expiration",
	"BIGQUERY:time_partitioning:field":                            "TimePartitioning.Field",
	"BIGQUERY:range_partitioning:field":                           "RangePartitioning.Field",
	"BIGQUERY:range_partitioning:range:start":                     "RangePartitioning.Range.Start",
	"BIGQUERY:range_partitioning:range:end":                       "RangePartitioning.Range.End",
	"BIGQUERY:range_partitioning:range:interval":                  "RangePartitioning.Range.Interval",
	"BIGQUERY:full_id":                                            "FullID",
	"BIGQUERY:type":                                               "Type",
	"BIGQUERY:creation_time":                                      "CreationTime",
	"BIGQUERY:last_modified_time":                                 "LastModifiedTime",
	"BIGQUERY:num_bytes":                                          "NumBytes",
	"BIGQUERY:num_long_term_bytes":                                "NumLongTermBytes",
	"BIGQUERY:num_rows":                                           "NumRows",
	"BIGQUERY:snapshot_definition:base_table_reference":           "SnapshotDefinition.BaseTableReference",
	"BIGQUERY:snapshot_definition:snapshot_time":                  "SnapshotDefinition.SnapshotTime",
	"BIGQUERY:clone_definition:base_table_reference":              "CloneDefinition.BaseTableReference",
	"BIGQUERY:clone_definition:clone_time":                        "CloneDefinition.CloneTime",
	"BIGQUERY:etag":                                               "ETag",
	"BIGQUERY:default_collation":                                  "DefaultCollation",
}

func (c *connectionImpl) getTableSchemaWithFilter(ctx context.Context, catalog *string, dbSchema *string, tableName string, columnName *string) (*arrow.Schema, error) {
	if catalog == nil {
		catalog = &c.catalog
	}

	if dbSchema == nil {
		dbSchema = &c.dbSchema
	}

	md, err := c.client.DatasetInProject(*catalog, *dbSchema).Table(tableName).Metadata(ctx)
	if err != nil {
		return nil, errToAdbcErr(adbc.StatusUnknown, err, "get metadata for table %s.%s.%s", quoteIdentifier(*catalog), quoteIdentifier(*dbSchema), quoteIdentifier(tableName))
	}

	metadata := make(map[string]string)
	metadata["BIGQUERY:name"] = md.Name
	metadata["BIGQUERY:location"] = md.Location
	metadata["BIGQUERY:description"] = md.Description
	// md.Schema: the table Schema is defined at the bottom using md.Schema
	if md.MaterializedView != nil {
		metadata["BIGQUERY:materialized_view:enable_refresh"] = strconv.FormatBool(md.MaterializedView.EnableRefresh)
		metadata["BIGQUERY:materialized_view:last_refresh_time"] = md.MaterializedView.LastRefreshTime.Format(time.RFC3339Nano)
		metadata["BIGQUERY:materialized_view:query"] = md.MaterializedView.Query
		metadata["BIGQUERY:materialized_view:refresh_interval"] = md.MaterializedView.RefreshInterval.String()
		metadata["BIGQUERY:materialized_view:allow_non_incremental_definition"] = strconv.FormatBool(md.MaterializedView.AllowNonIncrementalDefinition)
		if md.MaxStaleness != nil {
			metadata["BIGQUERY:materialized_view:max_staleness"] = md.MaxStaleness.String()
		}
	}
	metadata["BIGQUERY:view_query"] = md.ViewQuery
	metadata["BIGQUERY:use_legacy_sql"] = strconv.FormatBool(md.UseLegacySQL)
	metadata["BIGQUERY:use_standard_sql"] = strconv.FormatBool(md.UseStandardSQL)
	if md.TimePartitioning != nil {
		// "DAY", "HOUR", "MONTH", "YEAR"
		metadata["BIGQUERY:time_partitioning:type"] = string(md.TimePartitioning.Type)
		if md.TimePartitioning.Expiration != 0 {
			metadata["BIGQUERY:time_partitioning:expiration"] = md.TimePartitioning.Expiration.String()
		}
		if md.TimePartitioning.Field != "" {
			metadata["BIGQUERY:time_partitioning:field"] = md.TimePartitioning.Field
		}
	}
	if md.RangePartitioning != nil {
		if md.RangePartitioning.Field != "" {
			metadata["BIGQUERY:range_partitioning:field"] = md.RangePartitioning.Field
		}
		if md.RangePartitioning.Range != nil {
			metadata["BIGQUERY:range_partitioning:range:start"] = strconv.FormatInt(md.RangePartitioning.Range.Start, 10)
			metadata["BIGQUERY:range_partitioning:range:end"] = strconv.FormatInt(md.RangePartitioning.Range.End, 10)
			metadata["BIGQUERY:range_partitioning:range:interval"] = strconv.FormatInt(md.RangePartitioning.Range.Interval, 10)
		}
	}

	metadata["BIGQUERY:require_partition_filter"] = strconv.FormatBool(md.RequirePartitionFilter)
	if md.Clustering != nil {
		metadata["BIGQUERY:clustering:fields"] = encodeJson[[]string, string](md.Clustering.Fields)
	}
	metadata["BIGQUERY:expiration_time"] = md.ExpirationTime.Format(time.RFC3339Nano)
	metadata["BIGQUERY:labels"] = encodeJson[map[string]string, string](md.Labels)
	// TODO: ExternalDataConfig
	if md.ExternalDataConfig != nil {
		metadata["BIGQUERY:external_data_config:source_format"] = string(md.ExternalDataConfig.SourceFormat)
		metadata["BIGQUERY:external_data_config:source_uris"] = encodeJson[[]string, string](md.ExternalDataConfig.SourceURIs)
		// TODO: Schema
		metadata["BIGQUERY:external_data_config:auto_detect"] = strconv.FormatBool(md.ExternalDataConfig.AutoDetect)
		metadata["BIGQUERY:external_data_config:compression"] = string(md.ExternalDataConfig.Compression)
		metadata["BIGQUERY:external_data_config:ignore_unknown_values"] = strconv.FormatBool(md.ExternalDataConfig.IgnoreUnknownValues)
		metadata["BIGQUERY:external_data_config:max_bad_records"] = strconv.FormatInt(md.ExternalDataConfig.MaxBadRecords, 10)
		// TODO: Options, do we need this? It looks like it contains the same thing as ExternalDataConfig?
		if md.ExternalDataConfig.HivePartitioningOptions != nil {
			metadata["BIGQUERY:external_data_config:hive_partitioning_options:mode"] = string(md.ExternalDataConfig.HivePartitioningOptions.Mode)
			metadata["BIGQUERY:external_data_config:hive_partitioning_options:source_uri_prefix"] = md.ExternalDataConfig.HivePartitioningOptions.SourceURIPrefix
			metadata["BIGQUERY:external_data_config:hive_partitioning_options:require_partition_filter"] = strconv.FormatBool(md.ExternalDataConfig.HivePartitioningOptions.RequirePartitionFilter)
		}
		metadata["BIGQUERY:external_data_config:decimal_target_types"] = encodeJson[[]bigquery.DecimalTargetType, bigquery.DecimalTargetType](md.ExternalDataConfig.DecimalTargetTypes)
		metadata["BIGQUERY:external_data_config:connection_id"] = md.ExternalDataConfig.ConnectionID
		metadata["BIGQUERY:external_data_config:reference_file_schema_uri"] = md.ExternalDataConfig.ReferenceFileSchemaURI
		metadata["BIGQUERY:external_data_config:metadata_cache_mode"] = string(md.ExternalDataConfig.MetadataCacheMode)
	}
	if md.EncryptionConfig != nil {
		metadata["BIGQUERY:encryption_config:kms_key_name"] = md.EncryptionConfig.KMSKeyName
	}
	metadata["BIGQUERY:full_id"] = md.FullID
	metadata["BIGQUERY:type"] = string(md.Type)
	metadata["BIGQUERY:creation_time"] = md.CreationTime.Format(time.RFC3339Nano)
	metadata["BIGQUERY:last_modified_time"] = md.LastModifiedTime.Format(time.RFC3339Nano)
	metadata["BIGQUERY:num_bytes"] = strconv.FormatInt(md.NumBytes, 10)
	metadata["BIGQUERY:num_long_term_bytes"] = strconv.FormatInt(md.NumLongTermBytes, 10)
	metadata["BIGQUERY:num_rows"] = strconv.FormatUint(md.NumRows, 10)
	if md.SnapshotDefinition != nil {
		metadata["BIGQUERY:snapshot_definition:base_table_reference"] = md.SnapshotDefinition.BaseTableReference.FullyQualifiedName()
		metadata["BIGQUERY:snapshot_definition:snapshot_time"] = md.SnapshotDefinition.SnapshotTime.Format(time.RFC3339Nano)
	}
	if md.CloneDefinition != nil {
		metadata["BIGQUERY:clone_definition:base_table_reference"] = md.CloneDefinition.BaseTableReference.FullyQualifiedName()
		metadata["BIGQUERY:clone_definition:clone_time"] = md.CloneDefinition.CloneTime.Format(time.RFC3339Nano)
	}
	if md.StreamingBuffer != nil {
		metadata["BIGQUERY:streaming_buffer:estimated_bytes"] = strconv.FormatUint(md.StreamingBuffer.EstimatedBytes, 10)
		metadata["BIGQUERY:streaming_buffer:estimated_rows"] = strconv.FormatUint(md.StreamingBuffer.EstimatedRows, 10)
		metadata["BIGQUERY:streaming_buffer:oldest_entry_time"] = md.StreamingBuffer.OldestEntryTime.Format(time.RFC3339Nano)
	}
	metadata["BIGQUERY:etag"] = md.ETag
	metadata["BIGQUERY:default_collation"] = md.DefaultCollation
	if md.TableConstraints != nil {
		if md.TableConstraints.PrimaryKey != nil {
			metadata["BIGQUERY:table_constraints:primary_key:columns"] = encodeJson[[]string, string](md.TableConstraints.PrimaryKey.Columns)
		}
		// TODO: TableConstraints.ForeignKeys, how do we represent list of structs?
	}
	metadata["BIGQUERY:resource_tags"] = encodeJson[map[string]string, string](md.ResourceTags)

	// Preserve legacy keys for backward compatibility
	for snakeKey, camelKey := range legacyKeysMap {
		if val, ok := metadata[snakeKey]; ok {
			metadata[camelKey] = val
		}
	}

	tableMetadata := arrow.MetadataFrom(metadata)

	fields := make([]arrow.Field, len(md.Schema))
	for i, schema := range md.Schema {
		f, err := buildField(schema, 0)
		if err != nil {
			return nil, err
		}
		fields[i] = f
	}
	schema := arrow.NewSchema(fields, &tableMetadata)

	return schema, nil
}

// TODO: migrate field keys to the new "BIGQUERY:<key>" convention
func buildField(schema *bigquery.FieldSchema, level uint) (arrow.Field, error) {
	field := arrow.Field{Name: schema.Name}
	metadata := make(map[string]string)
	metadata["Description"] = schema.Description
	metadata["Repeated"] = strconv.FormatBool(schema.Repeated)
	metadata["Required"] = strconv.FormatBool(schema.Required)
	field.Nullable = !schema.Required
	metadata["Type"] = string(schema.Type)

	richSqlType := string(schema.Type)

	if schema.PolicyTags != nil {
		policyTagList, err := json.Marshal(schema.PolicyTags)
		if err != nil {
			return arrow.Field{}, adbc.Error{
				Code: adbc.StatusInternal,
				Msg:  fmt.Sprintf("[bq] failed to marshal policy tags for field `%s`: %s", schema.Name, err),
			}
		}
		metadata["PolicyTags"] = string(policyTagList)
	}

	// https://cloud.google.com/bigquery/docs/reference/storage#arrow_schema_details
	switch schema.Type {
	case bigquery.StringFieldType:
		metadata["MaxLength"] = strconv.FormatInt(schema.MaxLength, 10)
		metadata["Collation"] = schema.Collation
		field.Type = arrow.BinaryTypes.String
	case bigquery.BytesFieldType:
		metadata["MaxLength"] = strconv.FormatInt(schema.MaxLength, 10)
		field.Type = arrow.BinaryTypes.Binary
	case bigquery.IntegerFieldType:
		field.Type = arrow.PrimitiveTypes.Int64
	case bigquery.FloatFieldType:
		field.Type = arrow.PrimitiveTypes.Float64
	case bigquery.BooleanFieldType:
		field.Type = arrow.FixedWidthTypes.Boolean
	case bigquery.TimestampFieldType:
		field.Type = arrow.FixedWidthTypes.Timestamp_us
	case bigquery.RecordFieldType:
		nestedFields := make([]arrow.Field, len(schema.Schema))
		nestedRichSqlTypes := make([]string, len(schema.Schema))
		for i, nestedSchema := range schema.Schema {
			f, err := buildField(nestedSchema, level+1)
			if err != nil {
				return arrow.Field{}, err
			}
			nestedFields[i] = f

			fieldRichSqlType, found := f.Metadata.GetValue("BIGQUERY:type")
			if found {
				nestedRichSqlTypes[i] = fmt.Sprintf("%s %s", quoteIdentifier(f.Name), fieldRichSqlType)
			}
		}
		structType := arrow.StructOf(nestedFields...)
		richSqlType = fmt.Sprintf("STRUCT<%s>", strings.Join(nestedRichSqlTypes, ", "))
		if structType == nil {
			return arrow.Field{}, adbc.Error{
				Code: adbc.StatusInvalidArgument,
				Msg:  fmt.Sprintf("Cannot create a struct schema for record `%s`", schema.Name),
			}
		}
		field.Type = structType

	case bigquery.DateFieldType:
		field.Type = arrow.FixedWidthTypes.Date32
	case bigquery.TimeFieldType:
		field.Type = arrow.FixedWidthTypes.Time64us
	case bigquery.DateTimeFieldType:
		field.Type = &arrow.TimestampType{Unit: arrow.Microsecond}
	case bigquery.NumericFieldType:
		// While BigQuery tracks precision/scale, in practice the data
		// only ever has precision 38 and scale 9.  Hardcode those to
		// be accurate.
		// https://cloud.google.com/bigquery/docs/reference/standard-sql/data-types#decimal_types
		field.Type = &arrow.Decimal128Type{
			Precision: 38,
			Scale:     9,
		}
	case bigquery.RangeFieldType:
		var childType arrow.DataType
		switch schema.RangeElementType.Type {
		case bigquery.DateFieldType:
			childType = arrow.FixedWidthTypes.Date32
			richSqlType = "RANGE<DATE>"
		case bigquery.DateTimeFieldType:
			childType = &arrow.TimestampType{Unit: arrow.Microsecond}
			richSqlType = "RANGE<DATETIME>"
		case bigquery.TimestampFieldType:
			childType = arrow.FixedWidthTypes.Timestamp_us
			richSqlType = "RANGE<TIMESTAMP>"
		default:
			return arrow.Field{}, adbc.Error{
				Code: adbc.StatusNotImplemented,
				Msg:  fmt.Sprintf("[bq] %s is not supported in range", schema.RangeElementType.Type),
			}
		}
		field.Type = arrow.StructOf(
			arrow.Field{Name: "start", Type: childType, Nullable: true},
			arrow.Field{Name: "end", Type: childType, Nullable: true})
	case bigquery.GeographyFieldType:
		field.Type = arrow.BinaryTypes.String
		metadata["ARROW:extension:name"] = "geoarrow.wkt"
		metadata["ARROW:extension:metadata"] = `{"crs": "EPSG:4326", "crs_type": "authority_code", "edges": "spherical"}`
	case bigquery.BigNumericFieldType:
		// https://cloud.google.com/bigquery/docs/reference/standard-sql/data-types#decimal_types
		field.Type = &arrow.Decimal256Type{
			Precision: 76,
			Scale:     38,
		}
	case bigquery.JSONFieldType:
		field.Type = arrow.BinaryTypes.String
		metadata["ARROW:extension:name"] = "arrow.json"
	case bigquery.IntervalFieldType:
		field.Type = arrow.FixedWidthTypes.MonthDayNanoInterval
	default:
		return arrow.Field{}, adbc.Error{
			Code: adbc.StatusInvalidArgument,
			Msg:  fmt.Sprintf("Google SQL type `%s` is not supported yet", schema.Type),
		}
	}

	if schema.Repeated {
		// Keep most of the metadata on the top level field, but the
		// extension has to go on the child
		childMetadata := make(map[string]string)
		if ext, ok := metadata["ARROW:extension:name"]; ok {
			childMetadata["ARROW:extension:name"] = ext
			delete(metadata, "ARROW:extension:name")
		}
		if ext, ok := metadata["ARROW:extension:metadata"]; ok {
			childMetadata["ARROW:extension:metadata"] = ext
			delete(metadata, "ARROW:extension:metadata")
		}
		field.Type = arrow.ListOfField(arrow.Field{
			Name:     "item",
			Type:     field.Type,
			Nullable: !schema.Required,
			Metadata: arrow.MetadataFrom(childMetadata),
		})
		richSqlType = fmt.Sprintf("ARRAY<%s>", richSqlType)
	}

	// derive the standard type string from the field
	metadata["BIGQUERY:type"] = richSqlType

	if level == 0 {
		metadata["DefaultValueExpression"] = schema.DefaultValueExpression
	}
	field.Metadata = arrow.MetadataFrom(metadata)
	return field, nil
}

func (c *connectionImpl) Token() (*oauth2.Token, error) {
	token, err := c.getAccessToken()
	if err != nil {
		return nil, err
	}

	now := time.Now()
	return &oauth2.Token{
		AccessToken:  token.AccessToken,
		TokenType:    "Bearer",
		RefreshToken: c.refreshToken,
		Expiry:       now.Add(time.Second * time.Duration(token.ExpiresIn)),
	}, nil
}

func (c *connectionImpl) getAccessToken() (*bigQueryTokenResponse, error) {
	params := url.Values{}
	params.Add("grant_type", "refresh_token")
	params.Add("client_id", c.clientID)
	params.Add("client_secret", c.clientSecret)
	params.Add("refresh_token", c.refreshToken)
	req, err := http.NewRequest("POST", AccessTokenEndpoint, bytes.NewBufferString(params.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")

	tr := &http.Transport{
		TLSClientConfig: &tls.Config{ServerName: AccessTokenServerName},
	}
	client := &http.Client{
		Transport: tr,
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, errToAdbcErr(adbc.StatusIO, err, "get access token")
	}
	defer func(Body io.ReadCloser) {
		bodyErr := Body.Close()
		if bodyErr != nil {
			err = bodyErr
		}
	}(resp.Body)

	contents, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, errToAdbcErr(adbc.StatusIO, err, "get access token")
	}

	var tokenResponse bigQueryTokenResponse
	err = json.Unmarshal(contents, &tokenResponse)
	if err != nil {
		return nil, errToAdbcErr(adbc.StatusIO, err, "get access token")
	}

	if tokenResponse.Error != "" {
		msg := fmt.Sprintf("[bq] OAuth token error: %s", tokenResponse.Error)
		if tokenResponse.ErrorDescription != "" {
			msg += ": " + tokenResponse.ErrorDescription
		}
		if isReauthError(tokenResponse.ErrorDescription) {
			msg += ". " + reauthGuidance
		}
		if tokenResponse.ErrorURI != "" {
			msg += " (see: " + tokenResponse.ErrorURI + ")"
		}
		return nil, adbc.Error{
			Code: adbc.StatusUnauthorized,
			Msg:  msg,
		}
	}

	return &tokenResponse, nil
}

const maxCredentialSize = 1 << 20 // 1 MiB

// credentialFileError drops the path from an *os.PathError, keeping the OS diagnostic.
func credentialFileError(err error) error {
	if pathErr, ok := errors.AsType[*os.PathError](err); ok {
		return pathErr.Err
	}
	return err
}

func readCredentialFile(filename string) ([]byte, error) {
	// O_NONBLOCK keeps the open from blocking on a FIFO before the file type is checked.
	f, err := os.OpenFile(filename, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, credentialFileError(err)
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return nil, credentialFileError(err)
	}
	// Not !IsRegular(): Windows reports reparse-point-backed regular files as fs.ModeIrregular.
	if info.Mode()&(fs.ModeDir|fs.ModeNamedPipe|fs.ModeSocket|fs.ModeDevice) != 0 {
		return nil, errors.New("credential file must be a regular file")
	}
	data, err := io.ReadAll(io.LimitReader(f, maxCredentialSize+1))
	if err != nil {
		return nil, credentialFileError(err)
	}
	if len(data) > maxCredentialSize {
		return nil, fmt.Errorf("credential file exceeds maximum size of %d bytes", maxCredentialSize)
	}
	// google.golang.org/api treats an empty byte slice in WithAuthCredentialsJSON
	// as unset and falls back to ADC, so reject empty or whitespace-only files here.
	if len(bytes.TrimSpace(data)) == 0 {
		return nil, errors.New("credential file is empty")
	}
	return data, nil
}

// credentialEnvelope holds the JSON fields that decide how the Google auth
// libraries load a credential.
type credentialEnvelope struct {
	Type              string              `json:"type"`
	Web               *json.RawMessage    `json:"web"`
	Installed         *json.RawMessage    `json:"installed"`
	SourceCredentials *credentialEnvelope `json:"source_credentials"`
}

func validateCredentialShape(cred *credentialEnvelope, isSource bool) (option.CredentialsType, error) {
	scope := "credential JSON"
	if isSource {
		scope = "'source_credentials'"
	}
	// A "web" or "installed" object marks an OAuth client file, which the Google
	// auth libraries look for before "type" at the top level.
	if cred.Web != nil || cred.Installed != nil {
		return "", fmt.Errorf("unsupported credential type in %s", scope)
	}
	if cred.Type == "" {
		return "", fmt.Errorf("missing 'type' field in %s", scope)
	}

	credType := option.CredentialsType(cred.Type)
	switch credType {
	case option.ServiceAccount, option.AuthorizedUser:
		return credType, nil
	case option.ImpersonatedServiceAccount, option.ExternalAccount:
		if !isSource {
			return credType, nil
		}
	}
	return "", fmt.Errorf("unsupported credential type in %s", scope)
}

func validateCredentialsJSON(data []byte, expectedType option.CredentialsType) (option.CredentialsType, error) {
	var cred credentialEnvelope
	if err := json.Unmarshal(data, &cred); err != nil {
		return "", errors.New("invalid credential JSON")
	}

	credType, err := validateCredentialShape(&cred, false)
	if err != nil {
		return "", err
	}
	if expectedType == "" {
		if credType != option.ServiceAccount {
			return "", fmt.Errorf("credential JSON has type %q, expected %q (set %s=%s explicitly)", credType, option.ServiceAccount, OptionAuthCredentialsType, credType)
		}
	} else if credType != expectedType {
		return "", fmt.Errorf("credential JSON has type %q, expected %q", credType, expectedType)
	}
	if credType == option.ImpersonatedServiceAccount {
		if cred.SourceCredentials == nil {
			return "", errors.New("missing 'source_credentials' field in credential JSON")
		}
		if _, err := validateCredentialShape(cred.SourceCredentials, true); err != nil {
			return "", err
		}
	}
	return credType, nil
}

func canonicalTableType(kind string) string {
	switch kind {
	case "BASE TABLE":
		return string(bigquery.RegularTable)
	case string(bigquery.MaterializedView):
		return "MATERIALIZED VIEW"
	default:
		return kind
	}
}

func (c *connectionImpl) GetObjects(ctx context.Context, depth adbc.ObjectDepth, catalog, schema, table, column *string, types []string) (array.RecordReader, error) {
	types = slices.Clone(types)
	for i, kind := range types {
		types[i] = canonicalTableType(kind)
	}
	return driverbase.EnumerateObjects(ctx, c, c.Alloc, -1, depth, catalog, schema, table, column, types)
}
