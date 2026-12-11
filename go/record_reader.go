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
	"errors"
	"fmt"
	"log"
	"log/slog"
	"math"
	"sync"
	"sync/atomic"

	"cloud.google.com/go/bigquery"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// MetadataKeyBigqueryQueryID is the Arrow schema metadata key under which the
// driver publishes the BigQuery job ID that produced the result set.
const MetadataKeyBigqueryQueryID = "BIGQUERY:query_id"

type reader struct {
	refCount   int64
	schema     *arrow.Schema
	chs        []chan arrow.RecordBatch
	curChIndex int
	rec        arrow.RecordBatch
	errMu      sync.RWMutex
	err        error

	cancelFn context.CancelFunc
}

func checkContext(ctx context.Context, maybeErr error) error {
	if maybeErr != nil {
		return maybeErr
	} else if errors.Is(ctx.Err(), context.Canceled) {
		return adbc.Error{Msg: ctx.Err().Error(), Code: adbc.StatusCancelled}
	} else if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return adbc.Error{Msg: ctx.Err().Error(), Code: adbc.StatusTimeout}
	}
	return ctx.Err()
}

func getQueryParameter(values arrow.RecordBatch, row int, parameterMode string) ([]bigquery.QueryParameter, error) {
	parameters := make([]bigquery.QueryParameter, values.NumCols())
	includeName := parameterMode == OptionValueQueryParameterModeNamed
	schema := values.Schema()
	for i, v := range values.Columns() {
		pi, err := arrowValueToQueryParameterValue(schema.Field(i), v, row)
		if err != nil {
			return nil, err
		}
		parameters[i] = pi
		if includeName {
			parameters[i].Name = values.ColumnName(i)
		}
	}
	return parameters, nil
}

const maxQueryResultBufferSize = 1 << 20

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

// pumpRecordBatches streams all batches from source into ch until source is
// exhausted, fails, or ctx is cancelled. It always releases source.
func pumpRecordBatches(ctx context.Context, source array.RecordReader, ch chan<- arrow.RecordBatch) error {
	defer source.Release()
	for ctx.Err() == nil && source.Next() {
		rec := source.RecordBatch()
		if ctx.Err() != nil {
			return checkContext(ctx, nil)
		}
		rec.Retain()
		select {
		case ch <- rec:
		case <-ctx.Done():
			rec.Release()
			return checkContext(ctx, nil)
		}
	}
	return checkContext(ctx, source.Err())
}

// newStreamingReader constructs a reader backed by a single buffered channel
// and runs produce in a background goroutine. newStreamingReader exclusively
// owns closing ch, guaranteeing that any error returned by produce is stored
// before ch is closed and that no writer can send on a closed channel.
// If cancelFn is non-nil, the caller has already derived ctx with cancelFn and
// transfers ownership of cancelFn to the reader; otherwise newStreamingReader
// derives a cancellable child context from ctx.
func newStreamingReader(ctx context.Context, cancelFn context.CancelFunc, schema *arrow.Schema, resultRecordBufferSize int, produce func(ctx context.Context, ch chan<- arrow.RecordBatch) error) (*reader, error) {
	if _, err := validatePositiveIntOption(OptionQueryResultBufferSize, int64(resultRecordBufferSize), maxQueryResultBufferSize); err != nil {
		return nil, err
	}

	if cancelFn == nil {
		ctx, cancelFn = context.WithCancel(ctx)
	}
	ch := make(chan arrow.RecordBatch, resultRecordBufferSize)
	rdr := &reader{
		refCount: 1,
		chs:      []chan arrow.RecordBatch{ch},
		cancelFn: cancelFn,
		schema:   schema,
	}

	go func() {
		defer func() {
			cancelFn()
			close(ch)
		}()
		if err := produce(ctx, ch); err != nil {
			rdr.setError(err)
		}
	}()

	return rdr, nil
}

func newEmptyReader(schema *arrow.Schema) *reader {
	if schema == nil {
		schema = arrow.NewSchema([]arrow.Field{}, nil)
	}
	ch := make(chan arrow.RecordBatch)
	close(ch)
	return &reader{
		refCount: 1,
		chs:      []chan arrow.RecordBatch{ch},
		cancelFn: func() {},
		schema:   schema,
	}
}

func executeParameterizedRow(ctx context.Context, logger *slog.Logger, client *bigquery.Client, query *bigquery.Query, rec arrow.RecordBatch, row int, parameterMode string, alloc memory.Allocator, st *statement) (*ipc.Reader, *arrow.Schema, int64, bool, error) {
	if ctx.Err() != nil {
		return nil, nil, -1, false, checkContext(ctx, nil)
	}
	parameters, err := getQueryParameter(rec, row, parameterMode)
	if err != nil {
		return nil, nil, -1, false, err
	}
	if parameters != nil {
		query.Parameters = parameters
	}

	arrowIterator, jobStatistics, jobID, rows, err := runQuery(ctx, logger, client, query, false, st)
	if err != nil {
		return nil, nil, -1, false, err
	}
	ipcRdr, schema, err := ipcReaderFromArrowIterator(arrowIterator, jobStatistics, jobID, alloc)
	if err != nil {
		return nil, nil, -1, false, err
	}
	_, isEmpty := arrowIterator.(emptyArrowIterator)
	return ipcRdr, schema, rows, isEmpty, nil
}

type parameterizedRowExec func(ctx context.Context, batch arrow.RecordBatch, row int) (array.RecordReader, *arrow.Schema, int64, bool, error)

func validateResultSchema(expected, actual *arrow.Schema) error {
	if expected == nil && actual == nil {
		return nil
	}
	if expected == nil || actual == nil || !expected.Equal(actual) {
		return adbc.Error{
			Code: adbc.StatusInternal,
			Msg:  fmt.Sprintf("[bq] parameterized query returned mismatched schema: expected %v, got %v", expected, actual),
		}
	}
	return nil
}

// newRecordReader executes a plain or parameterized query and returns a
// streaming RecordReader backed by newStreamingReader.
func newRecordReader(ctx context.Context, logger *slog.Logger, client *bigquery.Client, query *bigquery.Query, boundParameters array.RecordReader, parameterMode string, alloc memory.Allocator, resultRecordBufferSize, prefetchConcurrency int, st *statement) (array.RecordReader, int64, error) {
	if boundParameters == nil {
		return runPlainQuery(ctx, logger, client, query, alloc, resultRecordBufferSize, st)
	}
	return newParameterizedRecordReader(ctx, boundParameters, resultRecordBufferSize, prefetchConcurrency, func(ctx context.Context, batch arrow.RecordBatch, row int) (array.RecordReader, *arrow.Schema, int64, bool, error) {
		return executeParameterizedRow(ctx, logger, client, query, batch, row, parameterMode, alloc, st)
	})
}

func newParameterizedRecordReader(ctx context.Context, boundParameters array.RecordReader, resultRecordBufferSize, prefetchConcurrency int, execRow parameterizedRowExec) (array.RecordReader, int64, error) {
	releaseParams := true
	defer func() {
		if releaseParams {
			boundParameters.Release()
		}
	}()

	if _, err := validatePositiveIntOption(OptionQueryResultBufferSize, int64(resultRecordBufferSize), maxQueryResultBufferSize); err != nil {
		return nil, -1, err
	}
	if _, err := validatePositiveIntOption(OptionQueryPrefetchConcurrency, int64(prefetchConcurrency), math.MaxInt); err != nil {
		return nil, -1, err
	}

	streamCtx, cancelFn := context.WithCancel(ctx)
	handedOff := false
	defer func() {
		if !handedOff {
			cancelFn()
		}
	}()

	var (
		schema     *arrow.Schema
		totalRows  int64
		firstRdr   array.RecordReader
		pendingRec arrow.RecordBatch
		startRow   int
	)

	for streamCtx.Err() == nil && boundParameters.Next() {
		rec := boundParameters.RecordBatch()
		for i := range int(rec.NumRows()) {
			rowRdr, rowSchema, rows, isEmpty, err := execRow(streamCtx, rec, i)
			if err != nil {
				return nil, -1, err
			}
			schema = rowSchema

			if isEmpty {
				rowRdr.Release()
				if rows >= 0 && totalRows >= 0 {
					totalRows += rows
				} else {
					totalRows = -1
				}
				continue
			}

			firstRdr = rowRdr
			if i+1 < int(rec.NumRows()) {
				pendingRec = rec
				pendingRec.Retain()
				startRow = i + 1
			}
			totalRows = -1
			break
		}
		if firstRdr != nil {
			break
		}
	}

	if firstRdr == nil {
		if err := boundParameters.Err(); err != nil {
			return nil, -1, err
		}
		if err := checkContext(streamCtx, nil); err != nil {
			return nil, -1, err
		}
		return newEmptyReader(schema), totalRows, nil
	}

	releaseParams = false
	rdr, err := newStreamingReader(streamCtx, cancelFn, schema, resultRecordBufferSize, func(ctx context.Context, ch chan<- arrow.RecordBatch) error {
		defer func() {
			if pendingRec != nil {
				pendingRec.Release()
			}
			boundParameters.Release()
		}()

		if err := pumpRecordBatches(ctx, firstRdr, ch); err != nil {
			return err
		}

		runRemainingBatch := func(batch arrow.RecordBatch, fromRow int) error {
			for i := fromRow; i < int(batch.NumRows()); i++ {
				if ctx.Err() != nil {
					return checkContext(ctx, nil)
				}
				rowRdr, rowSchema, _, isEmpty, err := execRow(ctx, batch, i)
				if err != nil {
					return err
				}
				if isEmpty {
					rowRdr.Release()
					continue
				}
				if err := validateResultSchema(schema, rowSchema); err != nil {
					rowRdr.Release()
					return err
				}
				if err := pumpRecordBatches(ctx, rowRdr, ch); err != nil {
					return err
				}
			}
			return nil
		}

		if pendingRec != nil {
			err := runRemainingBatch(pendingRec, startRow)
			pendingRec.Release()
			pendingRec = nil
			if err != nil {
				return err
			}
		}

		for ctx.Err() == nil && boundParameters.Next() {
			batch := boundParameters.RecordBatch()
			if batch.NumRows() == 0 {
				continue
			}
			if err := runRemainingBatch(batch, 0); err != nil {
				return err
			}
		}
		return checkContext(ctx, boundParameters.Err())
	})
	if err != nil {
		firstRdr.Release()
		if pendingRec != nil {
			pendingRec.Release()
		}
		releaseParams = true
		return nil, -1, err
	}
	handedOff = true
	return rdr, totalRows, nil
}

func (r *reader) Retain() {
	atomic.AddInt64(&r.refCount, 1)
}

func (r *reader) Release() {
	if atomic.AddInt64(&r.refCount, -1) == 0 {
		if r.rec != nil {
			r.rec.Release()
		}
		r.cancelFn()
		for _, ch := range r.chs {
			for rec := range ch {
				rec.Release()
			}
		}
	}
}

func (r *reader) Err() error {
	r.errMu.RLock()
	defer r.errMu.RUnlock()
	return r.err
}

func (r *reader) setError(err error) {
	r.errMu.Lock()
	r.err = errors.Join(r.err, err)
	r.errMu.Unlock()
}

func (r *reader) Next() bool {
	if r.rec != nil {
		r.rec.Release()
		r.rec = nil
	}

	if r.curChIndex >= len(r.chs) {
		return false
	}
	var ok bool
	for r.curChIndex < len(r.chs) {
		if r.rec, ok = <-r.chs[r.curChIndex]; ok {
			break
		}
		r.curChIndex++
	}
	return r.rec != nil
}

func (r *reader) Schema() *arrow.Schema {
	return r.schema
}

func (r *reader) Record() arrow.RecordBatch {
	return r.rec
}

func (r *reader) RecordBatch() arrow.RecordBatch {
	return r.rec
}

type emptyArrowIterator struct {
	schema bigquery.Schema
}

func (e emptyArrowIterator) Next() (*bigquery.ArrowRecordBatch, error) {
	return nil, errors.New("Next should never be invoked on an empty iterator")
}

func (e emptyArrowIterator) Schema() bigquery.Schema {
	return e.schema
}

func (e emptyArrowIterator) SerializedArrowSchema() []byte {
	emptySchema := arrow.NewSchema([]arrow.Field{}, nil)

	var buf bytes.Buffer
	writer := ipc.NewWriter(&buf, ipc.WithSchema(emptySchema))

	err := writer.Close()
	if err != nil {
		log.Fatalf("Error serializing an empty schema: %v", err)
	}

	return buf.Bytes()
}

var _ array.RecordReader = (*reader)(nil)
