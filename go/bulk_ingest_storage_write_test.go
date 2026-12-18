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
	"testing"

	"cloud.google.com/go/bigquery/storage/apiv1/storagepb"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestValidateCommitResponse(t *testing.T) {
	committed := timestamppb.Now()
	missing := &storagepb.StorageError{
		Code:         storagepb.StorageError_STREAM_NOT_FOUND,
		Entity:       "streams/one",
		ErrorMessage: "unknown stream",
	}
	finalized := &storagepb.StorageError{
		Code:         storagepb.StorageError_STREAM_FINALIZED,
		Entity:       "streams/two",
		ErrorMessage: "already finalized",
	}

	for _, tc := range []struct {
		name string
		resp *storagepb.BatchCommitWriteStreamsResponse
		want []string
	}{
		{
			name: "committed",
			resp: &storagepb.BatchCommitWriteStreamsResponse{CommitTime: committed},
		},
		{
			name: "stream error",
			resp: &storagepb.BatchCommitWriteStreamsResponse{StreamErrors: []*storagepb.StorageError{missing}},
			want: []string{"STREAM_NOT_FOUND", "streams/one", "unknown stream"},
		},
		{
			name: "multiple stream errors",
			resp: &storagepb.BatchCommitWriteStreamsResponse{StreamErrors: []*storagepb.StorageError{missing, finalized}},
			want: []string{"STREAM_NOT_FOUND", "streams/one", "unknown stream", "STREAM_FINALIZED", "streams/two", "already finalized"},
		},
		{
			name: "stream error with timestamp",
			resp: &storagepb.BatchCommitWriteStreamsResponse{CommitTime: committed, StreamErrors: []*storagepb.StorageError{missing}},
			want: []string{"STREAM_NOT_FOUND"},
		},
		{
			name: "missing timestamp",
			resp: &storagepb.BatchCommitWriteStreamsResponse{},
			want: []string{"missing commit timestamp"},
		},
		{
			name: "nil response",
			want: []string{"missing commit timestamp"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateCommitResponse(tc.resp)
			if tc.want == nil {
				require.NoError(t, err)
				return
			}
			var adbcErr adbc.Error
			require.ErrorAs(t, err, &adbcErr)
			require.Equal(t, adbc.StatusIO, adbcErr.Code)
			require.ErrorContains(t, err, "commit write streams")
			for _, detail := range tc.want {
				require.ErrorContains(t, err, detail)
			}
		})
	}
}

func TestStorageWriteFinalizeWithoutStream(t *testing.T) {
	impl := &storageWriteBulkIngestImpl{}
	require.NoError(t, impl.Finalize(context.Background(), true))
}
