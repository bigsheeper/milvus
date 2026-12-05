// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package shard

import (
	"context"
	"fmt"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/redo"
	"github.com/milvus-io/milvus/internal/util/function"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

var _ interceptors.WriteHook = (*pkIndexAdapter)(nil)

type pkIndexAttemptKey struct{}

// pkIndexAttempt carries the primary key index decision of one append attempt
// from the lock interceptor (Acquire) into the shard interceptor (applyInPlace)
// and back to the release callback.
type pkIndexAttempt struct {
	target               *pkIndexTarget
	companionDeletePKs   []dedup.PK
	addedDeleteKeys      int
	rejectedBeforeAppend bool
}

func getPKIndexAttempt(ctx context.Context) *pkIndexAttempt {
	attempt, _ := ctx.Value(pkIndexAttemptKey{}).(*pkIndexAttempt)
	return attempt
}

// markRejectedBeforeAppend records that the shard interceptor rejected this
// attempt before calling the downstream append, so release can remove the
// in-flight registration immediately instead of marking it in-doubt.
func (a *pkIndexAttempt) markRejectedBeforeAppend() {
	if a != nil {
		a.rejectedBeforeAppend = true
	}
}

func noopPKIndexRelease(error) {}

// messageTimeTickOrZero returns msg.TimeTick() when a timetick has been
// assigned to msg, or 0 otherwise (calling msg.TimeTick() without _tt panics).
func messageTimeTickOrZero(msg message.MutableMessage) uint64 {
	if !msg.Properties().Exist("_tt") {
		return 0
	}
	return msg.TimeTick()
}

// pkIndexAdapter bridges the WAL lock and shard interceptors with the per-vchannel
// dedup.Decider. It owns the vchannel target registry and metrics.
type pkIndexAdapter struct {
	registry *pkIndexRegistry
	metrics  *pkindexMetrics
}

func newPKIndexAdapter(param *interceptors.InterceptorBuildParam) *pkIndexAdapter {
	enabled := &paramtable.Get().StreamingCfg.PKIndexEnabled
	if !enabled.GetAsBool() {
		return nil
	}
	if !HasEngineFactory() {
		panic(enabled.Key + " is true but this binary has no primary key index engine")
	}

	ctx := context.TODO()
	if param != nil && param.Context != nil {
		ctx = param.Context
	}
	reg := newPKIndexRegistry()
	if param != nil {
		if provider, ok := param.ShardManager.(collectionSchemaProvider); ok {
			for collectionID, info := range provider.GetAllCollectionSchemaInfos() {
				if _, err := reg.add(ctx, info.VChannel, collectionID, info.Schema); err != nil {
					panic(fmt.Sprintf("create primary key index of vchannel %s at wal open: %v", info.VChannel, err))
				}
			}
		}
	}
	return &pkIndexAdapter{
		registry: reg,
		metrics:  newPKIndexMetrics(),
	}
}

// Acquire implements interceptors.WriteHook. It runs inside the lock interceptor
// under the shared vchannel lock, before RowLock and before TimeTick allocates
// the write visibility timestamp.
func (a *pkIndexAdapter) Acquire(ctx context.Context, msg message.MutableMessage) (context.Context, func(error), error) {
	if a == nil {
		return ctx, noopPKIndexRelease, nil
	}
	switch msg.MessageType() {
	case message.MessageTypeInsert, message.MessageTypeUpsert:
	default:
		return ctx, noopPKIndexRelease, nil
	}
	if funcutil.IsControlChannel(msg.VChannel()) || msg.ReplicateHeader() != nil {
		return ctx, noopPKIndexRelease, nil
	}
	t := a.registry.get(msg.VChannel())
	if t == nil {
		return ctx, noopPKIndexRelease, nil
	}
	if msg.TxnContext() != nil {
		return ctx, nil, status.NewUnrecoverableError(
			"transactional %s is not supported when primary key index is enabled on vchannel %s",
			msg.MessageType(), msg.VChannel(),
		)
	}
	if msg.Version() != message.VersionV2 {
		return ctx, nil, status.NewUnrecoverableError(
			"legacy %s version %s is not supported when primary key index is enabled on vchannel %s",
			msg.MessageType(), msg.Version(), msg.VChannel(),
		)
	}

	projection, err := message.ReadInsertOrUpsertProjection(ctx, msg)
	if err != nil {
		return ctx, nil, status.RowWriteDecodeError(ctx, err)
	}
	pks, err := extractUniquePKs(projection, t.pkDataType, msg.VChannel())
	if err != nil {
		return ctx, nil, err
	}

	start := time.Now()
	intent, err := t.decider.Decide(ctx, dedup.DecideRequest{PKs: pks})
	if err != nil {
		var waitErr *dedup.WaitError
		if errors.As(err, &waitErr) {
			vchannel := msg.VChannel()
			return ctx, nil, &interceptors.WaitRequiredError{
				Wait: func(wctx context.Context) error {
					werr := waitErr.Wait(wctx)
					if errors.Is(werr, engine.ErrClosed) {
						return status.NewOnShutdownError("primary key index of vchannel %s is closed", vchannel)
					}
					return werr
				},
			}
		}
		if errors.Is(err, engine.ErrClosed) {
			return ctx, nil, status.NewOnShutdownError("primary key index of vchannel %s is closed", msg.VChannel())
		}
		if ctx.Err() != nil {
			return ctx, nil, ctx.Err()
		}
		return ctx, nil, status.NewInner("primary key index decision failed on vchannel %s: %v", msg.VChannel(), err)
	}
	a.metrics.observeDecide(time.Since(start), intent.LockWait(), len(pks), len(intent.CompanionDeletePKs()))

	attempt := &pkIndexAttempt{
		target:             t,
		companionDeletePKs: intent.CompanionDeletePKs(),
	}
	beforeTT := messageTimeTickOrZero(msg)
	release := func(appendErr error) {
		if appendErr == nil {
			intent.Appended(msg.TimeTick())
			if attempt.addedDeleteKeys > 0 {
				a.metrics.observeCompanionDelete(attempt.addedDeleteKeys)
			}
			return
		}
		newTT := messageTimeTickOrZero(msg)
		var prepErr *function.PreparationRequiredError
		if attempt.rejectedBeforeAppend ||
			newTT == 0 ||
			newTT == beforeTT ||
			errors.Is(appendErr, redo.ErrRedo) ||
			errors.As(appendErr, &prepErr) {
			intent.NotAppended()
			return
		}
		intent.InDoubt(newTT)
	}
	return context.WithValue(ctx, pkIndexAttemptKey{}, attempt), release, nil
}

// applyInPlace attaches companion all-partitions delete effects to the current
// Insert V2 or Upsert V2 message in place.
//
// For Insert V2 with companion delete PKs, the message is promoted in place to
// Upsert V2 while keeping its field-1 InsertRows bytes untouched.
// For Upsert V2, only companion delete PKs not already covered by an existing
// AllPartitions delete effect are appended; existing partition-scoped delete
// effects are preserved untouched.
//
// When mutated is true, the caller must invalidate any locally cached projection
// and invoke undo if the append fails or redoes.
func (a *pkIndexAdapter) applyInPlace(
	ctx context.Context,
	msg message.MutableMessage,
	typedInsert message.MutableInsertMessageV2,
	typedUpsert message.MutableUpsertMessageV2,
	mutable *mutableInsertOrUpsert,
	readProjection func() (*message.InsertOrUpsertProjection, error),
) (undo func(), mutated bool, err error) {
	if a == nil {
		return nil, false, nil
	}
	attempt := getPKIndexAttempt(ctx)
	if attempt == nil || len(attempt.companionDeletePKs) == 0 {
		return nil, false, nil
	}

	switch msg.MessageType() {
	case message.MessageTypeInsert:
		effect := &messagespb.UpsertDeleteEffect{
			Scope:     &messagespb.UpsertDeleteEffect_AllPartitions{AllPartitions: &messagespb.UpsertAllPartitions{}},
			KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: pksToProtoIDs(attempt.target.pkDataType, attempt.companionDeletePKs)},
		}
		promoted, restore, err := message.PromoteInsertToUpsertWithDeleteEffects(ctx, typedInsert, []*messagespb.UpsertDeleteEffect{effect})
		if err != nil {
			return nil, false, insertOrUpsertBodyDecodeError(ctx, err)
		}
		mutable.header.DeleteRows = promoted.Header().DeleteRows
		mutable.overwriteHeader = func() {
			promoted.OverwriteHeader(&message.UpsertMessageHeader{
				CollectionId:  mutable.header.CollectionId,
				Partitions:    mutable.header.Partitions,
				SchemaVersion: mutable.header.SchemaVersion,
				DeleteRows:    mutable.header.DeleteRows,
			})
		}
		attempt.addedDeleteKeys = len(attempt.companionDeletePKs)
		return restore, true, nil

	case message.MessageTypeUpsert:
		proj, err := readProjection()
		if err != nil {
			return nil, false, insertOrUpsertBodyDecodeError(ctx, err)
		}
		missing := uncoveredCompanionPKs(proj, attempt.target.pkDataType, attempt.companionDeletePKs)
		if len(missing) == 0 {
			return nil, false, nil
		}
		existing := proj.GetDeleteEffects()
		merged := make([]*messagespb.UpsertDeleteEffect, 0, len(existing)+1)
		merged = append(merged, existing...)
		merged = append(merged, &messagespb.UpsertDeleteEffect{
			Scope:     &messagespb.UpsertDeleteEffect_AllPartitions{AllPartitions: &messagespb.UpsertAllPartitions{}},
			KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: pksToProtoIDs(attempt.target.pkDataType, missing)},
		})
		restore, err := message.ReplaceUpsertDeleteEffectsWithUndo(ctx, typedUpsert, merged)
		if err != nil {
			return nil, false, insertOrUpsertBodyDecodeError(ctx, err)
		}
		mutable.header.DeleteRows = typedUpsert.Header().DeleteRows
		attempt.addedDeleteKeys = len(missing)
		return restore, true, nil

	default:
		return nil, false, nil
	}
}

func (a *pkIndexAdapter) addCollection(ctx context.Context, vchannel string, collectionID int64, schema *schemapb.CollectionSchema) (bool, error) {
	if a == nil || funcutil.IsControlChannel(vchannel) {
		return false, nil
	}
	return a.registry.add(ctx, vchannel, collectionID, schema)
}

func (a *pkIndexAdapter) removeCollection(ctx context.Context, vchannel string) {
	if a == nil || funcutil.IsControlChannel(vchannel) {
		return
	}
	a.registry.remove(ctx, vchannel)
}

func (a *pkIndexAdapter) close(ctx context.Context) {
	if a == nil {
		return
	}
	a.registry.close(ctx)
}

func extractUniquePKs(projection *message.InsertOrUpsertProjection, pkDataType schemapb.DataType, vchannel string) ([]dedup.PK, error) {
	rows := projection.GetRows()
	ids := rows.GetPrimaryKeys()
	switch pkDataType {
	case schemapb.DataType_Int64:
		if ids.GetIntId() == nil {
			if len(rows.GetRowIds().GetData()) == 0 {
				return nil, nil
			}
			return nil, status.NewUnrecoverableError("primary key type mismatch on vchannel %s: expected Int64", vchannel)
		}
		data := ids.GetIntId().GetData()
		seen := make(map[int64]struct{}, len(data))
		pks := make([]dedup.PK, len(data))
		for i, v := range data {
			if _, dup := seen[v]; dup {
				return nil, status.NewInvalidArgument("duplicate primary key %d in a single batch on vchannel %s", v, vchannel)
			}
			seen[v] = struct{}{}
			pks[i] = dedup.Int64PK(v)
		}
		return pks, nil

	case schemapb.DataType_VarChar:
		if ids.GetStrId() == nil {
			if len(rows.GetRowIds().GetData()) == 0 {
				return nil, nil
			}
			return nil, status.NewUnrecoverableError("primary key type mismatch on vchannel %s: expected VarChar", vchannel)
		}
		data := ids.GetStrId().GetData()
		seen := make(map[string]struct{}, len(data))
		pks := make([]dedup.PK, len(data))
		for i, v := range data {
			if _, dup := seen[v]; dup {
				return nil, status.NewInvalidArgument("duplicate primary key %q in a single batch on vchannel %s", v, vchannel)
			}
			seen[v] = struct{}{}
			pks[i] = dedup.VarCharPK(v)
		}
		return pks, nil

	default:
		return nil, status.NewUnrecoverableError("unsupported primary key data type %s on vchannel %s", pkDataType, vchannel)
	}
}

// uncoveredCompanionPKs returns the subset of companionPKs not already covered
// by an existing AllPartitions delete effect in proj. Partition-scoped delete
// effects do not cover old rows in other partitions and are ignored here.
func uncoveredCompanionPKs(proj *message.InsertOrUpsertProjection, pkDataType schemapb.DataType, companionPKs []dedup.PK) []dedup.PK {
	effects := proj.GetDeleteEffects()
	if len(effects) == 0 {
		return companionPKs
	}

	switch pkDataType {
	case schemapb.DataType_Int64:
		var covered map[int64]struct{}
		for _, effect := range effects {
			if effect.GetAllPartitions() == nil {
				continue
			}
			keys := effect.GetPrimaryKeys()
			if effect.GetAllInsertedKeys() != nil {
				keys = proj.GetRows().GetPrimaryKeys()
			}
			data := keys.GetIntId().GetData()
			if len(data) == 0 {
				continue
			}
			if covered == nil {
				covered = make(map[int64]struct{}, len(data))
			}
			for _, v := range data {
				covered[v] = struct{}{}
			}
		}
		if len(covered) == 0 {
			return companionPKs
		}
		var missing []dedup.PK
		for _, pk := range companionPKs {
			if _, ok := covered[pk.Int64()]; !ok {
				missing = append(missing, pk)
			}
		}
		return missing

	case schemapb.DataType_VarChar:
		var covered map[string]struct{}
		for _, effect := range effects {
			if effect.GetAllPartitions() == nil {
				continue
			}
			keys := effect.GetPrimaryKeys()
			if effect.GetAllInsertedKeys() != nil {
				keys = proj.GetRows().GetPrimaryKeys()
			}
			data := keys.GetStrId().GetData()
			if len(data) == 0 {
				continue
			}
			if covered == nil {
				covered = make(map[string]struct{}, len(data))
			}
			for _, v := range data {
				covered[v] = struct{}{}
			}
		}
		if len(covered) == 0 {
			return companionPKs
		}
		var missing []dedup.PK
		for _, pk := range companionPKs {
			if _, ok := covered[pk.VarChar()]; !ok {
				missing = append(missing, pk)
			}
		}
		return missing

	default:
		return companionPKs
	}
}

func pksToProtoIDs(pkDataType schemapb.DataType, pks []dedup.PK) *schemapb.IDs {
	switch pkDataType {
	case schemapb.DataType_Int64:
		data := make([]int64, len(pks))
		for i, pk := range pks {
			data[i] = pk.Int64()
		}
		return &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: data}}}
	case schemapb.DataType_VarChar:
		data := make([]string, len(pks))
		for i, pk := range pks {
			data[i] = pk.VarChar()
		}
		return &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: data}}}
	default:
		panic(fmt.Sprintf("unsupported primary key data type %s", pkDataType))
	}
}
