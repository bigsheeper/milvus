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
	"sync"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// pkIndexTarget is what the write path needs to decide writes of one vchannel.
type pkIndexTarget struct {
	decider      dedup.Decider
	engine       Engine
	collectionID int64
	pkFieldID    int64
	pkDataType   schemapb.DataType
}

// pkIndexRegistry maps vchannels to their primary key index targets.
type pkIndexRegistry struct {
	mu      sync.RWMutex
	targets map[string]*pkIndexTarget
}

func newPKIndexRegistry() *pkIndexRegistry {
	return &pkIndexRegistry{targets: make(map[string]*pkIndexTarget)}
}

func (r *pkIndexRegistry) get(vchannel string) *pkIndexTarget {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.targets[vchannel]
}

// add creates the target of a vchannel and reports whether this call created
// it. It creates none, and returns false and nil, when the collection has an
// autoID primary key or the target already exists. It returns an error when
// the schema has no usable primary key or the engine cannot be created.
//
// TODO: replace the global switch with per-collection PRIMARY_KEY index enablement once delivered to streamingnode.
func (r *pkIndexRegistry) add(ctx context.Context, vchannel string, collectionID int64, schema *schemapb.CollectionSchema) (bool, error) {
	pkField, err := typeutil.GetPrimaryFieldSchema(schema)
	if err != nil {
		return false, err
	}
	if pkField.GetAutoID() {
		mlog.Info(ctx, "collection has an autoID primary key, it gets no primary key index",
			mlog.FieldVChannel(vchannel), mlog.FieldCollectionID(collectionID))
		return false, nil
	}
	if dt := pkField.GetDataType(); dt != schemapb.DataType_Int64 && dt != schemapb.DataType_VarChar {
		return false, merr.WrapErrServiceInternalMsg("primary key of collection %d has unsupported data type %s", collectionID, dt)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	// A vchannel name embeds the ID of its collection, so an existing target of
	// this name cannot belong to another collection and is kept as it is.
	if _, ok := r.targets[vchannel]; ok {
		return false, nil
	}
	eng, err := newEngine(vchannel)
	if err != nil {
		return false, err
	}
	// The primary key field is cached for the life of the target. It stays valid
	// because a schema change can neither drop the primary key field nor alter
	// its ID or data type.
	r.targets[vchannel] = &pkIndexTarget{
		decider:      dedup.New(vchannel, eng, dedup.Config{}),
		engine:       eng,
		collectionID: collectionID,
		pkFieldID:    pkField.GetFieldID(),
		pkDataType:   pkField.GetDataType(),
	}
	mlog.Info(ctx, "primary key index of vchannel created",
		mlog.FieldVChannel(vchannel), mlog.FieldCollectionID(collectionID))
	return true, nil
}

func (r *pkIndexRegistry) remove(ctx context.Context, vchannel string) {
	r.mu.Lock()
	t, ok := r.targets[vchannel]
	delete(r.targets, vchannel)
	r.mu.Unlock()
	if !ok {
		return
	}
	closePKIndexTarget(ctx, vchannel, t)
}

func (r *pkIndexRegistry) close(ctx context.Context) {
	r.mu.Lock()
	targets := r.targets
	r.targets = make(map[string]*pkIndexTarget)
	r.mu.Unlock()
	for vchannel, t := range targets {
		closePKIndexTarget(ctx, vchannel, t)
	}
}

func closePKIndexTarget(ctx context.Context, vchannel string, t *pkIndexTarget) {
	t.decider.Close()
	if err := t.engine.Close(); err != nil {
		mlog.Warn(ctx, "failed to close primary key index engine of vchannel",
			mlog.FieldVChannel(vchannel), mlog.Err(err))
	}
}
