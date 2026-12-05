package shard

import (
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func NewInterceptorBuilder() interceptors.InterceptorBuilder {
	enabled := &paramtable.Get().StreamingCfg.PKIndexEnabled
	if enabled.GetAsBool() && !HasEngineFactory() {
		panic(enabled.Key + " is true but this binary has no primary key index engine")
	}
	return &interceptorBuilder{}
}

type interceptorBuilder struct{}

func (b *interceptorBuilder) Build(param *interceptors.InterceptorBuildParam) interceptors.Interceptor {
	pkIndex := newPKIndexAdapter(param)
	if pkIndex != nil && param != nil {
		// Builders run in chain order; the lock interceptor reads PKIndexHook at append time.
		param.PKIndexHook = pkIndex
	}
	shardInterceptor := &shardInterceptor{
		shardManager: param.ShardManager,
		pkIndex:      pkIndex,
	}
	if schemaProvider, ok := param.ShardManager.(collectionSchemaProvider); ok {
		for collectionID, schemaInfo := range schemaProvider.GetAllCollectionSchemaInfos() {
			shardInterceptor.allocFunctionRunners(collectionID, schemaInfo.VChannel, schemaInfo.Schema)
		}
	}
	shardInterceptor.initOpTable()
	return shardInterceptor
}
