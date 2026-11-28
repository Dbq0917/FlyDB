package index

import (
	"testing"

	"github.com/ByteStorage/FlyDB/db/data"
	"github.com/stretchr/testify/assert"
)

func TestIndexPutKeepsNewestPosition(t *testing.T) {
	tests := []struct {
		name string
		new  func() Indexer
	}{
		{name: "btree", new: func() Indexer { return NewBTree() }},
		{name: "art", new: func() Indexer { return NewART() }},
		{name: "skiplist", new: func() Indexer { return NewSkipList() }},
		{name: "art-with-bloom", new: func() Indexer { return NewARTWithBloom() }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			idx := tt.new()
			key := []byte("same-key")

			assert.True(t, idx.Put(key, &data.LogRecordPst{Fid: 2, Offset: 10}))
			assert.True(t, idx.Put(key, &data.LogRecordPst{Fid: 1, Offset: 999}))
			assert.Equal(t, &data.LogRecordPst{Fid: 2, Offset: 10}, idx.Get(key))

			assert.True(t, idx.Put(key, &data.LogRecordPst{Fid: 2, Offset: 9}))
			assert.Equal(t, &data.LogRecordPst{Fid: 2, Offset: 10}, idx.Get(key))

			assert.True(t, idx.Put(key, &data.LogRecordPst{Fid: 2, Offset: 11}))
			assert.Equal(t, &data.LogRecordPst{Fid: 2, Offset: 11}, idx.Get(key))
		})
	}
}
