package engine

import (
	"bytes"
	"github.com/ByteStorage/FlyDB/config"
	"github.com/ByteStorage/FlyDB/db/index"
)

// Iterator iterator
type Iterator struct {
	indexIter index.Iterator
	db        *DB
	options   config.IteratorOptions
	err       error
}

// NewIterator Initializes the iterator
func (db *DB) NewIterator(opt config.IteratorOptions) *Iterator {
	indexIter := db.index.Iterator(opt.Reverse)
	return &Iterator{
		indexIter: indexIter,
		db:        db,
		options:   opt,
	}
}

func (it *Iterator) Rewind() {
	it.err = nil
	it.indexIter.Rewind()
	it.skipToNext()
}

func (it *Iterator) Seek(key []byte) {
	it.err = nil
	it.indexIter.Seek(key)
	it.skipToNext()
}

func (it *Iterator) Next() {
	it.err = nil
	it.indexIter.Next()
	it.skipToNext()
}

func (it *Iterator) Valid() bool {
	return it.indexIter.Valid()
}

func (it *Iterator) Key() []byte {
	return it.indexIter.Key()
}

func (it *Iterator) Value() ([]byte, error) {
	logRecordPst := it.indexIter.Value()
	it.db.lock.RLock()
	defer it.db.lock.RUnlock()

	value, err := it.db.getValueByPosition(logRecordPst)
	it.err = err
	return value, err
}

// Err returns the error from the last Value call, if any.
func (it *Iterator) Err() error {
	return it.err
}

// Error returns the error from the last Value call, if any.
func (it *Iterator) Error() error {
	return it.err
}

func (it *Iterator) Close() {
	it.indexIter.Close()
}

// According to the key passed by Prefix,
// the key is equal to the key prefix in the iterator.
// If it is not equal, the next iteration is performed
func (it *Iterator) skipToNext() {
	prefixLen := len(it.options.Prefix)
	if prefixLen == 0 {
		return
	}

	for ; it.indexIter.Valid(); it.indexIter.Next() {
		key := it.indexIter.Key()

		// Check if the key has the desired prefix
		if prefixLen <= len(key) && bytes.Equal(it.options.Prefix, key[:prefixLen]) {
			break
		}
	}
}
