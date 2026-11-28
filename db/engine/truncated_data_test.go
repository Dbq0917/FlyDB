package engine

import (
	"bytes"
	"fmt"
	"os"
	"testing"

	"github.com/ByteStorage/FlyDB/config"
	data2 "github.com/ByteStorage/FlyDB/db/data"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newFileIODB(t *testing.T) (*DB, config.Options) {
	t.Helper()

	opts := config.DefaultOptions
	opts.DirPath = t.TempDir()
	opts.DataFileSize = 1024 * 1024
	opts.FIOType = config.FileIOType

	db, err := NewDB(opts)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = db.Close()
	})

	return db, opts
}

func truncateDataFile(t *testing.T, opts config.Options, bytesToKeep int64) {
	t.Helper()

	path := data2.GetDataFileName(opts.DirPath, 0)
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Greater(t, info.Size(), bytesToKeep)
	require.NoError(t, os.Truncate(path, bytesToKeep))
}

func TestGetReturnsReadErrorForTruncatedRecord(t *testing.T) {
	db, opts := newFileIODB(t)

	goodKey := []byte("good")
	badKey := []byte("bad")
	require.NoError(t, db.Put(goodKey, []byte("good value")))
	require.NoError(t, db.Put(badKey, []byte("value that will be truncated")))
	require.NoError(t, db.Sync())

	path := data2.GetDataFileName(opts.DirPath, 0)
	info, err := os.Stat(path)
	require.NoError(t, err)
	truncateDataFile(t, opts, info.Size()-1)

	value, err := db.Get(badKey)
	assert.Error(t, err)
	assert.Nil(t, value)

	value, err = db.Get(goodKey)
	require.NoError(t, err)
	assert.Equal(t, []byte("good value"), value)
}

func TestFoldReportsTruncatedRecordAndContinues(t *testing.T) {
	db, opts := newFileIODB(t)

	require.NoError(t, db.Put([]byte("a"), []byte("value-a")))
	require.NoError(t, db.Put([]byte("b"), []byte("value-b")))
	require.NoError(t, db.Put([]byte("c"), []byte("value-c")))
	require.NoError(t, db.Sync())

	path := data2.GetDataFileName(opts.DirPath, 0)
	info, err := os.Stat(path)
	require.NoError(t, err)
	truncateDataFile(t, opts, info.Size()-1)

	var goodRecords, failedRecords int
	var failedKey []byte
	err = db.Fold(func(key []byte, value []byte, foldErr error) bool {
		if foldErr != nil {
			failedRecords++
			failedKey = append([]byte(nil), key...)
			return true
		}
		assert.NotNil(t, value)
		goodRecords++
		return true
	})
	require.NoError(t, err)
	assert.Equal(t, 2, goodRecords)
	assert.Equal(t, 1, failedRecords)
	assert.Equal(t, []byte("c"), failedKey)
}

func TestIteratorReportsTruncatedRecord(t *testing.T) {
	db, opts := newFileIODB(t)

	require.NoError(t, db.Put([]byte("a"), []byte("value-a")))
	require.NoError(t, db.Put([]byte("b"), []byte("value-b")))
	require.NoError(t, db.Put([]byte("c"), []byte("value-c")))
	require.NoError(t, db.Sync())

	path := data2.GetDataFileName(opts.DirPath, 0)
	info, err := os.Stat(path)
	require.NoError(t, err)
	truncateDataFile(t, opts, info.Size()-1)

	iterator := db.NewIterator(config.DefaultIteratorOptions)
	defer iterator.Close()

	var readErrors int
	for iterator.Rewind(); iterator.Valid(); iterator.Next() {
		_, err := iterator.Value()
		if err != nil {
			assert.Equal(t, err, iterator.Err())
			readErrors++
		}
	}
	assert.Equal(t, 1, readErrors)
}

func TestRecoverTruncatedActiveFileTail(t *testing.T) {
	db, opts := newFileIODB(t)

	require.NoError(t, db.Put([]byte("a"), []byte("value-a")))
	require.NoError(t, db.Put([]byte("b"), []byte("value-b")))
	require.NoError(t, db.Put([]byte("c"), []byte("value-c")))
	require.NoError(t, db.Close())

	path := data2.GetDataFileName(opts.DirPath, 0)
	info, err := os.Stat(path)
	require.NoError(t, err)
	truncateDataFile(t, opts, info.Size()-1)

	recovered, err := NewDB(opts)
	require.NoError(t, err)
	defer func() {
		_ = recovered.Close()
	}()

	value, err := recovered.Get([]byte("a"))
	require.NoError(t, err)
	assert.Equal(t, []byte("value-a"), value)

	value, err = recovered.Get([]byte("b"))
	require.NoError(t, err)
	assert.Equal(t, []byte("value-b"), value)

	require.NoError(t, recovered.Put([]byte("d"), []byte("value-d")))
	value, err = recovered.Get([]byte("d"))
	require.NoError(t, err)
	assert.Equal(t, []byte("value-d"), value)
}

func TestRecoverCorruptedActiveFileTail(t *testing.T) {
	db, opts := newFileIODB(t)

	require.NoError(t, db.Put([]byte("a"), []byte("value-a")))
	require.NoError(t, db.Put([]byte("b"), []byte("value-b")))
	require.NoError(t, db.Put([]byte("c"), []byte("value-c")))
	require.NoError(t, db.Close())

	path := data2.GetDataFileName(opts.DirPath, 0)
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Greater(t, info.Size(), int64(0))

	file, err := os.OpenFile(path, os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = file.WriteAt([]byte{0xff}, info.Size()-1)
	require.NoError(t, file.Close())

	recovered, err := NewDB(opts)
	require.NoError(t, err)
	defer func() {
		_ = recovered.Close()
	}()

	value, err := recovered.Get([]byte("a"))
	require.NoError(t, err)
	assert.Equal(t, []byte("value-a"), value)

	value, err = recovered.Get([]byte("b"))
	require.NoError(t, err)
	assert.Equal(t, []byte("value-b"), value)
}

func TestRecoverTruncatedActiveFileTailMMap(t *testing.T) {
	opts := config.DefaultOptions
	opts.DirPath = t.TempDir()
	opts.DataFileSize = 1024 * 1024

	db, err := NewDB(opts)
	require.NoError(t, err)
	require.NoError(t, db.Put([]byte("a"), []byte("value-a")))
	require.NoError(t, db.Put([]byte("b"), []byte("value-b")))
	require.NoError(t, db.Put([]byte("c"), []byte("value-c")))
	require.NoError(t, db.Close())

	path := data2.GetDataFileName(opts.DirPath, 0)
	info, err := os.Stat(path)
	require.NoError(t, err)
	truncateDataFile(t, opts, info.Size()-1)

	recovered, err := NewDB(opts)
	require.NoError(t, err)
	require.NoError(t, recovered.Put([]byte("d"), []byte("value-d")))

	value, err := recovered.Get([]byte("a"))
	require.NoError(t, err)
	assert.Equal(t, []byte("value-a"), value)

	value, err = recovered.Get([]byte("d"))
	require.NoError(t, err)
	assert.Equal(t, []byte("value-d"), value)
	require.NoError(t, recovered.Close())

	reopened, err := NewDB(opts)
	require.NoError(t, err)
	defer func() {
		_ = reopened.Close()
	}()

	value, err = reopened.Get([]byte("d"))
	require.NoError(t, err)
	assert.Equal(t, []byte("value-d"), value)
}

func TestRecoverTruncatedOlderFileTail(t *testing.T) {
	opts := config.DefaultOptions
	opts.DirPath = t.TempDir()
	opts.DataFileSize = 512
	opts.FIOType = config.FileIOType

	db, err := NewDB(opts)
	require.NoError(t, err)
	for i := 0; i < 20; i++ {
		key := []byte(fmt.Sprintf("key-%02d", i))
		require.NoError(t, db.Put(key, bytes.Repeat([]byte{byte(i)}, 100)))
	}
	require.Greater(t, len(db.olderFiles), 0)
	require.NoError(t, db.Close())

	path := data2.GetDataFileName(opts.DirPath, 0)
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Greater(t, info.Size(), int64(1))
	require.NoError(t, os.Truncate(path, info.Size()-1))

	recovered, err := NewDB(opts)
	require.NoError(t, err)
	defer func() {
		_ = recovered.Close()
	}()

	value, err := recovered.Get([]byte("key-00"))
	require.NoError(t, err)
	assert.Equal(t, bytes.Repeat([]byte{0}, 100), value)

	value, err = recovered.Get([]byte("key-19"))
	require.NoError(t, err)
	assert.Equal(t, bytes.Repeat([]byte{19}, 100), value)
}

func TestCorruptionBeforeFileTailStillReturnsError(t *testing.T) {
	db, opts := newFileIODB(t)

	require.NoError(t, db.Put([]byte("a"), []byte("value-a")))
	require.NoError(t, db.Put([]byte("b"), []byte("value-b")))

	pst := db.index.Get([]byte("a"))
	require.NotNil(t, pst)
	_, size, err := db.activeFile.ReadLogRecord(pst.Offset)
	require.NoError(t, err)
	require.NoError(t, db.Close())

	path := data2.GetDataFileName(opts.DirPath, 0)
	file, err := os.OpenFile(path, os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = file.WriteAt([]byte{0xff}, pst.Offset+size-1)
	require.NoError(t, file.Close())

	_, err = NewDB(opts)
	assert.Error(t, err)
}
