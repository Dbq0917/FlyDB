package engine

import (
	"bytes"
	"fmt"
	"github.com/ByteStorage/FlyDB/config"
	"github.com/ByteStorage/FlyDB/lib/const"
	"github.com/ByteStorage/FlyDB/lib/randkv"
	"github.com/stretchr/testify/assert"
	"os"
	"sync"
	"testing"
	"time"
)

func TestDB_WriteBatch(t *testing.T) {
	opts := config.DefaultOptions
	dir, _ := os.MkdirTemp("", "flydb-batch-1")
	opts.DirPath = dir
	db, err := NewDB(opts)
	defer db.Clean()
	assert.Nil(t, err)
	assert.NotNil(t, db)

	// Do not submit data after writing
	wb := db.NewWriteBatch(config.DefaultWriteBatchOptions)
	err = wb.Put(randkv.GetTestKey(1), randkv.RandomValue(10))
	assert.Nil(t, err)
	err = wb.Delete(randkv.GetTestKey(2))
	assert.Nil(t, err)

	_, err = db.Get(randkv.GetTestKey(1))
	assert.Equal(t, _const.ErrKeyNotFound, err)

	// Normal submission data
	err = wb.Commit()
	assert.Nil(t, err)

	val, err := db.Get(randkv.GetTestKey(1))
	assert.NotNil(t, val)
	assert.Nil(t, err)

	wb2 := db.NewWriteBatch(config.DefaultWriteBatchOptions)
	err = wb2.Delete(randkv.GetTestKey(1))
	assert.Nil(t, err)
	err = wb2.Commit()
	assert.Nil(t, err)

	_, err = db.Get(randkv.GetTestKey(1))
	assert.Equal(t, _const.ErrKeyNotFound, err)
}

func TestDB_WriteBatchRestart(t *testing.T) {
	opts := config.DefaultOptions
	dir, _ := os.MkdirTemp("", "flydb-batch-2")
	opts.DirPath = dir
	db, err := NewDB(opts)
	defer db.Clean()
	assert.Nil(t, err)
	assert.NotNil(t, db)

	err = db.Put(randkv.GetTestKey(1), randkv.RandomValue(10))
	assert.Nil(t, err)

	wb := db.NewWriteBatch(config.DefaultWriteBatchOptions)
	err = wb.Put(randkv.GetTestKey(2), randkv.RandomValue(10))
	assert.Nil(t, err)
	err = wb.Delete(randkv.GetTestKey(1))
	assert.Nil(t, err)

	err = wb.Commit()
	assert.Nil(t, err)

	err = wb.Put(randkv.GetTestKey(3), randkv.RandomValue(10))
	assert.Nil(t, err)
	err = wb.Commit()
	assert.Nil(t, err)

	// Restart
	err = db.Close()
	assert.Nil(t, err)

	db2, err := NewDB(opts)
	time.Sleep(time.Millisecond * 100)
	defer db2.Clean()
	assert.Nil(t, err)

	_, err = db2.Get(randkv.GetTestKey(1))
	assert.Equal(t, _const.ErrKeyNotFound, err)

	// Judgment transaction sequence number
	assert.Equal(t, uint64(2), db.transSeqNo)
}

func TestDB_WriteBatch1(t *testing.T) {
	opts := config.DefaultOptions
	dir := "/tmp/batch-3"
	opts.DirPath = dir
	db, err := NewDB(opts)
	defer db.Clean()
	assert.Nil(t, err)
	assert.NotNil(t, db)

	// Manual stop during batch submission
	wbopt := config.DefaultWriteBatchOptions
	wbopt.MaxBatchNum = 1000000
	wb := db.NewWriteBatch(wbopt)
	for i := 0; i < 500000; i++ {
		err = wb.Put(randkv.GetTestKey(i), randkv.RandomValue(1024))
		assert.Nil(t, err)
	}

	err = wb.Commit()
	assert.Nil(t, err)

}

func TestDB_WriteBatchConcurrentPutAndGet(t *testing.T) {
	opts := config.DefaultOptions
	dir, _ := os.MkdirTemp("", "flydb-batch-concurrent")
	opts.DirPath = dir
	opts.DataFileSize = 8 * 1024
	db, err := NewDB(opts)
	defer destroyDB(db)
	assert.Nil(t, err)
	assert.NotNil(t, db)

	stop := make(chan struct{})
	errs := make(chan error, 6)
	var writerWG sync.WaitGroup
	var readerWG sync.WaitGroup

	for worker := 0; worker < 2; worker++ {
		writerWG.Add(1)
		go func(worker int) {
			defer writerWG.Done()
			for i := 0; i < 500; i++ {
				key := []byte(fmt.Sprintf("put-%d-%d", worker, i))
				if err := db.Put(key, bytes.Repeat([]byte{byte(worker)}, 64)); err != nil {
					errs <- err
					return
				}
			}
		}(worker)
	}

	batchOpts := config.DefaultWriteBatchOptions
	batchOpts.SyncWrites = true
	for worker := 0; worker < 2; worker++ {
		writerWG.Add(1)
		go func(worker int) {
			defer writerWG.Done()
			for i := 0; i < 20; i++ {
				wb := db.NewWriteBatch(batchOpts)
				for j := 0; j < 50; j++ {
					key := []byte(fmt.Sprintf("batch-%d-%d-%d", worker, i, j))
					if err := wb.Put(key, bytes.Repeat([]byte{byte(worker)}, 64)); err != nil {
						errs <- err
						return
					}
				}
				if err := wb.Commit(); err != nil {
					errs <- err
					return
				}
			}
		}(worker)
	}

	for worker := 0; worker < 2; worker++ {
		readerWG.Add(1)
		go func(worker int) {
			defer readerWG.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_, _ = db.Get([]byte(fmt.Sprintf("put-%d-%d", worker, worker)))
					_, _ = db.Get([]byte(fmt.Sprintf("batch-%d-0-0", worker)))
				}
			}
		}(worker)
	}

	readerWG.Add(1)
	go func() {
		defer readerWG.Done()
		for {
			select {
			case <-stop:
				return
			default:
				if err := db.Sync(); err != nil {
					errs <- err
					return
				}
			}
		}
	}()

	// Let the four writer goroutines finish, then stop the background readers.
	writerWG.Wait()
	close(stop)
	readerWG.Wait()

	close(errs)
	for err := range errs {
		assert.Nil(t, err)
	}
}

func TestDB_WriteBatchAcrossDataFilesRestart(t *testing.T) {
	opts := config.DefaultOptions
	dir, _ := os.MkdirTemp("", "flydb-batch-segments")
	opts.DirPath = dir
	opts.DataFileSize = 1024
	db, err := NewDB(opts)
	assert.Nil(t, err)
	assert.NotNil(t, db)

	values := make(map[string][]byte)
	wbOpts := config.DefaultWriteBatchOptions
	wbOpts.SyncWrites = true
	wb := db.NewWriteBatch(wbOpts)
	for i := 0; i < 20; i++ {
		key := fmt.Sprintf("segment-key-%02d", i)
		value := bytes.Repeat([]byte{byte(i)}, 200)
		values[key] = value
		err = wb.Put([]byte(key), value)
		assert.Nil(t, err)
	}
	err = wb.Commit()
	assert.Nil(t, err)

	// The transaction records and its finish marker must span data files.
	assert.Greater(t, len(db.olderFiles), 0)

	err = db.Close()
	assert.Nil(t, err)

	db2, err := NewDB(opts)
	defer destroyDB(db2)
	assert.Nil(t, err)
	assert.NotNil(t, db2)
	assert.Equal(t, uint64(1), db2.transSeqNo)

	for key, want := range values {
		got, err := db2.Get([]byte(key))
		assert.Nil(t, err)
		assert.Equal(t, want, got)
	}
}
