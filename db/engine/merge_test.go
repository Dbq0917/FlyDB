package engine

import (
	"context"
	"github.com/ByteStorage/FlyDB/config"
	"github.com/ByteStorage/FlyDB/lib/randkv"
	"github.com/stretchr/testify/assert"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// merge without any data
func TestDB_Merge(t *testing.T) {
	opts := config.DefaultOptions
	dir, _ := os.MkdirTemp("", "flydb-merge-1")
	opts.DirPath = dir
	db, err := NewDB(opts)
	defer db.Clean()
	assert.Nil(t, err)
	assert.NotNil(t, db)

	err = db.Merge()
	assert.Nil(t, err)
}

// All valid data
func TestDB_Merge2(t *testing.T) {
	opts := config.DefaultOptions
	dir, _ := os.MkdirTemp("", "flydb-merge-2")
	opts.DataFileSize = 32 * 1024 * 1024
	opts.DirPath = dir
	db, err := NewDB(opts)
	defer db.Clean()
	assert.Nil(t, err)
	assert.NotNil(t, db)

	for i := 0; i < 50000; i++ {
		err := db.Put(randkv.GetTestKey(i), randkv.RandomValue(1024))
		assert.Nil(t, err)
	}

	err = db.Merge()
	assert.Nil(t, err)

	// Restart check
	err = db.Close()
	assert.Nil(t, err)

	db2, err := NewDB(opts)
	defer func() {
		_ = db2.Close()
	}()
	assert.Nil(t, err)
	keys := db2.GetListKeys()
	assert.Equal(t, 50000, len(keys))

	for i := 0; i < 50000; i++ {
		val, err := db2.Get(randkv.GetTestKey(i))
		assert.Nil(t, err)
		assert.NotNil(t, val)
	}

}

// All invalid data
func TestDB_Merge3(t *testing.T) {
	opts := config.DefaultOptions
	dir, _ := os.MkdirTemp("", "flydb-merge-3")
	opts.DataFileSize = 32 * 1024 * 1024
	opts.DirPath = dir
	db, err := NewDB(opts)
	defer db.Clean()
	assert.Nil(t, err)
	assert.NotNil(t, db)

	for i := 0; i < 50000; i++ {
		err := db.Put(randkv.GetTestKey(i), randkv.RandomValue(1024))
		assert.Nil(t, err)
	}
	for i := 0; i < 50000; i++ {
		err := db.Delete(randkv.GetTestKey(i))
		assert.Nil(t, err)
	}

	err = db.Merge()
	assert.Nil(t, err)

	// Restart check
	err = db.Close()
	assert.Nil(t, err)

	db2, err := NewDB(opts)
	defer func() {
		_ = db2.Close()
	}()
	assert.Nil(t, err)
	keys := db2.GetListKeys()
	assert.Equal(t, 0, len(keys))
}

// Merge with an already canceled context must return immediately and never
// leave a half-finished merge directory behind.
func TestDB_MergeWithContext_AlreadyCanceled(t *testing.T) {
	opts := config.DefaultOptions
	dir, _ := os.MkdirTemp("", "flydb-merge-cancel-1")
	opts.DirPath = dir
	db, err := NewDB(opts)
	defer db.Clean()
	assert.Nil(t, err)

	err = db.Put(randkv.GetTestKey(1), randkv.RandomValue(24))
	assert.Nil(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err = db.MergeWithContext(ctx)
	assert.ErrorIs(t, err, context.Canceled)

	_, err = os.Stat(db.getMergePath())
	assert.True(t, os.IsNotExist(err))

	// The original data is still readable and a later merge still works.
	val, err := db.Get(randkv.GetTestKey(1))
	assert.Nil(t, err)
	assert.NotNil(t, val)
	assert.Nil(t, db.Merge())
}

// Cancel a merge while it is rewriting records: the partial merge directory
// is removed, the original data files stay intact and the db can be reopened.
func TestDB_MergeWithContext_CancelInProgress(t *testing.T) {
	opts := config.DefaultOptions
	dir, _ := os.MkdirTemp("", "flydb-merge-cancel-2")
	opts.DataFileSize = 64 * 1024 * 1024
	opts.DirPath = dir
	db, err := NewDB(opts)
	assert.Nil(t, err)

	for i := 0; i < 100000; i++ {
		err := db.Put(randkv.GetTestKey(i), randkv.RandomValue(256))
		assert.Nil(t, err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	mergeErr := make(chan error, 1)
	go func() {
		mergeErr <- db.MergeWithContext(ctx)
	}()

	// Wait until the merge really starts, then pull the plug.
	waitForMerging(t, db)
	cancel()

	select {
	case err := <-mergeErr:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(30 * time.Second):
		t.Fatal("merge did not respond to cancellation")
	}

	// The half-finished merge directory must be gone.
	_, err = os.Stat(db.getMergePath())
	assert.True(t, os.IsNotExist(err))

	// Original data files must be untouched: every key is still readable.
	for i := 0; i < 100000; i++ {
		val, err := db.Get(randkv.GetTestKey(i))
		assert.Nil(t, err)
		assert.NotNil(t, val)
	}

	// The db must close cleanly and reopen with all data intact.
	assert.Nil(t, db.Close())
	db2, err := NewDB(opts)
	assert.Nil(t, err)
	defer db2.Clean()
	assert.Equal(t, 100000, len(db2.GetListKeys()))

	// No leftover merge directory after restart either.
	_, err = os.Stat(filepath.Join(filepath.Dir(filepath.Clean(dir)), filepath.Base(dir)+mergeDirName))
	assert.True(t, os.IsNotExist(err))
}

// Close must block until an in-progress merge finishes instead of closing the
// data files out from under the merge goroutine.
func TestDB_Close_WaitsForMerge(t *testing.T) {
	opts := config.DefaultOptions
	dir, _ := os.MkdirTemp("", "flydb-merge-close-wait")
	opts.DataFileSize = 64 * 1024 * 1024
	opts.DirPath = dir
	db, err := NewDB(opts)
	assert.Nil(t, err)

	for i := 0; i < 100000; i++ {
		err := db.Put(randkv.GetTestKey(i), randkv.RandomValue(256))
		assert.Nil(t, err)
	}

	mergeErr := make(chan error, 1)
	go func() {
		mergeErr <- db.Merge()
	}()
	waitForMerging(t, db)

	closeErr := make(chan error, 1)
	go func() {
		closeErr <- db.Close()
	}()

	// Close must not return while the merge is still running.
	select {
	case err := <-closeErr:
		t.Fatalf("Close returned before Merge finished: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	select {
	case err := <-mergeErr:
		assert.Nil(t, err)
	case <-time.After(60 * time.Second):
		t.Fatal("merge did not finish")
	}

	select {
	case err := <-closeErr:
		assert.Nil(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("Close did not return after Merge finished")
	}

	// A completed merge directory is published and consumed on reopen.
	db2, err := NewDB(opts)
	assert.Nil(t, err)
	defer db2.Clean()
	assert.Equal(t, 100000, len(db2.GetListKeys()))
}

// CancelMerge exposes the cancellation path for callers that only hold a *DB.
func TestDB_CancelMerge(t *testing.T) {
	opts := config.DefaultOptions
	dir, _ := os.MkdirTemp("", "flydb-merge-cancel-3")
	opts.DataFileSize = 64 * 1024 * 1024
	opts.DirPath = dir
	db, err := NewDB(opts)
	defer db.Clean()
	assert.Nil(t, err)

	for i := 0; i < 100000; i++ {
		err := db.Put(randkv.GetTestKey(i), randkv.RandomValue(256))
		assert.Nil(t, err)
	}

	mergeErr := make(chan error, 1)
	go func() {
		mergeErr <- db.Merge()
	}()
	waitForMerging(t, db)

	db.CancelMerge()
	select {
	case err := <-mergeErr:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(30 * time.Second):
		t.Fatal("CancelMerge did not stop the merge")
	}

	_, err = os.Stat(db.getMergePath())
	assert.True(t, os.IsNotExist(err))

	// Calling it with no merge in progress is a no-op.
	db.CancelMerge()
}

func waitForMerging(t *testing.T, db *DB) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		db.lock.RLock()
		merging := db.isMerging
		db.lock.RUnlock()
		if merging {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("merge never started")
}
