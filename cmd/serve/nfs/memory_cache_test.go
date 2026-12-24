//go:build unix

package nfs

import (
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func requirePath(t *testing.T, mh *memoryHandler, fh []byte, want ...string) {
	t.Helper()
	_, got, err := mh.FromHandle(fh)
	require.NoError(t, err)
	assert.Equal(t, strings.Join(want, "/"), strings.Join(got, "/"))
}

func requireStale(t *testing.T, mh *memoryHandler, fh []byte) {
	t.Helper()
	_, _, err := mh.FromHandle(fh)
	assert.Equal(t, errStaleHandle, err)
}

func renamed() error { return nil }

func TestMemoryHandleFollowsRename(t *testing.T) {
	fs := &FS{}
	mh := newMemoryHandler(fs, 100)
	fh := mh.ToHandle(fs, []string{"dir", "old"})
	replaced := mh.ToHandle(fs, []string{"dir", "new"})

	require.NoError(t, mh.Rename("dir/old", "dir/new", renamed))
	// go-nfs invalidates the handle of the old path after a rename.
	require.NoError(t, mh.InvalidateHandle(fs, fh))

	requirePath(t, mh, fh, "dir", "new")
	requireStale(t, mh, replaced)
	assert.Equal(t, fh, mh.ToHandle(fs, []string{"dir", "new"}))
	assert.NotEqual(t, fh, mh.ToHandle(fs, []string{"dir", "old"}), "a new file at the old path is another file")

	// Once the renamed file is deleted, its handle is stale.
	require.NoError(t, mh.InvalidateHandle(fs, fh))
	requireStale(t, mh, fh)
}

func TestMemoryHandlesFollowTheirDirectory(t *testing.T) {
	fs := &FS{}
	mh := newMemoryHandler(fs, 100)
	inside := mh.ToHandle(fs, []string{"a", "sub", "file"})
	beside := mh.ToHandle(fs, []string{"ab", "file"})

	require.NoError(t, mh.Rename("/a", "/c/d", renamed))

	requirePath(t, mh, inside, "c", "d", "sub", "file")
	requirePath(t, mh, beside, "ab", "file")
}

func TestMemoryHandleStaysWhenRenameFails(t *testing.T) {
	fs := &FS{}
	mh := newMemoryHandler(fs, 100)
	fh := mh.ToHandle(fs, []string{"old"})
	kept := mh.ToHandle(fs, []string{"new"})
	failure := errors.New("offline")

	assert.Equal(t, failure, mh.Rename("old", "new", func() error { return failure }))

	requirePath(t, mh, fh, "old")
	requirePath(t, mh, kept, "new")
}

func TestMemoryHandlesAreLimited(t *testing.T) {
	fs := &FS{}
	mh := newMemoryHandler(fs, 3)
	root := mh.ToHandle(fs, []string{})
	dir := mh.ToHandle(fs, []string{"dir"})
	used := mh.ToHandle(fs, []string{"dir", "used"})
	oldest := mh.ToHandle(fs, []string{"dir", "oldest"})
	requirePath(t, mh, used, "dir", "used") // which also uses its directory
	mh.ToHandle(fs, []string{"dir", "another"})

	requireStale(t, mh, oldest)
	requirePath(t, mh, dir, "dir")
	requirePath(t, mh, used, "dir", "used")
	requirePath(t, mh, root)
	assert.Len(t, mh.byPath, 3)
	assert.Len(t, mh.byHandle, 3)
}

// A file is not read and renamed at once, and the others are not held up.
func TestRenameWaitsForReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fs := &FS{}
		mh := newMemoryHandler(fs, 100)
		fh := mh.ToHandle(fs, []string{"dir", "file"})
		other := mh.ToHandle(fs, []string{"other"})
		doneReading := mh.startRead("dir/file")

		moving, move := make(chan struct{}), make(chan struct{})
		var finished atomic.Bool
		go func() {
			assert.NoError(t, mh.Rename("dir", "moved", func() error {
				close(moving)
				<-move
				return nil
			}))
			finished.Store(true)
		}()
		synctest.Wait()
		select {
		case <-moving:
			t.Fatal("renamed while being read")
		default:
		}
		mh.startRead("other")()

		doneReading()
		doneReading() // closing a file twice is harmless
		<-moving
		var found atomic.Bool
		go func() {
			requirePath(t, mh, fh, "moved", "file")
			mh.startRead("moved/file")()
			found.Store(true)
		}()
		synctest.Wait()
		assert.False(t, found.Load(), "looked up while being renamed")
		requirePath(t, mh, other, "other")
		mh.startRead("other")()

		close(move)
		synctest.Wait()
		assert.True(t, finished.Load())
		assert.True(t, found.Load())
		assert.Empty(t, mh.reading)
	})
}
