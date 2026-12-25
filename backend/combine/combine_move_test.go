package combine_test

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	_ "github.com/rclone/rclone/backend/crypt"
	_ "github.com/rclone/rclone/backend/http"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/config/obscure"
	"github.com/rclone/rclone/fs/object"
	"github.com/rclone/rclone/fs/operations"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newCombine makes a combine of the upstreams given.
func newCombine(t *testing.T, name, upstreams string) fs.Fs {
	config.FileSetValue(name, "type", "combine")
	config.FileSetValue(name, "upstreams", upstreams)
	t.Cleanup(func() { config.LoadedData().DeleteSection(name) })
	f, err := fs.NewFs(context.Background(), name+":")
	require.NoError(t, err)
	return f
}

// newCrypt makes a crypt with a password of its own.
func newCrypt(t *testing.T, name string) {
	config.FileSetValue(name, "type", "crypt")
	config.FileSetValue(name, "remote", t.TempDir())
	config.FileSetValue(name, "password", obscure.MustObscure("password of "+name))
	t.Cleanup(func() { config.LoadedData().DeleteSection(name) })
}

func put(t *testing.T, f fs.Fs, remote, contents string) fs.Object {
	info := object.NewStaticObjectInfo(remote, time.Now(), int64(len(contents)), true, nil, nil)
	o, err := f.Put(context.Background(), bytes.NewBufferString(contents), info)
	require.NoError(t, err)
	return o
}

func read(t *testing.T, f fs.Fs, remote string) string {
	o, err := f.NewObject(context.Background(), remote)
	require.NoError(t, err)
	in, err := o.Open(context.Background())
	require.NoError(t, err)
	defer func() { _ = in.Close() }()
	contents, err := io.ReadAll(in)
	require.NoError(t, err)
	return string(contents)
}

// Two crypts have different keys: what one stores is unreadable by the other.
func TestMoveBetweenUpstreamsKeepsTheContents(t *testing.T) {
	ctx := context.Background()
	newCrypt(t, "TestCombineOne")
	newCrypt(t, "TestCombineTwo")
	f := newCombine(t, "TestCombineCrypts", "one=TestCombineOne: two=TestCombineTwo:")

	src := put(t, f, "one/file.txt", "file")
	_, err := f.Features().Move(ctx, src, "two/file.txt")
	assert.ErrorIs(t, err, fs.ErrorCantMove)
	_, err = f.Features().Copy(ctx, src, "two/file.txt")
	assert.ErrorIs(t, err, fs.ErrorCantCopy)
	assert.ErrorIs(t, f.Features().DirMove(ctx, f, "one", "two/dir"), fs.ErrorCantDirMove)

	overwritten := put(t, f, "two/file.txt", "overwritten")
	_, err = operations.Move(ctx, f, overwritten, "two/file.txt", src)
	require.NoError(t, err)
	assert.Equal(t, "file", read(t, f, "two/file.txt"))
	_, err = f.NewObject(ctx, "one/file.txt")
	assert.ErrorIs(t, err, fs.ErrorObjectNotFound)

	put(t, f, "one/dir/inside.txt", "inside")
	require.NoError(t, operations.DirMove(ctx, f, "one/dir", "two/dir"))
	assert.Equal(t, "inside", read(t, f, "two/dir/inside.txt"))

	// Within one upstream it is still a server-side move.
	src, err = f.NewObject(ctx, "two/file.txt")
	require.NoError(t, err)
	_, err = f.Features().Move(ctx, src, "two/renamed.txt")
	require.NoError(t, err)
	assert.Equal(t, "file", read(t, f, "two/renamed.txt"))
}

// An upstream without Move or Copy doesn't take them from the others.
func TestMoveBesideAnUpstreamWithoutMove(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "file.txt"), []byte("file"), 0600))
	f := newCombine(t, "TestCombineHTTP", "dir="+filepath.ToSlash(dir)+" web=:http,no_head,url='http://127.0.0.1:1/':")

	require.NotNil(t, f.Features().Move)
	src, err := f.NewObject(ctx, "dir/file.txt")
	require.NoError(t, err)
	_, err = f.Features().Move(ctx, src, "dir/renamed.txt")
	require.NoError(t, err)
	assert.Equal(t, "file", read(t, f, "dir/renamed.txt"))
}

// Two upstreams can show the same directory.
func TestMoveOntoTheSameFileKeepsIt(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(dir, "docs"), 0700))
	f := newCombine(t, "TestCombineViews", "home="+filepath.ToSlash(dir)+" docs="+filepath.ToSlash(dir)+"/docs")
	src := put(t, f, "home/docs/file.txt", "file")
	dst, err := f.NewObject(ctx, "docs/file.txt")
	require.NoError(t, err)

	_, err = operations.Move(ctx, f, dst, "docs/file.txt", src)
	assert.Error(t, err)
	assert.Equal(t, "file", read(t, f, "home/docs/file.txt"))
}

// The combine is only case insensitive when all its upstreams are.
func TestChangeOfCaseBesideACaseSensitiveUpstream(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	f := newCombine(t, "TestCombineCase", "dir="+filepath.ToSlash(dir)+" web=:http,no_head,url='http://127.0.0.1:1/':")
	src := put(t, f, "dir/File.txt", "file")
	dst, err := f.NewObject(ctx, "dir/file.txt")
	if err != nil {
		t.Skip("the local file system is case sensitive")
	}

	_, err = operations.Move(ctx, f, dst, "dir/file.txt", src)
	require.NoError(t, err)
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, "file.txt", entries[0].Name())
	assert.Equal(t, "file", read(t, f, "dir/file.txt"))
}
