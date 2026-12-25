package webdav

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	_ "github.com/rclone/rclone/backend/local"
	"github.com/rclone/rclone/cmd/serve/proxy"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A client that goes away in the middle of an upload must not leave the part
// received as if it were the file.
func TestInterruptedUploadIsNotStored(t *testing.T) {
	dir := t.TempDir()
	f, err := fs.NewFs(context.Background(), dir)
	require.NoError(t, err)
	opt := Opt
	opt.HTTP.ListenAddr = []string{"localhost:0"}
	w, err := newWebDAV(context.Background(), f, &opt, &vfscommon.Opt, &proxy.Opt)
	require.NoError(t, err)
	go func() { _ = w.Serve() }()
	defer func() { assert.NoError(t, w.Shutdown()) }()

	conn, err := net.Dial("tcp", w.Addr().String())
	require.NoError(t, err)
	const sent = 2 << 20
	_, err = fmt.Fprintf(conn, "PUT /file.bin HTTP/1.1\r\nHost: localhost\r\nContent-Length: %d\r\n\r\n", 2*sent)
	require.NoError(t, err)
	_, err = conn.Write(make([]byte, sent))
	require.NoError(t, err)
	stored := filepath.Join(dir, "file.bin")
	require.Eventually(t, func() bool {
		_, err := os.Stat(stored)
		return err == nil
	}, 10*time.Second, 10*time.Millisecond, "the upload started")
	require.NoError(t, conn.(*net.TCPConn).CloseWrite())
	_, _ = io.Copy(io.Discard, conn)
	require.NoError(t, conn.Close())

	assert.Eventually(t, func() bool {
		_, err := os.Stat(stored)
		return os.IsNotExist(err)
	}, 10*time.Second, 10*time.Millisecond)
}
