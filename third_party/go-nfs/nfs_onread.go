// Modified from github.com/willscott/go-nfs v0.1.0, see the history of this file.

package nfs

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"os"
	"slices"

	"github.com/go-git/go-billy/v5"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

type nfsReadArgs struct {
	Handle []byte
	Offset uint64
	Count  uint32
}

type nfsReadResponse struct {
	Count uint32
	EOF   uint32
	Data  []byte
}

// MaxRead is the advertised largest buffer the server is willing to read
const MaxRead = 1 << 24

func onRead(ctx context.Context, w *response, userHandle Handler) error {
	w.errorFmt = opAttrErrorFormatter
	var obj nfsReadArgs
	err := xdrRead(w.req.Body, &obj)
	if err != nil {
		return &NFSStatusError{NFSStatusInval, err}
	}
	fh, info, fullPath, err := openToRead(userHandle, obj.Handle)
	if err != nil {
		return err
	}
	defer func() { _ = fh.Close() }()
	// The reported size only hints at where the file ends: virtual files
	// report zero and still return data.
	data, eof, err := readUpTo(fh, obj.Offset, min(uint64(obj.Count), MaxRead), info.Size())
	if err != nil {
		return &NFSStatusError{NFSStatusIO, err}
	}
	resp := nfsReadResponse{Count: uint32(len(data)), Data: data}
	if eof {
		resp.EOF = 1
	}

	writer := bytes.NewBuffer([]byte{})
	if err := xdr.Write(writer, uint32(NFSStatusOk)); err != nil {
		return &NFSStatusError{NFSStatusServerFault, err}
	}
	if err := WritePostOpAttrs(writer, ToFileAttribute(info, fullPath)); err != nil {
		return &NFSStatusError{NFSStatusServerFault, err}
	}

	if err := xdr.Write(writer, resp); err != nil {
		return &NFSStatusError{NFSStatusServerFault, err}
	}
	if err := w.Write(writer.Bytes()); err != nil {
		return &NFSStatusError{NFSStatusServerFault, err}
	}
	return nil
}

// openToRead opens the file of a handle. If the file is renamed meanwhile, by
// a request handled at the same time, it is looked for again where it went.
func openToRead(userHandle Handler, handle []byte) (billy.File, os.FileInfo, string, error) {
	var lastPath []string
	for {
		fs, path, err := userHandle.FromHandle(handle)
		if err != nil {
			return nil, nil, "", &NFSStatusError{NFSStatusStale, err}
		}
		moved := lastPath == nil || !slices.Equal(path, lastPath)
		lastPath = path

		fullPath := fs.Join(path...)
		fh, err := fs.Open(fullPath)
		if err != nil {
			if os.IsNotExist(err) {
				if moved {
					continue
				}
				return nil, nil, "", &NFSStatusError{NFSStatusNoEnt, err}
			}
			return nil, nil, "", &NFSStatusError{NFSStatusAccess, err}
		}
		info, err := fs.Stat(fullPath)
		if err != nil {
			_ = fh.Close()
			if os.IsNotExist(err) && moved {
				continue
			}
			return nil, nil, "", &NFSStatusError{NFSStatusAccess, err}
		}
		return fh, info, fullPath, nil
	}
}

// readChunk is the first buffer size readUpTo uses when the file's reported
// size gives no useful hint.
const readChunk = 4 << 10

// readUpTo reads at most limit bytes from r starting at off.
//
// sizeHint is the file's reported size. It sizes the first buffer and lets a
// read that reaches it stop without another call, but it is not a bound:
// virtual files such as /proc/cpuinfo report a size of zero and still return
// data. The buffer grows as data arrives, so memory follows what the file
// returns rather than what the client asked for.
//
// eof reports that the read reached the end of the file.
func readUpTo(r io.ReaderAt, off uint64, limit uint64, sizeHint int64) (data []byte, eof bool, err error) {
	if off > math.MaxInt64 {
		return nil, true, nil
	}
	size := uint64(max(sizeHint, 0))
	initial := uint64(readChunk)
	if off < size {
		initial = size - off
	}
	buf := make([]byte, 0, min(limit, initial))
	for uint64(len(buf)) < limit {
		if len(buf) == cap(buf) {
			// Double, but never past limit.
			grow := min(uint64(max(cap(buf), readChunk)), limit-uint64(len(buf)))
			buf = slices.Grow(buf, int(grow))
		}
		// Grow may round capacity up past limit; never read beyond it.
		end := len(buf) + int(min(uint64(cap(buf)-len(buf)), limit-uint64(len(buf))))
		pos := off + uint64(len(buf))
		if pos > math.MaxInt64 {
			return buf, true, nil
		}
		n, err := r.ReadAt(buf[len(buf):end], int64(pos))
		buf = buf[:len(buf)+n]
		if errors.Is(err, io.EOF) {
			return buf, true, nil
		}
		if err != nil {
			return nil, false, err
		}
		if n == 0 {
			// A ReaderAt that returns neither data nor an error would spin.
			break
		}
		if size > 0 && off+uint64(len(buf)) == size {
			// Reached the reported size; take it as the end rather than
			// growing the buffer just to be told so.
			return buf, true, nil
		}
	}
	return buf, size > 0 && off+uint64(len(buf)) >= size, nil
}
