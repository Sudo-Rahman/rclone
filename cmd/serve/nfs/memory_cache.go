//go:build unix

package nfs

import (
	"container/list"
	"path"
	"slices"
	"strings"
	"sync"

	billy "github.com/go-git/go-billy/v5"
	"github.com/google/uuid"
)

// memoryHandler implements an in memory NFS file handle cache.
//
// A client goes on using the handle of a file it renames, as the NFS protocol
// allows, so the handle must follow the file. The cache of go-nfs forgets it
// instead: the file could then not be read under its new name until the
// client looked it up again.
type memoryHandler struct {
	billyFS billy.Filesystem
	limit   int

	mu       sync.Mutex
	byHandle map[uuid.UUID]*list.Element
	byPath   map[string]*list.Element
	recent   *list.List // of *memoryHandle, the most recently used first
	// The client holds the handle of the root for as long as it is mounted,
	// so it is not in the lists above, where it could be evicted.
	root      uuid.UUID
	rootSplit []string

	// A file can't be downloaded and renamed at once: the VFS would mix up
	// what it has with what is still to come. So a rename waits for the reads
	// of what it moves, and they wait for it.
	changed *sync.Cond     // when reading or moving changes
	reading map[string]int // how many reads each path has
	moving  []string       // the old and new path of the rename in progress
}

type memoryHandle struct {
	id   uuid.UUID
	path string
	// go-nfs invalidates the handle of a file it has renamed. This one now
	// stands for the new path, so the next invalidation is ignored.
	renamed bool
}

func newMemoryHandler(billyFS billy.Filesystem, limit int) *memoryHandler {
	mh := &memoryHandler{
		billyFS:  billyFS,
		limit:    limit,
		byHandle: make(map[uuid.UUID]*list.Element),
		byPath:   make(map[string]*list.Element),
		recent:   list.New(),
		root:     uuid.New(),
		reading:  make(map[string]int),
	}
	mh.changed = sync.NewCond(&mh.mu)
	return mh
}

// contains returns whether p is dir, or something in it.
func contains(dir, p string) bool {
	return p == dir || strings.HasPrefix(p, dir+"/")
}

// _isMoving returns whether a rename in progress moves or replaces p.
//
// Call with the mutex held
func (mh *memoryHandler) _isMoving(p string) bool {
	return slices.ContainsFunc(mh.moving, func(moving string) bool { return contains(moving, p) })
}

// _isRead returns whether something a rename moves or replaces is being read.
//
// Call with the mutex held
func (mh *memoryHandler) _isRead(oldPath, newPath string) bool {
	for p := range mh.reading {
		if contains(oldPath, p) || contains(newPath, p) {
			return true
		}
	}
	return false
}

// startRead waits until p isn't being renamed and returns a function to call
// once it has been read.
func (mh *memoryHandler) startRead(p string) (done func()) {
	p = handlePath(p)
	mh.mu.Lock()
	defer mh.mu.Unlock()
	for mh._isMoving(p) {
		mh.changed.Wait()
	}
	mh.reading[p]++
	return sync.OnceFunc(func() {
		mh.mu.Lock()
		defer mh.mu.Unlock()
		if mh.reading[p]--; mh.reading[p] == 0 {
			delete(mh.reading, p)
			mh.changed.Broadcast()
		}
	})
}

// handlePath returns the key of a path within the VFS, which is empty for the root.
func handlePath(p string) string {
	return strings.Trim(path.Clean("/"+p), "/")
}

// ToHandle takes a file and represents it with an opaque handle to reference it.
func (mh *memoryHandler) ToHandle(_ billy.Filesystem, splitPath []string) []byte {
	mh.mu.Lock()
	defer mh.mu.Unlock()
	p := handlePath(path.Join(splitPath...))
	if p == "" {
		if mh.rootSplit == nil {
			mh.rootSplit = append([]string{}, splitPath...)
		}
		return slices.Clone(mh.root[:])
	}
	element, ok := mh.byPath[p]
	if ok {
		mh.recent.MoveToFront(element)
	} else {
		element = mh.recent.PushFront(&memoryHandle{id: uuid.New(), path: p})
		mh.byPath[p] = element
		mh.byHandle[element.Value.(*memoryHandle).id] = element
		if mh.recent.Len() > mh.limit {
			mh._forget(mh.recent.Back())
		}
	}
	return slices.Clone(element.Value.(*memoryHandle).id[:])
}

// FromHandle converts from an opaque handle to the file it represents
func (mh *memoryHandler) FromHandle(fh []byte) (billy.Filesystem, []string, error) {
	id, err := uuid.FromBytes(fh)
	if err != nil {
		return nil, nil, errStaleHandle
	}
	mh.mu.Lock()
	defer mh.mu.Unlock()
	if id == mh.root {
		return mh.billyFS, append([]string{}, mh.rootSplit...), nil
	}
	element, ok := mh.byHandle[id]
	for ok && mh._isMoving(element.Value.(*memoryHandle).path) {
		mh.changed.Wait()
		element, ok = mh.byHandle[id]
	}
	if !ok {
		return nil, nil, errStaleHandle
	}
	mh.recent.MoveToFront(element)
	p := element.Value.(*memoryHandle).path
	// A directory is not evicted while files under it are in use.
	for dir := path.Dir(p); dir != "."; dir = path.Dir(dir) {
		if parent, ok := mh.byPath[dir]; ok {
			mh.recent.MoveToFront(parent)
		}
	}
	return mh.billyFS, strings.Split(p, "/"), nil
}

// Rename calls rename and, if it works, moves the handles from oldPath to newPath.
//
// Until then the handles of what it moves wait: they would give a path where
// there is nothing any more.
func (mh *memoryHandler) Rename(oldPath, newPath string, rename func() error) error {
	oldPath, newPath = handlePath(oldPath), handlePath(newPath)
	mh.mu.Lock()
	defer mh.mu.Unlock()
	for mh.moving != nil {
		mh.changed.Wait()
	}
	mh.moving = []string{oldPath, newPath}
	defer func() {
		mh.moving = nil
		mh.changed.Broadcast()
	}()
	for mh._isRead(oldPath, newPath) {
		mh.changed.Wait()
	}

	mh.mu.Unlock()
	err := rename()
	mh.mu.Lock()
	if err != nil {
		return err
	}
	if oldPath == newPath {
		if element, ok := mh.byPath[oldPath]; ok {
			element.Value.(*memoryHandle).renamed = true
		}
		return nil
	}
	// What was at the new path is replaced.
	if element, ok := mh.byPath[newPath]; ok {
		mh._forget(element)
	}
	if element, ok := mh.byPath[oldPath]; ok {
		mh._move(element, newPath)
		element.Value.(*memoryHandle).renamed = true
	}
	for p, element := range mh._under(oldPath) {
		mh._move(element, newPath+strings.TrimPrefix(p, oldPath))
	}
	return nil
}

// _under returns the handles of everything in a directory.
//
// Call with the mutex held
func (mh *memoryHandler) _under(dir string) map[string]*list.Element {
	found := make(map[string]*list.Element)
	for p, element := range mh.byPath {
		if p != dir && contains(dir, p) {
			found[p] = element
		}
	}
	return found
}

// _move makes a handle stand for another path.
//
// Call with the mutex held
func (mh *memoryHandler) _move(element *list.Element, newPath string) {
	if replaced, ok := mh.byPath[newPath]; ok && replaced != element {
		mh._forget(replaced)
	}
	handle := element.Value.(*memoryHandle)
	delete(mh.byPath, handle.path)
	handle.path = newPath
	mh.byPath[newPath] = element
}

// _forget makes a handle stale.
//
// Call with the mutex held
func (mh *memoryHandler) _forget(element *list.Element) {
	handle := mh.recent.Remove(element).(*memoryHandle)
	delete(mh.byHandle, handle.id)
	delete(mh.byPath, handle.path)
}

// InvalidateHandle invalidates the handle passed - used on rename and delete
func (mh *memoryHandler) InvalidateHandle(_ billy.Filesystem, fh []byte) error {
	id, err := uuid.FromBytes(fh)
	if err != nil {
		return nil
	}
	mh.mu.Lock()
	defer mh.mu.Unlock()
	element, ok := mh.byHandle[id]
	if !ok {
		return nil
	}
	if handle := element.Value.(*memoryHandle); handle.renamed {
		handle.renamed = false
		return nil
	}
	mh._forget(element)
	return nil
}

// HandleLimit exports how many file handles can be safely stored by this cache.
func (mh *memoryHandler) HandleLimit() int {
	return mh.limit
}
