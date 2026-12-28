//go:build linux || darwin

package plakarfs

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path"
	"syscall"

	"github.com/PlakarKorp/kloset/caching/lru"
	"github.com/anacrolix/fuse"
	fusefs "github.com/anacrolix/fuse/fs"
)

const (
	CacheSliceSize = 4 * 1024 * 1024
)

var _ fusefs.Node = (*File)(nil)
var _ fusefs.NodeOpener = (*File)(nil)

type fileHandle struct {
	f      io.ReadCloser
	parent *File
}

var _ fusefs.Handle = (*fileHandle)(nil)
var _ fusefs.HandleReader = (*fileHandle)(nil)

type File struct {
	pfs *plakarFS
	vfs fs.FS

	path string

	cacheKey string
	attr     *fuse.Attr

	cache *lru.Cache[int64, []byte]
}

func NewFile(pfs *plakarFS, vfs fs.FS, parent *Dir, pathname string) (*File, error) {
	key := stableKey("file", parent.snapKey, pathname)
	if f, ok := pfs.inodeCache.getFile(key); ok {
		return f, nil
	} else {
		st, err := parent.Stat(path.Base(pathname))
		if err != nil {
			return nil, syscall.ENOENT
		}

		f := &File{
			pfs:      pfs,
			vfs:      vfs,
			path:     pathname,
			cacheKey: key,
			cache:    lru.New[int64, []byte](50, nil),
			attr: &fuse.Attr{
				Valid: pfs.kernelCacheTTL,
				Mode:  st.Mode(),
				//Uid:   uint32(entry.Stat().Uid()),
				//Gid:   uint32(entry.Stat().Gid()),
				Uid:   uint32(os.Geteuid()),
				Gid:   uint32(os.Getgid()),
				Ctime: st.ModTime(),
				Mtime: st.ModTime(),
				Atime: st.ModTime(),
				Size:  uint64(st.Size()),
				//Nlink: uint32(st.Nlink()),
			},
		}

		pfs.inodeCache.setFile(f.cacheKey, f)
		return f, nil
	}
}

func (f *File) Forget() {
	f.pfs.inodeCache.removeFile(f.cacheKey)
}

func (f *File) Attr(ctx context.Context, a *fuse.Attr) error {
	*a = *f.attr
	if a.Mode.IsDir() {
		return syscall.EISDIR
	}
	return nil
}

func (f *File) Open(ctx context.Context, req *fuse.OpenRequest, resp *fuse.OpenResponse) (fusefs.Handle, error) {
	resp.Flags |= fuse.OpenKeepCache

	rd, err := f.vfs.Open(f.path)
	if err != nil {
		return nil, err
	}
	return &fileHandle{f: rd, parent: f}, nil
}

func (h *fileHandle) Read(ctx context.Context, req *fuse.ReadRequest, resp *fuse.ReadResponse) error {
	ra, ok := h.f.(io.ReaderAt)
	if !ok {
		return syscall.EIO
	}

	offsetInPage := req.Offset % CacheSliceSize
	pageBase := req.Offset - offsetInPage

	if v, ok := h.parent.cache.Get(pageBase); ok {
		if len(v) == CacheSliceSize {
			// It's a full page, we can only serve it if the request doesn't
			// cross the page's boundary.
			if int(offsetInPage)+req.Size <= len(v) {
				resp.Data = v[offsetInPage : int(offsetInPage)+req.Size]
				return nil
			}
		} else {
			// We are on the last page, we can just clamp everything down to
			// len(v)
			resp.Data = v[min(len(v), int(offsetInPage)):min(len(v), int(offsetInPage+int64(req.Size)))]
			return nil
		}
	}

	sz := max(CacheSliceSize, offsetInPage+int64(req.Size))
	buf := make([]byte, sz)
	n, err := ra.ReadAt(buf, pageBase)
	if err != nil && err != io.EOF {
		return err
	}

	if sz == CacheSliceSize {
		_ = h.parent.cache.Put(pageBase, buf[:min(n, CacheSliceSize)]) // best-effort read-ahead cache
	}

	// This works ONLY because we know the VFS ReadAt function is a ReadAll
	// operation, so the only time this happens is on EOF.
	if n < int(offsetInPage) && errors.Is(err, io.EOF) {
		resp.Data = nil
		return nil
	}

	resp.Data = buf[offsetInPage : offsetInPage+int64(min(n, req.Size))]

	return nil
}

func (h *fileHandle) Release(ctx context.Context, req *fuse.ReleaseRequest) error {
	return h.f.Close()
}

func (h *fileHandle) Access(ctx context.Context, req *fuse.AccessRequest) error {
	return nil
}
