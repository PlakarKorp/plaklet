//go:build linux || darwin

package plakarfs

import (
	"io/fs"
	"time"

	"github.com/PlakarKorp/kloset/kcontext"
	"github.com/PlakarKorp/kloset/locate"
	"github.com/PlakarKorp/kloset/repository"
	fusefs "github.com/anacrolix/fuse/fs"
)

type plakarFS struct {
	ctx *kcontext.KContext

	storeConfig   map[string]string
	pkgName       string
	pkgVersion    string
	secret        []byte
	repo          *repository.Repository
	locateOptions *locate.LocateOptions
	chrootfs      fs.FS

	rootRefresh    time.Duration
	kernelCacheTTL time.Duration
	inodeCache     *inodeCache
}

func NewFS(ctx *kcontext.KContext, storeConfig map[string]string, pkgName, pkgVersion string, secret []byte, repo *repository.Repository, locateOptions *locate.LocateOptions, chrootfs fs.FS) *plakarFS {
	return &plakarFS{
		ctx:            ctx,
		storeConfig:    storeConfig,
		pkgName:        pkgName,
		pkgVersion:     pkgVersion,
		secret:         secret,
		repo:           repo,
		locateOptions:  locateOptions,
		chrootfs:       chrootfs,
		rootRefresh:    10 * time.Second,
		kernelCacheTTL: time.Minute,
		inodeCache:     newInodeCache(),
	}
}

func (fs *plakarFS) Root() (fusefs.Node, error) {
	return NewDirectory(fs, fs.chrootfs, nil, "")
}
