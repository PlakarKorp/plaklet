/*
 * Copyright (c) 2021 Gilles Chehade <gilles@poolp.org>
 *
 * Permission to use, copy, modify, and distribute this software for any
 * purpose with or without fee is hereby granted, provided that the above
 * copyright notice and this permission notice appear in all copies.
 *
 * THE SOFTWARE IS PROVIDED "AS IS" AND THE AUTHOR DISCLAIMS ALL WARRANTIES
 * WITH REGARD TO THIS SOFTWARE INCLUDING ALL IMPLIED WARRANTIES OF
 * MERCHANTABILITY AND FITNESS. IN NO EVENT SHALL THE AUTHOR BE LIABLE FOR
 * ANY SPECIAL, DIRECT, INDIRECT, OR CONSEQUENTIAL DAMAGES OR ANY DAMAGES
 * WHATSOEVER RESULTING FROM LOSS OF USE, DATA OR PROFITS, WHETHER IN AN
 * ACTION OF CONTRACT, NEGLIGENCE OR OTHER TORTIOUS ACTION, ARISING OUT OF
 * OR IN CONNECTION WITH THE USE OR PERFORMANCE OF THIS SOFTWARE.
 */

package plaklet

import (
	"errors"
	"io/fs"

	"github.com/PlakarKorp/kloset/kcontext"
	"github.com/PlakarKorp/kloset/locate"
	"github.com/PlakarKorp/kloset/repository"
)

type FuseContext struct {
	Repo          *repository.Repository
	StoreConfig   map[string]string
	Secret        []byte
	PkgName       string
	PkgVersion    string
	LocateOptions *locate.LocateOptions
	Chrootfs      fs.FS
	Mountpoint    string
}

func mount(ctx *kcontext.KContext, input *ExecPayload, sendReply func(reply *ExecReply)) error {
	if input.Source == nil {
		return errors.New("source need to be set for mount")
	}

	storage, passphrase, storeConfig, err := mkstorage(ctx, input.Source)
	if err != nil {
		return err
	}
	defer ensureClose(ctx, storage)

	repo, err := openrepo(ctx, input.Source, storage, passphrase, storeConfig, true)
	if err != nil {
		return err
	}

	var chrootFS fs.FS
	locateOptions := locate.NewDefaultLocateOptions()
	mountpoint := input.TaskConfig["mountpoint"]
	snapshotPath := input.TaskConfig["snapshotPath"]

	if snapshotPath != "" {
		snap, path, err := locate.OpenSnapshotByPath(repo, snapshotPath)
		if err != nil {
			return err
		}

		chrootFS, err = snap.Filesystem()
		if err != nil {
			return err
		}

		if path != "/" && path != "" {
			chrootFS, err = fs.Sub(chrootFS, path[1:])
			if err != nil {
				return err
			}
		}
	}

	fc := FuseContext{
		Repo:          repo,
		StoreConfig:   storeConfig,
		Secret:        []byte(passphrase),
		PkgName:       input.Source.Integration.Name,
		PkgVersion:    input.Source.Integration.Version,
		Mountpoint:    mountpoint,
		LocateOptions: locateOptions,
		Chrootfs:      chrootFS,
	}
	return fc.ExecuteFUSE(ctx, sendReply)
}
