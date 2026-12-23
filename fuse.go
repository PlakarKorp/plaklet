//go:build linux || darwin
// +build linux darwin

package plaklet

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

import (
	"fmt"
	"os"

	"github.com/PlakarKorp/kloset/kcontext"
	"github.com/PlakarKorp/plaklet/plakarfs"
	"github.com/anacrolix/fuse"
	fusefs "github.com/anacrolix/fuse/fs"
)

func (fc *FuseContext) ExecuteFUSE(ctx *kcontext.KContext, sendReply func(reply *ExecReply)) error {
	ctx.GetLogger().Info("mount at %q", fc.Mountpoint)
	if err := os.Mkdir(fc.Mountpoint, 0o700); err != nil {
		return err
	}

	defer os.Remove(fc.Mountpoint) //nolint:errcheck

	c, err := fuse.Mount(
		fc.Mountpoint,
		fuse.FSName("plakar"),
		fuse.Subtype("plakarfs"),
		fuse.LocalVolume(),
	)
	if err != nil {
		return fmt.Errorf("mount: %w", err)
	}
	defer c.Close() //nolint:errcheck

	ctx.GetLogger().Info("mounted repository %s at %s", fc.Repo.Origin(), fc.Mountpoint)

	go func() {
		<-ctx.Done()
		ctx.GetLogger().Info("unmounting")
		sendReply(&ExecReply{
			Type:    ReplyInfo,
			Message: "unmounting",
		})

		err := fuse.Unmount(fc.Mountpoint)
		if err != nil {
			fmt.Fprintf(os.Stderr, "%s is still in use; run `umount -f %s` to force\n", fc.Mountpoint, fc.Mountpoint)
		}
	}()

	sendReply(&ExecReply{
		Type:    ReplyInfo,
		Message: "mounted",
	})
	err = fusefs.Serve(c, plakarfs.NewFS(ctx, fc.StoreConfig, fc.PkgName, fc.PkgVersion, fc.Secret, fc.Repo, fc.LocateOptions, fc.Chrootfs))
	if err != nil {
		return err
	}
	<-c.Ready
	if err := c.MountError; err != nil {
		return err
	}
	return nil
}
