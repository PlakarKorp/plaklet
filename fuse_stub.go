//go:build !(with_mount && (linux || darwin))

package plaklet

import (
	"errors"

	"github.com/PlakarKorp/kloset/kcontext"
)

func (fc *FuseContext) ExecuteFUSE(ctx *kcontext.KContext, sendReply func(reply *ExecReply)) error {
	return errors.ErrUnsupported
}
