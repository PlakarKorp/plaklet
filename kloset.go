package plaklet

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"time"

	"github.com/PlakarKorp/integration-sdk"
	fsExporter "github.com/PlakarKorp/integrations/fs/exporter"
	fsImporter "github.com/PlakarKorp/integrations/fs/importer"
	fsStorage "github.com/PlakarKorp/integrations/fs/storage"
	"github.com/PlakarKorp/kloset/connectors"
	"github.com/PlakarKorp/kloset/connectors/exporter"
	"github.com/PlakarKorp/kloset/connectors/importer"
	"github.com/PlakarKorp/kloset/connectors/storage"
	"github.com/PlakarKorp/kloset/encryption"
	"github.com/PlakarKorp/kloset/kcontext"
	"github.com/PlakarKorp/kloset/repository"
	"github.com/PlakarKorp/plaklet/cached"
	"github.com/PlakarKorp/plaklet/connector"
)

const closeDelay time.Duration = time.Minute

type Closer interface {
	Close(context.Context) error
}

// ErrWrongPassphrase is returned when a passphrase does not open an encrypted
// kloset.
var ErrWrongPassphrase = errors.New("wrong passphrase")

// RepositoryKey returns the key that opens a kloset with the given
// configuration. It is nil for an unencrypted kloset, whatever the passphrase:
// a store connector always carries one, as the field is mandatory.
func RepositoryKey(config *storage.Configuration, passphrase string) ([]byte, error) {
	if config.Encryption == nil || passphrase == "" {
		return nil, nil
	}

	key, err := encryption.DeriveKey(config.Encryption.KDFParams, []byte(passphrase))
	if err != nil {
		return nil, err
	}
	if !encryption.VerifyCanary(config.Encryption, key) {
		return nil, ErrWrongPassphrase
	}
	return key, nil
}

// protocolOf extracts the protocol (scheme) from a configuration's location
// field, e.g. "s3" from "s3://host/bucket".
func protocolOf(conf *Configuration) string {
	for _, f := range conf.Fields {
		if f.Key == "location" {
			proto, _, _ := strings.Cut(f.Val, "://")
			return proto
		}
	}
	return ""
}

// mkimporter builds a source importer. It first tries a loaded plugin for the
// connector's integration; if none is registered it falls back to kloset's
// compiled-in importer registry (fs, stdio, tar).
func mkimporter(ctx *kcontext.KContext, conf *Configuration, ignores []string) (importer.Importer, error) {
	opts := &connectors.Options{
		Hostname:        "plaklet",
		OperatingSystem: runtime.GOOS,
		Architecture:    runtime.GOARCH,
		CWD:             "/",
		MaxConcurrency:  ctx.MaxConcurrency,
		Excludes:        ignores,
	}

	if conf.Integration.Name == "fs" {
		return fsImporter.NewFSImporter(ctx, opts, "fs", conf.params())
	}

	f, err := factoryFor(conf, integration.ConnectorTypeImporter)
	if err != nil {
		return nil, err
	}

	params, err := ResolveConfig(ctx, conf)
	if err != nil {
		return nil, err
	}

	return f.NewImporter(ctx, protocolOf(conf), params, opts)
}

// mkexporter builds a destination exporter, preferring a loaded plugin and
// falling back to kloset's compiled-in exporter registry (fs, stdio).
func mkexporter(ctx *kcontext.KContext, conf *Configuration) (exporter.Exporter, error) {
	opts := &connectors.Options{MaxConcurrency: ctx.MaxConcurrency}

	if conf.Integration.Name == "fs" {
		return fsExporter.NewFSExporter(ctx, opts, "fs", conf.params())
	}

	f, err := factoryFor(conf, integration.ConnectorTypeExporter)
	if err != nil {
		return nil, err
	}

	params, err := ResolveConfig(ctx, conf)
	if err != nil {
		return nil, err
	}

	return f.NewExporter(ctx, protocolOf(conf), params, opts)
}

// mkstorage opens the store described by a resolved connector config and returns
// it along with its passphrase (popped out of the params) and the remaining
// store params.
func mkstorage(ctx *kcontext.KContext, conf *Configuration) (storage.Store, string, map[string]string, error) {
	params, err := ResolveConfig(ctx, conf)
	if err != nil {
		return nil, "", nil, err
	}

	passphrase := params["passphrase"]
	delete(params, "passphrase")

	var store storage.Store
	if conf.Integration.Name == "fs" {
		store, err = fsStorage.NewStore(ctx, "fs", params)
	} else {
		var f connector.Factory
		if f, err = factoryFor(conf, integration.ConnectorTypeStorage); err == nil {
			store, err = f.NewStore(ctx, protocolOf(conf), params)
		}
	}
	if err != nil {
		return nil, "", nil, err
	}
	return store, passphrase, params, nil
}

// openrepo opens a kloset repository over an already-opened store. Unlike the
// plakman executor it does not go through the cached daemon: repository.New
// rebuilds the state in-process, which is what an edge (with no local cached
// daemon) needs.
func openrepo(ctx *kcontext.KContext, target *Configuration, store integration.Store, passphrase string, storeConfig map[string]string, rebuidState bool) (*repository.Repository, error) {
	serializedConfig, err := store.Open(ctx)
	if err != nil {
		return nil, err
	}

	repoConfig, err := storage.NewConfigurationFromWrappedBytes(serializedConfig)
	if err != nil {
		return nil, err
	}

	key, err := RepositoryKey(repoConfig, passphrase)
	if err != nil {
		return nil, err
	}

	repo, err := repository.NewRepository(ctx, key, store, serializedConfig, nil)
	if err != nil {
		return nil, err
	}

	if rebuidState {
		if _, err := cached.RebuildStateFromStore(ctx, repo.Configuration().RepositoryID, storeConfig, []byte(passphrase), false, target.Integration.Name, target.Integration.Version); err != nil {
			return nil, err
		}
	}

	return repo, nil
}

func ensureClose(ctx context.Context, closer Closer) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeDelay)
	err := closer.Close(ctx)
	if err != nil {
		LogWarn("plaklet: %v: close failed: %s", closer, err)
	}
	cancel()
}
