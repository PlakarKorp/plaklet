package plaklet

import (
	"context"
	"errors"
	"log"
	"slices"

	"github.com/PlakarKorp/integration-sdk"
	"github.com/google/uuid"
)

var ErrCircularSecretManagerDependency = errors.New("circular secret manager dependendy")

func ResolveConfig(ctx context.Context, conf *Configuration) (map[string]string, error) {
	cache := make(map[uuid.UUID]integration.SecretProvider)

	defer func() {
		for _, pr := range cache {
			_ = pr.Close(ctx)
		}
	}()

	params, err := resolveConfig(ctx, conf, cache, nil)
	if err != nil {
		return nil, err
	}

	return params, nil
}

func resolveConfig(ctx context.Context, config *Configuration, cache map[uuid.UUID]integration.SecretProvider, usedProviders []uuid.UUID) (map[string]string, error) {
	params := make(map[string]string)

	for _, field := range config.Fields {
		val, err := resolveConfigField(ctx, field, cache, usedProviders)
		if err != nil {
			return nil, err
		}
		params[field.Key] = val
	}

	return params, nil
}

func resolveConfigField(ctx context.Context, field ConfigurationField, cache map[uuid.UUID]integration.SecretProvider, usedProviders []uuid.UUID) (string, error) {
	if field.Provider == nil {
		return field.Val, nil
	}

	cached, found := cache[field.Provider.Id]
	if found {
		return cached.Resolve(ctx, field.Val)
	}

	log.Printf("resolving %s=%s from provider %s %s@%s", field.Key, field.Val, field.Provider.Id, field.Provider.Integration.Name, field.Provider.Integration.Version)

	if slices.Contains(usedProviders, field.Provider.Id) {
		return "", ErrCircularSecretManagerDependency
	}

	params, err := resolveConfig(ctx, field.Provider, cache, append(usedProviders, field.Provider.Id))
	if err != nil {
		return "", err
	}

	f, err := factoryFor(field.Provider, integration.ConnectorTypeSecretProvider)
	if err != nil {
		return "", err
	}

	resolver, err := f.NewSecretProvider(ctx, params)
	if err != nil {
		return "", err
	}

	cache[field.Provider.Id] = resolver

	return resolver.Resolve(ctx, field.Val)
}
