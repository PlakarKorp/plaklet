package connector

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"

	sdk "github.com/PlakarKorp/integration-sdk"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type SpawnRequest struct {
	Integration string            `json:"integration"`
	Version     string            `json:"version"`
	Connector   sdk.ConnectorType `json:"connector"`
	Protocol    string            `json:"protocol"`
}

type SpawnResponse struct {
	Token string `json:"token"`
}

type RemoteConnector struct {
	Address   string
	TLSConfig *tls.Config
	request   SpawnRequest
}

func Remote(address string, tlscfg *tls.Config, req SpawnRequest) Factory {
	return GrpcFactory{
		RemoteConnector{
			Address:   address,
			TLSConfig: tlscfg,
			request:   req,
		},
	}
}

var ErrRefused = errors.New("proksy: request refused")

// Connect opens a TLS session to the proksy server in cfg, asks it to
// spawn the integration described by req, and returns a gRPC client
// running over that session. The returned conn must be closed when done.
func (c RemoteConnector) Connect(ctx context.Context) (grpc.ClientConnInterface, net.Conn, error) {
	var conn net.Conn

	httpclient := &http.Client{
		Transport: &http.Transport{
			MaxIdleConns:        1,
			MaxIdleConnsPerHost: 1,
			MaxConnsPerHost:     1,
			DialTLSContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				log.Printf("connecting to %s %s", network, addr)
				d := tls.Dialer{
					Config: c.TLSConfig,
				}
				var err error
				conn, err = d.DialContext(ctx, network, addr)
				if err != nil {
					return nil, err
				}
				return conn, nil
			},
		},
	}

	call := func(method string, route string, data any, expect any) error {
		url := fmt.Sprintf("https://%s%s", c.Address, route)
		var body io.Reader

		if data != nil {
			b, err := json.Marshal(data)
			if err != nil {
				return fmt.Errorf("failed to marshal data: %w", err)
			}
			body = bytes.NewBuffer(b)
		}

		req, err := http.NewRequestWithContext(ctx, method, url, body)
		if err != nil {
			return err
		}

		resp, err := httpclient.Do(req)
		if err != nil {
			return fmt.Errorf("%s %s: %w", method, url, err)
		}

		//defer resp.Body.Close() //nolint:errcheck

		if resp.StatusCode < http.StatusOK || resp.StatusCode > http.StatusMultipleChoices {
			return fmt.Errorf("%s %s: %s", method, url, resp.Status)
		}

		if expect != nil {
			err = json.NewDecoder(resp.Body).Decode(expect)
			if err != nil {
				return fmt.Errorf("failed to unmarshal data: %w", err)
			}
		}

		return nil
	}

	var res SpawnResponse
	if err := call("POST", "/connector", c.request, &res); err != nil {
		return nil, nil, fmt.Errorf("failed to request connector: %w", err)
	}

	if err := call("GET", "/grpc/"+res.Token, nil, nil); err != nil {
		return nil, nil, fmt.Errorf("failed to connect: %w", err)

	}

	client, err := grpc.NewClient("passthrough:///proxy",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithIdleTimeout(0),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return conn, nil

		}),
	)
	if err != nil {
		_ = conn.Close()
		return nil, nil, fmt.Errorf("grpc client: %w", err)
	}

	return client, conn, nil
}
