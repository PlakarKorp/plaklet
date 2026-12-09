package plaklet

import (
	"testing"

	"github.com/PlakarKorp/plaklet/mtls"
	"github.com/stretchr/testify/require"
)

func TestCert(t *testing.T) {
	crt, _, err := mtls.Gencert()
	require.NoError(t, err)
	pemcrt, pemkey, err := FormatCertificate(crt)
	require.NoError(t, err)
	require.NotEmpty(t, pemcrt)
	require.NotEmpty(t, pemkey)

	crt2, err := ParseCertificate(pemcrt, pemkey)
	require.NoError(t, err)

	require.Equal(t, len(crt.Certificate), len(crt2.Certificate))
	for i := range len(crt.Certificate) {
		require.Equal(t, crt.Certificate[i], crt2.Certificate[i])
	}
	require.Equal(t, crt.PrivateKey, crt2.PrivateKey)

	pemcrt2, pemkey2, err := FormatCertificate(*crt2)
	require.NoError(t, err)

	require.Equal(t, pemcrt, pemcrt2)
	require.Equal(t, pemkey, pemkey2)
}
