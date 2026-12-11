package mtls

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPEM(t *testing.T) {
	crt, _, err := Gencert()
	require.NoError(t, err)
	pemcrt, pemkey, err := CertificateToPEM(crt)
	require.NoError(t, err)
	require.NotEmpty(t, pemcrt)
	require.NotEmpty(t, pemkey)

	crt2, err := CertificateFromPEM(pemcrt, pemkey)
	require.NoError(t, err)

	require.Equal(t, len(crt.Certificate), len(crt2.Certificate))
	for i := range len(crt.Certificate) {
		require.Equal(t, crt.Certificate[i], crt2.Certificate[i])
	}
	require.Equal(t, crt.PrivateKey, crt2.PrivateKey)

	pemcrt2, pemkey2, err := CertificateToPEM(crt2)
	require.NoError(t, err)

	require.Equal(t, pemcrt, pemcrt2)
	require.Equal(t, pemkey, pemkey2)
}
