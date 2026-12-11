package mtls

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
)

func CertificateToPEM(crt tls.Certificate) (string, string, error) {
	pemcrt, err := certificateToPEM(&crt)
	if err != nil {
		return "", "", err
	}
	pemkey, err := privateKeyToPEM(&crt)
	if err != nil {
		return "", "", err
	}
	return pemcrt, pemkey, nil
}

func CertificateFromPEM(pemcrt, pemkey string) (tls.Certificate, error) {
	var crt tls.Certificate
	if err := setCertificateFromPEM(&crt, pemcrt); err != nil {
		return tls.Certificate{}, err
	}
	if err := setPrivateKeyFromPEM(&crt, pemkey); err != nil {
		return tls.Certificate{}, err
	}
	return crt, nil
}

func privateKeyToPEM(crt *tls.Certificate) (string, error) {
	der, err := x509.MarshalPKCS8PrivateKey(crt.PrivateKey)
	if err != nil {
		return "", err
	}
	data := pem.EncodeToMemory(
		&pem.Block{
			Type:  "PRIVATE KEY",
			Bytes: der,
		},
	)
	return string(data), nil
}

func certificateToPEM(crt *tls.Certificate) (string, error) {
	data := pem.EncodeToMemory(
		&pem.Block{
			Type:  "CERTIFICATE",
			Bytes: crt.Certificate[0],
		},
	)
	return string(data), nil
}

func setPrivateKeyFromPEM(crt *tls.Certificate, pemkey string) error {
	block, rest := pem.Decode([]byte(pemkey))
	if block == nil || block.Type != "PRIVATE KEY" || len(rest) != 0 {
		return errors.New("Failed to decode PEM block")
	}

	pkey, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return err
	}
	crt.PrivateKey = pkey
	return nil
}

func setCertificateFromPEM(crt *tls.Certificate, pemcrt string) error {
	block, rest := pem.Decode([]byte(pemcrt))
	if block == nil || block.Type != "CERTIFICATE" || len(rest) != 0 {
		return errors.New("Failed to decode PEM block")
	}
	crt.Certificate = [][]byte{
		block.Bytes,
	}
	return nil
}
