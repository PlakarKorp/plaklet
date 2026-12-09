package plaklet

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
)

func FormatCertificate(crt tls.Certificate) (string, string, error) {
	pemcrt, err := formatCertificate(&crt)
	if err != nil {
		return "", "", err
	}
	pemkey, err := formatPrivateKey(&crt)
	if err != nil {
		return "", "", err
	}
	return pemcrt, pemkey, nil
}

func ParseCertificate(pemcrt, pemkey string) (*tls.Certificate, error) {
	var crt tls.Certificate
	if err := parseCertificate(&crt, pemcrt); err != nil {
		return nil, err
	}
	if err := parsePrivateKey(&crt, pemkey); err != nil {
		return nil, err
	}
	return &crt, nil
}

func formatPrivateKey(crt *tls.Certificate) (string, error) {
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

func formatCertificate(crt *tls.Certificate) (string, error) {
	data := pem.EncodeToMemory(
		&pem.Block{
			Type:  "CERTIFICATE",
			Bytes: crt.Certificate[0],
		},
	)
	return string(data), nil
}

func parsePrivateKey(crt *tls.Certificate, pemkey string) error {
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

func parseCertificate(crt *tls.Certificate, pemcrt string) error {
	block, rest := pem.Decode([]byte(pemcrt))
	if block == nil || block.Type != "CERTIFICATE" || len(rest) != 0 {
		return errors.New("Failed to decode PEM block")
	}
	crt.Certificate = [][]byte{
		block.Bytes,
	}
	return nil
}
