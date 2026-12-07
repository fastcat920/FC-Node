package node

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"time"

	log "github.com/sirupsen/logrus"
	"github.com/wyx2685/v2node/common/file"
)

func (c *Controller) renewCertTask(_ context.Context) error {
	l, err := NewLego(c.info.Common.CertInfo)
	if err != nil {
		log.WithField("tag", c.tag).Info("new lego error: ", err)
		return nil
	}
	err = l.RenewCert()
	if err != nil {
		log.WithField("tag", c.tag).Info("renew cert error: ", err)
		return nil
	}
	return nil
}

func (c *Controller) requestCert() error {
	cert := c.info.Common.CertInfo
	if err := c.setCertificatePaths(); err != nil {
		return err
	}
	switch cert.CertMode {
	case "none", "":
	case "file":
		_, err := tls.LoadX509KeyPair(cert.CertFile, cert.KeyFile)
		return err
	case "dns", "http":
		if cert.CertFile == "" || cert.KeyFile == "" {
			return fmt.Errorf("cert file path or key file path not exist")
		}
		if file.IsExist(cert.CertFile) && file.IsExist(cert.KeyFile) {
			_, err := tls.LoadX509KeyPair(cert.CertFile, cert.KeyFile)
			return err
		}
		l, err := NewLego(cert)
		if err != nil {
			return fmt.Errorf("create lego object error: %s", err)
		}
		err = l.CreateCert()
		if err != nil {
			return fmt.Errorf("create lego cert error: %s", err)
		}
	case "self":
		if cert.CertFile == "" || cert.KeyFile == "" {
			return fmt.Errorf("cert file path or key file path not exist")
		}
		if file.IsExist(cert.CertFile) && file.IsExist(cert.KeyFile) {
			_, err := tls.LoadX509KeyPair(cert.CertFile, cert.KeyFile)
			return err
		}
		err := generateSelfSslCertificate(
			cert.CertDomain,
			cert.CertFile,
			cert.KeyFile)
		if err != nil {
			return fmt.Errorf("generate self cert error: %s", err)
		}
	case "remote":
		_, err := tls.X509KeyPair([]byte(cert.TlsCert), []byte(cert.TlsKey))
		return err

	default:
		return fmt.Errorf("unsupported certmode: %s", cert.CertMode)
	}
	return nil
}

func generateSelfSslCertificate(domain, certPath, keyPath string) error {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return err
	}
	tmpl := &x509.Certificate{
		Version:      3,
		SerialNumber: big.NewInt(time.Now().Unix()),
		Subject: pkix.Name{
			CommonName: domain,
		},
		DNSNames:              []string{domain},
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		NotBefore:             time.Now(),
		NotAfter:              time.Now().AddDate(30, 0, 0),
	}
	cert, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, key.Public(), key)
	if err != nil {
		return err
	}
	return writePair(certPath, keyPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert}), pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}))
}

func atomicFile(path string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".catnode-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

func writePair(cert, key string, certPEM, keyPEM []byte) error {
	if filepath.Clean(cert) == filepath.Clean(key) {
		return fmt.Errorf("certificate and key paths coincide")
	}
	if _, err := tls.X509KeyPair(certPEM, keyPEM); err != nil {
		return fmt.Errorf("invalid certificate pair: %w", err)
	}
	if err := atomicFile(key, keyPEM); err != nil {
		return err
	}
	return atomicFile(cert, certPEM)
}

func (c *Controller) setCertificatePaths() error {
	info := c.info.Common
	cert := info.CertInfo
	switch cert.CertMode {
	case "remote", "file", "dns", "http", "self":
	case "", "none":
		return nil
	default:
		return fmt.Errorf("unsupported certmode: %s", cert.CertMode)
	}
	if info.TlsSettings.CertFile != "" && info.TlsSettings.KeyFile != "" {
		return nil
	}
	legacyCert, legacyKey := cert.CertFile, cert.KeyFile
	dir, err := filepath.Abs(filepath.Join(c.trafficDir, "certificates", cert.CertMode))
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	if info.TlsSettings.CertFile == "" {
		cert.CertFile = filepath.Join(dir, "cert.pem")
	}
	if info.TlsSettings.KeyFile == "" {
		cert.KeyFile = filepath.Join(dir, "key.pem")
	}
	if cert.CertMode == "remote" || (legacyCert == cert.CertFile && legacyKey == cert.KeyFile) {
		return nil
	}
	if _, err := tls.LoadX509KeyPair(cert.CertFile, cert.KeyFile); err == nil {
		return nil
	}
	// Existing file-mode installations may have an external renewal process.
	if cert.CertMode == "file" {
		pair, err := tls.LoadX509KeyPair(legacyCert, legacyKey)
		if err != nil {
			return err
		}
		if cert.CertDomain != "" {
			leaf, err := x509.ParseCertificate(pair.Certificate[0])
			if err != nil {
				return err
			}
			if err = leaf.VerifyHostname(cert.CertDomain); err != nil {
				return fmt.Errorf("legacy certificate does not match configured domain: %w", err)
			}
		}
		cert.CertFile, cert.KeyFile = legacyCert, legacyKey
		return nil
	}
	pair, err := tls.LoadX509KeyPair(legacyCert, legacyKey)
	if err != nil || cert.CertDomain == "" {
		return nil
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil || leaf.VerifyHostname(cert.CertDomain) != nil {
		return nil
	}
	// Import only missing defaults; explicit paths remain owned by the operator.
	for _, p := range [][2]string{{legacyCert, cert.CertFile}, {legacyKey, cert.KeyFile}} {
		if p[0] == p[1] {
			continue
		}
		data, err := os.ReadFile(p[0])
		if err != nil {
			return err
		}
		if err = atomicFile(p[1], data); err != nil {
			return err
		}
	}
	return nil
}
