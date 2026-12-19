package bustest

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nkeys"
)

// Secure names the files a client needs to reach a server from
// StartSecure: a user credentials file and the CA that signed the
// server's certificate.
type Secure struct {
	CredsFile string
	CAFile    string
}

// StartSecure starts an embedded JetStream-enabled NATS server for t that
// requires TLS and signed-in users, as a production server would: it runs
// in operator mode, and its one account allows JetStream. It returns the
// server and the files of one user of that account. It fails the test if
// anything cannot be made or the server cannot start, and stops the server
// when t ends.
func StartSecure(t testing.TB) (*Server, Secure) {
	t.Helper()
	dir := t.TempDir()
	tlsCfg, caFile := secureTLS(t, dir)

	operator := secureKeys(t, nkeys.CreateOperator)
	opPub := securePublic(t, operator)
	opClaims := jwt.NewOperatorClaims(opPub)
	opJWT := secureEncode(t, opClaims, operator)
	opDecoded, err := jwt.DecodeOperatorClaims(opJWT)
	if err != nil {
		t.Fatalf("bustest: decode operator: %v", err)
	}

	resolver := &server.MemAccResolver{}
	sys := secureKeys(t, nkeys.CreateAccount)
	sysPub := securePublic(t, sys)
	secureStoreAccount(t, resolver, jwt.NewAccountClaims(sysPub), operator)

	account := secureKeys(t, nkeys.CreateAccount)
	accPub := securePublic(t, account)
	accClaims := jwt.NewAccountClaims(accPub)
	accClaims.Limits.JetStreamLimits = jwt.JetStreamLimits{MemoryStorage: -1, DiskStorage: -1, Streams: -1, Consumer: -1}
	secureStoreAccount(t, resolver, accClaims, operator)

	user := secureKeys(t, nkeys.CreateUser)
	userPub := securePublic(t, user)
	userClaims := jwt.NewUserClaims(userPub)
	userClaims.IssuerAccount = accPub
	userJWT := secureEncode(t, userClaims, account)
	seed, err := user.Seed()
	if err != nil {
		t.Fatalf("bustest: user seed: %v", err)
	}
	creds, err := jwt.FormatUserConfig(userJWT, seed)
	if err != nil {
		t.Fatalf("bustest: format creds: %v", err)
	}
	credsFile := filepath.Join(dir, "user.creds")
	if err := os.WriteFile(credsFile, creds, 0o600); err != nil {
		t.Fatalf("bustest: write creds: %v", err)
	}

	opts := &server.Options{
		Host:             "127.0.0.1",
		Port:             -1,
		JetStream:        true,
		StoreDir:         filepath.Join(dir, "js"),
		NoLog:            true,
		NoSigs:           true,
		TLSConfig:        tlsCfg,
		TLS:              true,
		TLSVerify:        false,
		TrustedOperators: []*jwt.OperatorClaims{opDecoded},
		AccountResolver:  resolver,
		SystemAccount:    sysPub,
	}
	ns, err := server.NewServer(opts)
	if err != nil {
		t.Fatalf("bustest: new secure nats server: %v", err)
	}
	s := &Server{ns: ns}
	ns.Start()
	if !ns.ReadyForConnections(readyTimeout) {
		s.Stop()
		t.Fatalf("bustest: secure nats server not ready within %v", readyTimeout)
	}
	t.Cleanup(s.Stop)
	return s, Secure{CredsFile: credsFile, CAFile: caFile}
}

func secureKeys(t testing.TB, create func() (nkeys.KeyPair, error)) nkeys.KeyPair {
	t.Helper()
	kp, err := create()
	if err != nil {
		t.Fatalf("bustest: create nkey: %v", err)
	}
	return kp
}

func securePublic(t testing.TB, kp nkeys.KeyPair) string {
	t.Helper()
	pub, err := kp.PublicKey()
	if err != nil {
		t.Fatalf("bustest: public key: %v", err)
	}
	return pub
}

func secureEncode(t testing.TB, c jwt.Claims, signer nkeys.KeyPair) string {
	t.Helper()
	s, err := c.Encode(signer)
	if err != nil {
		t.Fatalf("bustest: encode claims: %v", err)
	}
	return s
}

func secureStoreAccount(t testing.TB, r *server.MemAccResolver, c *jwt.AccountClaims, operator nkeys.KeyPair) {
	t.Helper()
	if err := r.Store(c.Subject, secureEncode(t, c, operator)); err != nil {
		t.Fatalf("bustest: store account: %v", err)
	}
}

// secureTLS makes a CA and a server certificate for 127.0.0.1 signed by it,
// writes the CA to dir, and returns the server's TLS config and the CA file.
func secureTLS(t testing.TB, dir string) (*tls.Config, string) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("bustest: CA key: %v", err)
	}
	now := time.Now()
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "bustest CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("bustest: CA certificate: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("bustest: parse CA: %v", err)
	}
	srvKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("bustest: server key: %v", err)
	}
	srvTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	srvDER, err := x509.CreateCertificate(rand.Reader, srvTmpl, caCert, &srvKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("bustest: server certificate: %v", err)
	}
	caFile := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o600); err != nil {
		t.Fatalf("bustest: write CA: %v", err)
	}
	return &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{srvDER}, PrivateKey: srvKey}},
		MinVersion:   tls.VersionTLS12,
	}, caFile
}
