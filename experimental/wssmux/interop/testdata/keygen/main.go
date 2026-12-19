// Generate PUBLIC loopback test fixtures only. Do not install these roots.
package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"time"
)

func must(e error) {
	if e != nil {
		panic(e)
	}
}
func save(name, kind string, der []byte) {
	must(os.WriteFile("interop/pki/"+name+".der", der, 0600))
	must(os.WriteFile("interop/pki/"+name+".pem", pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0600))
}
func main() {
	must(os.Mkdir("interop/pki", 0700))
	gen := func() *ecdsa.PrivateKey { k, e := ecdsa.GenerateKey(elliptic.P256(), rand.Reader); must(e); return k }
	at := func(year int) time.Time { return time.Date(year, 1, 1, 0, 0, 0, 0, time.UTC) }
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "PUBLIC TEST ONLY"}, NotBefore: at(2020), NotAfter: at(2040), BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign}
	root := gen()
	for i, name := range []string{"root", "wrong"} {
		key := root
		if i == 1 {
			key = gen()
		}
		der, e := x509.CreateCertificate(rand.Reader, ca, ca, &key.PublicKey, key)
		must(e)
		must(os.WriteFile("interop/pki/"+name+".der", der, 0600))
	}
	for i, name := range []string{"valid", "renewed", "expired"} {
		leaf := &x509.Certificate{SerialNumber: big.NewInt(int64(i + 2)), DNSNames: []string{"test.local"}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, NotBefore: at(2021), NotAfter: at(2039), ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, KeyUsage: x509.KeyUsageDigitalSignature}
		if i == 2 {
			leaf.NotAfter = at(2022)
		}
		key := gen()
		der, e := x509.CreateCertificate(rand.Reader, leaf, ca, &key.PublicKey, root)
		must(e)
		save(name, "CERTIFICATE", der)
		raw, e := x509.MarshalPKCS8PrivateKey(key)
		must(e)
		save(name+"-key", "PRIVATE KEY", raw)
	}
}
