package main

import (
	"crypto/ed25519"
	"encoding/base64"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/backpack/backpack/internal/app"
)

func TestReleaseSignatureBindsTheTagAndChecksums(t *testing.T) {
	key := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	public := key.Public().(ed25519.PublicKey)
	t.Setenv("RELEASE_SIGNING_KEY", base64.StdEncoding.EncodeToString(key))
	t.Setenv("GITHUB_REF_NAME", "v1.0.0")
	const tag = "v1.2.3-rc.1"
	sums := []byte("abcd  backpack_linux_amd64.tar.gz\n")
	path := filepath.Join(t.TempDir(), "SHA256SUMS")
	if err := os.WriteFile(path, sums, 0600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestSignSumsProcess$", "--", path, tag)
	cmd.Env = append(os.Environ(), "BACKPACK_TEST_SIGNSUMS=1")
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("signsums: %v\n%s", err, output)
	}
	encoded, err := os.ReadFile(path + ".sig")
	if err != nil {
		t.Fatal(err)
	}
	signature, err := base64.StdEncoding.DecodeString(string(encoded))
	if err != nil {
		t.Fatal(err)
	}
	if !ed25519.Verify(public, app.ReleaseSignedMessage(tag, sums), signature) {
		t.Fatal("published signature does not verify for the explicitly selected release")
	}
	if ed25519.Verify(public, app.ReleaseSignedMessage("v1.0.0", sums), signature) {
		t.Fatal("signature also verified for a different tag")
	}
	if ed25519.Verify(public, app.ReleaseSignedMessage(tag, []byte("changed\n")), signature) {
		t.Fatal("signature also verified for a modified checksum list")
	}
}

func TestSignSumsProcess(t *testing.T) {
	if os.Getenv("BACKPACK_TEST_SIGNSUMS") != "1" {
		t.Skip("subprocess fixture")
	}
	os.Args = []string{"signsums", os.Args[3], os.Args[4]}
	main()
}
