package execlog_test

import (
	"strings"
	"testing"

	"github.com/Novosapiens/reapi-cache-mirror/internal/execlog"
)

func TestReadsEverySpawnWithDigestAndPlatform(t *testing.T) {
	log := `{"mnemonic":"TestRunner","targetLabel":"//a:test","exitCode":0,
  "digest":{"hash":"ab","sizeBytes":"142","hashFunctionName":"SHA-256"},
  "platform":{"properties":[{"name":"Pool","value":"self-hosted"}]}}
{"mnemonic":"Genrule","exitCode":1,"digest":{"hash":"cd","sizeBytes":7}}
`
	var got []*execlog.Spawn
	if err := execlog.Read(strings.NewReader(log), func(s *execlog.Spawn) error {
		got = append(got, s)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("want 2 spawns, got %d", len(got))
	}
	if d := got[0].Digest; d.Hash != "ab" || d.SizeBytes.Int64() != 142 {
		t.Fatalf("first digest: %+v", d)
	}
	if p := got[0].Properties(); len(p) != 1 || p[0].Value != "self-hosted" {
		t.Fatalf("first platform: %+v", p)
	}
	if got[1].Digest.SizeBytes.Int64() != 7 || got[1].ExitCode != 1 || got[1].Properties() != nil {
		t.Fatalf("second spawn: %+v", got[1])
	}
}

func TestBadEntryNamesItsPosition(t *testing.T) {
	err := execlog.Read(strings.NewReader(`{"exitCode":0} {"exitCode":`), func(*execlog.Spawn) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "entry 2") {
		t.Fatalf("want an error naming entry 2, got %v", err)
	}
}
