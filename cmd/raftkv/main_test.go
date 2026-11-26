package main

import "testing"

func TestParsePeers(t *testing.T) {
	m, err := parsePeers("2=127.0.0.1:7002, 1=127.0.0.1:7001")
	if err != nil || len(m) != 2 || m[0].ID != 1 || m.Addr(2) != "127.0.0.1:7002" {
		t.Fatalf("parsePeers = %v, %v", m, err)
	}
	for _, bad := range []string{"1", "0=x:1", "a=x:1", "1=x:1,1=y:2", "1="} {
		if _, err := parsePeers(bad); err == nil {
			t.Errorf("parsePeers(%q) succeeded, want error", bad)
		}
	}
	if m, err := parsePeers(""); err != nil || m != nil {
		t.Fatalf("empty peers = %v, %v", m, err)
	}
}
