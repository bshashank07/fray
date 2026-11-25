package main

import "testing"

func TestListenAddrDefaultsToLoopback(t *testing.T) {
	t.Setenv("FRAY_ADDR", "")
	if got := listenAddr(); got != "127.0.0.1:8080" {
		t.Errorf("default listen address = %q, want 127.0.0.1:8080", got)
	}
}

func TestListenAddrHonorsExplicitConfig(t *testing.T) {
	t.Setenv("FRAY_ADDR", ":9090")
	if got := listenAddr(); got != ":9090" {
		t.Errorf("listen address = %q, want :9090", got)
	}
}
