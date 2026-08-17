package main

import "testing"

func TestIsLoopbackListen(t *testing.T) {
	tests := []struct {
		address string
		want    bool
	}{
		{address: "127.0.0.1:8091", want: true},
		{address: "[::1]:8091", want: true},
		{address: "localhost:8091", want: true},
		{address: ":8091", want: false},
		{address: "0.0.0.0:8091", want: false},
		{address: "192.0.2.10:8091", want: false},
	}
	for _, tt := range tests {
		t.Run(tt.address, func(t *testing.T) {
			if got := isLoopbackListen(tt.address); got != tt.want {
				t.Fatalf("isLoopbackListen(%q) = %v, want %v", tt.address, got, tt.want)
			}
		})
	}
}
