package main

import "testing"

func TestValidateClusterSecret(t *testing.T) {
	tests := []struct {
		name    string
		secret  string
		wantErr bool
	}{
		{name: "empty", secret: "", wantErr: true},
		{name: "too short", secret: "short-secret", wantErr: true},
		{name: "exact minimum", secret: "0123456789abcdef0123456789abcdef"},
		{name: "long enough", secret: "0123456789abcdef0123456789abcdef-extra"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateClusterSecret(tt.secret)
			if (err != nil) != tt.wantErr {
				t.Fatalf("validateClusterSecret() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}
