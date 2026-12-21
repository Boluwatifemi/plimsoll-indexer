package api

import (
	"io"
	"net/http"
	"testing"
)

func TestV2AliasesAndV1DeprecationHeaders(t *testing.T) {
	srv := server()
	defer srv.Close()

	request := func(path string) (*http.Response, []byte) {
		t.Helper()
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("read %s response: %v", path, err)
		}
		return resp, body
	}

	v1, v1Body := request("/v1/assets")
	v2, v2Body := request("/v2/assets")
	if v1.StatusCode != http.StatusOK || v2.StatusCode != http.StatusOK {
		t.Fatalf("status codes: v1=%d v2=%d; want 200", v1.StatusCode, v2.StatusCode)
	}
	if string(v1Body) != string(v2Body) {
		t.Fatalf("versioned endpoint bodies differ:\nv1: %s\nv2: %s", v1Body, v2Body)
	}
	if got := v1.Header.Get("Deprecation"); got != "true" {
		t.Errorf("v1 Deprecation = %q, want true", got)
	}
	if got := v1.Header.Get("Link"); got != `</v2/assets>; rel="successor-version"` {
		t.Errorf("v1 Link = %q, want successor link to /v2/assets", got)
	}
	if got := v2.Header.Get("Deprecation"); got != "" {
		t.Errorf("v2 Deprecation = %q, want no deprecation header", got)
	}
	if got := v2.Header.Get("Link"); got != "" {
		t.Errorf("v2 Link = %q, want no successor link", got)
	}
}
