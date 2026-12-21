package api

import (
	"io"
	"net/http"
	"testing"
)

func TestV2AliasesAndV1DeprecationHeaders(t *testing.T) {
	srv := server()
	defer srv.Close()

	type response struct {
		statusCode int
		header     http.Header
		body       []byte
	}

	request := func(path string) response {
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
		return response{
			statusCode: resp.StatusCode,
			header:     resp.Header,
			body:       body,
		}
	}

	v1 := request("/v1/assets")
	v2 := request("/v2/assets")
	if v1.statusCode != http.StatusOK || v2.statusCode != http.StatusOK {
		t.Fatalf("status codes: v1=%d v2=%d; want 200", v1.statusCode, v2.statusCode)
	}
	if string(v1.body) != string(v2.body) {
		t.Fatalf("versioned endpoint bodies differ:\nv1: %s\nv2: %s", v1.body, v2.body)
	}
	if got := v1.header.Get("Deprecation"); got != "true" {
		t.Errorf("v1 Deprecation = %q, want true", got)
	}
	if got := v1.header.Get("Link"); got != `</v2/assets>; rel="successor-version"` {
		t.Errorf("v1 Link = %q, want successor link to /v2/assets", got)
	}
	if got := v2.header.Get("Deprecation"); got != "" {
		t.Errorf("v2 Deprecation = %q, want no deprecation header", got)
	}
	if got := v2.header.Get("Link"); got != "" {
		t.Errorf("v2 Link = %q, want no successor link", got)
	}
}
