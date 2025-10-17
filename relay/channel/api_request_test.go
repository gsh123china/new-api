package channel

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/QuantumNous/new-api/dto"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/gin-gonic/gin"
)

// Test header filtering and transparent copy logic
func TestCopyTransparentHeaders(t *testing.T) {
	src := http.Header{}
	// should be dropped
	src.Set("Content-Length", "9999")
	src.Set("X-Forwarded-For", "1.1.1.1")
	src.Set("Connection", "keep-alive")
	src.Set("Authorization", "Bearer user-token")
	src.Set("Host", "example.com")
	src.Set("HTTP-Referer", "https://newapi.ai")
	src.Set("X-Title", "New API")
	// should be kept
	src.Set("User-Agent", "curl/8.0")
	src.Set("Accept", "application/json")
	src.Set("X-Custom", "abc")

	dst := http.Header{}
	copyTransparentHeaders(&dst, src)

	// dropped
	if dst.Get("Content-Length") != "" {
		t.Errorf("Content-Length should be dropped")
	}
	if dst.Get("X-Forwarded-For") != "" {
		t.Errorf("X-Forwarded-For should be dropped")
	}
	if dst.Get("Connection") != "" {
		t.Errorf("Connection should be dropped")
	}
	if dst.Get("Authorization") != "" {
		t.Errorf("Authorization should be dropped")
	}
	if dst.Get("Host") != "" {
		t.Errorf("Host should be dropped")
	}
	if dst.Get("HTTP-Referer") != "" {
		t.Errorf("HTTP-Referer should be dropped in transparent mode")
	}
	if dst.Get("X-Title") != "" {
		t.Errorf("X-Title should be dropped in transparent mode")
	}
	// kept
	if dst.Get("User-Agent") != "curl/8.0" {
		t.Errorf("User-Agent should be kept")
	}
	if dst.Get("Accept") != "application/json" {
		t.Errorf("Accept should be kept")
	}
	if dst.Get("X-Custom") != "abc" {
		t.Errorf("X-Custom should be kept")
	}
}

// Test SetupApiRequestHeader in transparent mode handles SSE Accept fallback
func TestSetupApiRequestHeaderTransparentSSE(t *testing.T) {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = &http.Request{Header: http.Header{}}

	info := &relaycommon.RelayInfo{}
	info.ChannelMeta = &relaycommon.ChannelMeta{ChannelSetting: dto.ChannelSettings{TransparentProxyEnabled: true}}
	info.IsStream = true

	hdr := http.Header{}
	SetupApiRequestHeader(info, c, &hdr)
	if hdr.Get("Accept") != "text/event-stream" {
		t.Fatalf("expected Accept to be text/event-stream in SSE fallback, got %q", hdr.Get("Accept"))
	}
}

// Test transparent mode with header override disabled
func TestTransparentModeHeaderOverrideDisabled(t *testing.T) {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = &http.Request{Header: http.Header{}}
	c.Request.Header.Set("X-Custom", "test")

	info := &relaycommon.RelayInfo{}
	info.ChannelMeta = &relaycommon.ChannelMeta{
		HeadersOverride: map[string]any{"X-Override": "should-not-apply"},
		ChannelSetting:  dto.ChannelSettings{TransparentProxyEnabled: true},
	}

	hdr := http.Header{}
	SetupApiRequestHeader(info, c, &hdr)

	// Custom header should be preserved
	if hdr.Get("X-Custom") != "test" {
		t.Errorf("expected X-Custom to be preserved, got %q", hdr.Get("X-Custom"))
	}

	// Override should NOT be applied in transparent mode
	if hdr.Get("X-Override") != "" {
		t.Errorf("header override should not be applied in transparent mode, got %q", hdr.Get("X-Override"))
	}
}

// Test Content-Length is always filtered
func TestContentLengthFiltered(t *testing.T) {
	src := http.Header{}
	src.Set("Content-Length", "12345")
	src.Set("content-length", "67890") // Test case-insensitive
	src.Set("X-Custom", "value")

	dst := http.Header{}
	copyTransparentHeaders(&dst, src)

	if dst.Get("Content-Length") != "" {
		t.Errorf("Content-Length should always be filtered, got %q", dst.Get("Content-Length"))
	}
	if dst.Get("content-length") != "" {
		t.Errorf("content-length (lowercase) should be filtered, got %q", dst.Get("content-length"))
	}
	if dst.Get("X-Custom") != "value" {
		t.Errorf("X-Custom should be preserved, got %q", dst.Get("X-Custom"))
	}
}

// Test case-insensitive header filtering
func TestCaseInsensitiveHeaderFiltering(t *testing.T) {
	testCases := []struct {
		header     string
		shouldDrop bool
	}{
		{"X-Forwarded-For", true},
		{"x-forwarded-for", true},
		{"X-FORWARDED-FOR", true},
		{"Authorization", true},
		{"authorization", true},
		{"AUTHORIZATION", true},
		{"X-Custom-Header", false},
		{"User-Agent", false},
	}

	for _, tc := range testCases {
		src := http.Header{}
		src.Set(tc.header, "test-value")

		dst := http.Header{}
		copyTransparentHeaders(&dst, src)

		if tc.shouldDrop && dst.Get(tc.header) != "" {
			t.Errorf("header %q should be dropped, but got %q", tc.header, dst.Get(tc.header))
		}
		if !tc.shouldDrop && dst.Get(tc.header) == "" {
			t.Errorf("header %q should be preserved, but was dropped", tc.header)
		}
	}
}
