package sqliteluna

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestClientRequestStatusHandling(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/stats":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"table_count":1}`))
		case "/api/tables":
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"ok":false,"error":"Unauthorized"}`))
		case "/api/query":
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"ok":false,"error":"Internal failure"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := NewClient(srv.URL, "test-key")

	// 200 OK succeeds
	out, err := c.Stats()
	if err != nil {
		t.Fatalf("expected 200 OK to succeed, got err: %v", err)
	}
	if !strings.Contains(out, "table_count") {
		t.Fatalf("unexpected body: %s", out)
	}

	// 401 Unauthorized returns error with status and body
	_, err = c.Tables()
	if err == nil {
		t.Fatal("expected error for 401 Unauthorized, got nil")
	}
	if !strings.Contains(err.Error(), "401") || !strings.Contains(err.Error(), "Unauthorized") {
		t.Fatalf("expected 401 and Unauthorized in error, got: %v", err)
	}

	// 500 Internal Server Error returns error with status and body
	_, err = c.Query("SELECT 1;")
	if err == nil {
		t.Fatal("expected error for 500 Internal Server Error, got nil")
	}
	if !strings.Contains(err.Error(), "500") || !strings.Contains(err.Error(), "Internal failure") {
		t.Fatalf("expected 500 and Internal failure in error, got: %v", err)
	}
}
