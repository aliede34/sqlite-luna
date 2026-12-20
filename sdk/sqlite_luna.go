package sqliteluna

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type Client struct {
	BaseURL string
	APIKey  string
	HTTP    *http.Client
}

func NewClient(baseURL, apiKey string) *Client {
	return &Client{
		BaseURL: strings.TrimRight(baseURL, "/"),
		APIKey:  apiKey,
		HTTP:    &http.Client{Timeout: 10 * time.Second},
	}
}

func (c *Client) request(method, path, body string) (string, error) {
	var bodyReader io.Reader
	if body != "" {
		bodyReader = bytes.NewBufferString(body)
	}
	req, err := http.NewRequest(method, c.BaseURL+path, bodyReader)
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "text/plain; charset=utf-8")
	if c.APIKey != "" {
		req.Header.Set("X-API-Key", c.APIKey)
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg := strings.TrimSpace(string(b))
		if len(msg) > 512 {
			msg = msg[:512] + "..."
		}
		if msg != "" {
			return "", fmt.Errorf("sqlite-luna HTTP %d: %s", resp.StatusCode, msg)
		}
		return "", fmt.Errorf("sqlite-luna HTTP %d", resp.StatusCode)
	}
	return string(b), nil
}

func (c *Client) Query(sql string) (string, error) {
	return c.request("POST", "/api/query", sql)
}

func (c *Client) Tables() (string, error) {
	return c.request("GET", "/api/tables", "")
}

func (c *Client) Stats() (string, error) {
	return c.request("GET", "/api/stats", "")
}

func validateTableIdent(table string) error {
	if len(table) == 0 || len(table) > 128 {
		return fmt.Errorf("invalid table identifier: %q", table)
	}
	for i := 0; i < len(table); i++ {
		c := table[i]
		isLetter := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
		isDigit := c >= '0' && c <= '9'
		if (i == 0 && !isLetter) || (i > 0 && !isLetter && !isDigit) {
			return fmt.Errorf("invalid table identifier: %q", table)
		}
	}
	return nil
}

func (c *Client) VectorSearch(table string, vector []float64, topK int) (string, error) {
	if err := validateTableIdent(table); err != nil {
		return "", err
	}
	if topK <= 0 {
		topK = 5
	}
	parts := make([]string, len(vector))
	for i, v := range vector {
		parts[i] = strconv.FormatFloat(v, 'g', -1, 64)
	}
	vecStr := "[" + strings.Join(parts, ", ") + "]"
	return c.Query(fmt.Sprintf("VECTOR_SEARCH(%s, '%s', %d)", table, vecStr, topK))
}

func (c *Client) FulltextSearch(table, query string, topK int) (string, error) {
	if err := validateTableIdent(table); err != nil {
		return "", err
	}
	if topK <= 0 {
		topK = 5
	}
	safeQuery := strings.ReplaceAll(query, "'", "''")
	return c.Query(fmt.Sprintf("FULLTEXT_SEARCH(%s, '%s', %d)", table, safeQuery, topK))
}

func (c *Client) Explain(sql string) (string, error) {
	return c.Query("EXPLAIN " + sql)
}

func (c *Client) Batch(sql string) (string, error) {
	return c.request("POST", "/api/batch", sql)
}

func (c *Client) Cluster() (string, error) {
	return c.request("GET", "/api/cluster", "")
}

func (c *Client) Perf() (string, error) {
	return c.request("GET", "/api/perf", "")
}

func (c *Client) Databases() (string, error) {
	return c.request("GET", "/api/databases", "")
}
