package schemaregistry

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

type Client struct {
	baseURL string
	http    *http.Client
}

func New(baseURL string) *Client {
	return &Client{baseURL: baseURL, http: &http.Client{Timeout: 10 * time.Second}}
}

type registerRequest struct {
	Schema     string `json:"schema"`
	SchemaType string `json:"schemaType"`
}

type registerResponse struct {
	ID int `json:"id"`
}

func (c *Client) RegisterProtobuf(subject, schema string) (int, error) {
	body, _ := json.Marshal(registerRequest{Schema: schema, SchemaType: "PROTOBUF"})
	url := fmt.Sprintf("%s/subjects/%s/versions", c.baseURL, subject)
	req, _ := http.NewRequest("POST", url, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/vnd.schemaregistry.v1+json")
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return 0, fmt.Errorf("register schema: %s: %s", resp.Status, string(raw))
	}
	var r registerResponse
	if err := json.Unmarshal(raw, &r); err != nil {
		return 0, err
	}
	return r.ID, nil
}
