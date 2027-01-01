package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const requestTimeout = 5 * time.Second

type database struct {
	databaseSpec
	ID       string `json:"id"`
	Name     string `json:"name"`
	State    string `json:"state"`
	Endpoint string `json:"endpoint"`
}

type provisioner struct {
	baseURL string
	client  http.Client
}

func newProvisioner(baseURL string) (*provisioner, error) {
	u, err := url.Parse(baseURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" ||
		u.User != nil || (u.Path != "" && u.Path != "/") || strings.ContainsAny(baseURL, "?#") {
		return nil, errors.New("expected an HTTP or HTTPS origin such as http://localhost:8080")
	}
	if port := u.Port(); port != "" || strings.HasSuffix(u.Host, ":") {
		if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
			return nil, errors.New("invalid port")
		}
	}
	u.Path = "/databases"
	return &provisioner{
		baseURL: u.String(),
		client: http.Client{
			Timeout: requestTimeout,
			// A redirect could replay a non-idempotent POST.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

var errDatabaseNotFound = errors.New("no such database")

type apiError int

func (e apiError) Error() string {
	return fmt.Sprintf("provisioner returned HTTP %d (%s)", e, http.StatusText(int(e)))
}

func canRetryCreate(err error) bool {
	var op *net.OpError
	return err == apiError(http.StatusServiceUnavailable) || (errors.As(err, &op) && op.Op == "dial")
}

func (p *provisioner) create(ctx context.Context, name string, spec databaseSpec) (database, error) {
	body, err := json.Marshal(struct {
		Name string `json:"name"`
		databaseSpec
	}{name, spec})
	if err != nil {
		return database{}, err
	}
	return p.request(ctx, http.MethodPost, p.baseURL, bytes.NewReader(body), http.StatusCreated)
}

func (p *provisioner) get(ctx context.Context, id string) (database, error) {
	db, err := p.request(ctx, http.MethodGet, p.baseURL+"/"+url.PathEscape(id), nil, http.StatusOK)
	if err != nil {
		return database{}, err
	}
	if db.ID != id || db.Name == "" || db.Engine == "" || db.SizeGB <= 0 || (db.State == "READY" && db.Endpoint == "") {
		return database{}, fmt.Errorf("invalid provisioner response for %s", id)
	}
	return db, nil
}

func (p *provisioner) delete(ctx context.Context, id string) error {
	_, err := p.request(ctx, http.MethodDelete, p.baseURL+"/"+url.PathEscape(id), nil, http.StatusNoContent)
	return err
}

func (p *provisioner) request(ctx context.Context, method, target string, body io.Reader, want int) (database, error) {
	var db database
	req, err := http.NewRequestWithContext(ctx, method, target, body)
	if err != nil {
		return db, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return db, err
	}
	defer resp.Body.Close()

	// A missing route also returns 404. Only the provider can confirm absence.
	if resp.StatusCode == http.StatusNotFound {
		var reply struct {
			Error string `json:"error"`
		}
		if json.NewDecoder(resp.Body).Decode(&reply) == nil && reply.Error == errDatabaseNotFound.Error() {
			return db, errDatabaseNotFound
		}
	}
	if resp.StatusCode != want {
		return db, apiError(resp.StatusCode)
	}
	if want == http.StatusNoContent {
		return db, nil
	}
	if err := json.NewDecoder(resp.Body).Decode(&db); err != nil {
		return db, err
	}
	if db.ID == "" {
		return db, fmt.Errorf("provisioner returned no database ID")
	}
	return db, nil
}
