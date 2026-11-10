package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

const everestRequestTimeout = 10 * time.Second

func everestAPIURL() string {
	if v := os.Getenv("EVEREST_API_URL"); v != "" {
		return strings.TrimRight(v, "/")
	}
	// Injected by Kubernetes when the plugin runs in the same namespace as the "everest" Service.
	host := os.Getenv("EVEREST_SERVICE_HOST")
	port := os.Getenv("EVEREST_SERVICE_PORT")
	if host != "" && port != "" {
		return fmt.Sprintf("http://%s:%s", host, port)
	}
	return "http://everest.everest-system.svc.cluster.local:8080"
}

// statusError carries an HTTP status to return to the caller.
type statusError struct {
	status  int
	message string
}

func (e *statusError) Error() string { return e.message }

// instance is the subset of the Instance CR the plugin needs, and the
// whole of it.
type instance struct {
	Spec struct {
		ProviderRef struct {
			Name string `json:"name"`
		} `json:"providerRef"`
	} `json:"spec"`
	raw map[string]any
}

type everestClient struct {
	baseURL string
	http    *http.Client
}

func newEverestClient(baseURL string) *everestClient {
	return &everestClient{baseURL: baseURL, http: &http.Client{Timeout: everestRequestTimeout}}
}

func (c *everestClient) instanceURL(ref instanceRef, suffix string) string {
	return fmt.Sprintf("%s/v1/clusters/%s/namespaces/%s/instances/%s%s",
		c.baseURL,
		url.PathEscape(ref.k8sCluster),
		url.PathEscape(ref.namespace),
		url.PathEscape(ref.name),
		suffix,
	)
}

func (c *everestClient) get(ctx context.Context, token, apiURL string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, apiURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, &statusError{status: http.StatusBadGateway, message: "everest API unreachable"}
	}
	return resp, nil
}

// getInstance fetches the Instance as the calling user, which doubles as the
// authorization check for reading its branches: the Everest API enforces the
// user's own RBAC.
func (c *everestClient) getInstance(ctx context.Context, token string, ref instanceRef) (*instance, error) {
	resp, err := c.get(ctx, token, c.instanceURL(ref, ""))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound:
		return nil, &statusError{status: resp.StatusCode, message: http.StatusText(resp.StatusCode)}
	default:
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil, &statusError{status: http.StatusBadGateway, message: fmt.Sprintf("everest API returned %d", resp.StatusCode)}
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, &statusError{status: http.StatusBadGateway, message: "invalid instance response"}
	}
	var in instance
	if err := json.Unmarshal(body, &in); err != nil {
		return nil, &statusError{status: http.StatusBadGateway, message: "invalid instance response"}
	}
	if err := json.Unmarshal(body, &in.raw); err != nil {
		return nil, &statusError{status: http.StatusBadGateway, message: "invalid instance response"}
	}
	return &in, nil
}

// createInstanceDryRun asks the Everest API to create the Instance as the
// calling user, without persisting it: it checks both the user's right to
// create it and the provider's admission rules.
func (c *everestClient) createInstanceDryRun(ctx context.Context, token string, ref instanceRef, body []byte) error {
	apiURL := fmt.Sprintf("%s/v1/clusters/%s/namespaces/%s/instances?dryRun=All",
		c.baseURL, url.PathEscape(ref.k8sCluster), url.PathEscape(ref.namespace))
	return c.dryRun(ctx, token, http.MethodPost, apiURL, "application/json", body)
}

// updateInstanceDryRun asks the Everest API to update the Instance as the
// calling user, without changing it: whether the user may change it.
func (c *everestClient) updateInstanceDryRun(ctx context.Context, token string, ref instanceRef) error {
	return c.dryRun(ctx, token, http.MethodPatch, c.instanceURL(ref, "?dryRun=All"), "application/merge-patch+json", []byte("{}"))
}

// deleteInstance deletes the Instance through the Everest API as the calling
// user, so Everest checks the user may delete it.
func (c *everestClient) deleteInstance(ctx context.Context, token string, ref instanceRef) error {
	return c.dryRun(ctx, token, http.MethodDelete, c.instanceURL(ref, ""), "application/json", nil)
}

// dryRun sends a write as the calling user and maps its errors; it's a dry
// run when apiURL asks for one.
func (c *everestClient) dryRun(ctx context.Context, token, method, apiURL, contentType string, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, method, apiURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", contentType)
	resp, err := c.http.Do(req)
	if err != nil {
		return &statusError{status: http.StatusBadGateway, message: "everest API unreachable"}
	}
	defer resp.Body.Close()
	if resp.StatusCode < 300 {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	}
	var e struct {
		Message string `json:"message"`
	}
	_ = json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&e)
	switch resp.StatusCode {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusBadRequest, http.StatusConflict, http.StatusNotFound, http.StatusUnprocessableEntity:
		return &statusError{status: resp.StatusCode, message: cmp.Or(e.Message, http.StatusText(resp.StatusCode))}
	default:
		return &statusError{status: http.StatusBadGateway, message: fmt.Sprintf("everest API returned %d: %s", resp.StatusCode, e.Message)}
	}
}

// canManage reports whether the calling user may make and delete the instance's
// branches. That takes the read-connection permission: a branch copies the
// data, which whoever can read the instance's credentials can already do.
func (c *everestClient) canManage(ctx context.Context, token string, ref instanceRef) (bool, error) {
	resp, err := c.get(ctx, token, c.instanceURL(ref, "/connection"))
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	// Only the status matters; drop the credentials unread.
	_, _ = io.Copy(io.Discard, resp.Body)

	switch resp.StatusCode {
	case http.StatusOK:
		return true, nil
	// 404 until the instance publishes connection details, i.e. while it is not ready.
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound:
		return false, nil
	default:
		return false, &statusError{status: http.StatusBadGateway, message: fmt.Sprintf("everest API returned %d", resp.StatusCode)}
	}
}
