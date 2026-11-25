package ate

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"time"
)

// RouterConfig is the controller's mTLS client identity to the substrate
// router. The certificate comes from the podidentity signer the router trusts,
// so no shared secret exists.
type RouterConfig struct {
	URL        string // https://atenet-router.ate-system.svc:443
	ServerName string
	CertPath   string // key and chain in one PEM, projected by the kubelet
	CAPath     string // servicedns trust bundle
}

// Router calls into actors through atenet-router. The routing header is set
// from the caller's argument only; a header arriving on an HTTP request is
// never forwarded.
type Router struct {
	url      string
	atespace string
	client   *http.Client
}

// NewRouter builds the mTLS client. Certificate rotation is handled by
// re-reading the bundle when the TLS handshake fails.
func NewRouter(cfg RouterConfig, atespace string) (*Router, error) {
	if cfg.URL == "" || cfg.CertPath == "" || cfg.CAPath == "" {
		return nil, errors.New("ate: router URL, certificate path and CA path are required")
	}
	if cfg.ServerName == "" {
		cfg.ServerName = "atenet-router.ate-system.svc"
	}
	roots, err := loadPool(cfg.CAPath)
	if err != nil {
		return nil, err
	}
	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS13,
		ServerName: cfg.ServerName,
		RootCAs:    roots,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			pem, err := os.ReadFile(cfg.CertPath)
			if err != nil {
				return nil, fmt.Errorf("ate: read router certificate: %w", err)
			}
			cert, err := tls.X509KeyPair(pem, pem)
			if err != nil {
				return nil, fmt.Errorf("ate: parse router certificate: %w", err)
			}
			return &cert, nil
		},
	}
	transport := &http.Transport{
		TLSClientConfig:   tlsCfg,
		ForceAttemptHTTP2: true,
		MaxIdleConns:      16,
		IdleConnTimeout:   90 * time.Second,
		// No response-header timeout: a router call parks until the actor is
		// resumed and initialized, which is a caller-context decision, not a
		// property of the transport.
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
	}
	return &Router{
		url:      strings.TrimRight(cfg.URL, "/"),
		atespace: atespace,
		client:   &http.Client{Transport: transport},
	}, nil
}

// Invoke performs one HTTP call to the named actor. The response body is the
// caller's to close.
func (r *Router) Invoke(ctx context.Context, agentID string, req InvokeRequest) (*http.Response, error) {
	if strings.TrimSpace(agentID) == "" {
		return nil, errors.New("ate: actor name is required")
	}
	if req.Method == "" {
		req.Method = http.MethodPost
	}
	if !strings.HasPrefix(req.Path, "/") {
		return nil, fmt.Errorf("ate: path %q must start with /", req.Path)
	}
	httpReq, err := http.NewRequestWithContext(ctx, req.Method, r.url+req.Path, bytes.NewReader(req.Body))
	if err != nil {
		return nil, err
	}
	for k, v := range req.Header {
		httpReq.Header.Set(k, v)
	}
	// The routing header is written last: a caller-supplied header can never
	// redirect the call to another actor.
	httpReq.Header.Set("ate-target-actor", r.atespace+"/"+agentID)
	if len(req.Body) > 0 && httpReq.Header.Get("Content-Type") == "" {
		httpReq.Header.Set("Content-Type", "application/json")
	}
	resp, err := r.client.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("ate: invoke %s%s: %w", agentID, req.Path, err)
	}
	return resp, nil
}

// Invoke calls into an actor's supervisor, bounded by the caller's context.
func (c *Client) Invoke(ctx context.Context, agentID string, req InvokeRequest) (*http.Response, error) {
	router, err := c.router()
	if err != nil {
		return nil, err
	}
	return router.Invoke(ctx, agentID, req)
}

func (c *Client) router() (*Router, error) {
	c.routerOnce.Do(func() {
		c.routerErr = func() error {
			if c.cfg.RouterURL == "" {
				return errors.New("ate: router URL is not configured")
			}
			r, err := NewRouter(RouterConfig{
				URL:        c.cfg.RouterURL,
				ServerName: c.cfg.RouterServerName,
				CertPath:   c.cfg.RouterCertPath,
				CAPath:     c.cfg.RouterCAPath,
			}, c.cfg.Atespace)
			if err != nil {
				return err
			}
			c.routerClient = r
			return nil
		}()
	})
	return c.routerClient, c.routerErr
}
