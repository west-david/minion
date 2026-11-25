package ate

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// templateConfig is a complete actor configuration; each test case changes one
// field and expects a different template.
func templateConfig() Config {
	return Config{
		APIServer:        "api.ate-system.svc:443",
		Atespace:         "minion",
		ControlURL:       "http://minion-controller.minion-system.svc.cluster.local:8081",
		ControlHost:      "minion-controller.minion-system.svc.cluster.local:8081",
		ControlAudience:  "https://minion.local/control",
		ActorImage:       "localhost:5001/minion/actor@sha256:0123456789abcdef0123456789abcdef",
		LiteLLMHost:      "litellm-proxy.p.shared.int",
		LiteLLMBaseURL:   "https://litellm-proxy.p.shared.int/v1",
		LiteLLMSecretURI: "ate-secret://k8s.io/default/minion-system/minion-litellm/token",
		WorkerLabel:      "workload: minion",
		CPUMillicores:    2000,
		MemoryBytes:      4 << 30,
		GitAuthorName:    "minion",
		GitAuthorEmail:   "minion@example.com",
	}
}

// A template is immutable, so the name has to change whenever anything baked
// into it changes. Naming it after the image alone would reuse a template whose
// control URL, audience or mounts no longer match the controller.
func TestTemplateNameCoversTheWholeConfiguration(t *testing.T) {
	base, err := (&Client{cfg: templateConfig()}).TemplateName()
	if err != nil {
		t.Fatalf("template name: %v", err)
	}
	if again, err := (&Client{cfg: templateConfig()}).TemplateName(); err != nil || again != base {
		t.Fatalf("identical configuration produced %q then %q (err %v)", base, again, err)
	}
	if !strings.HasPrefix(base, "minion-omp-") || len(base) != len("minion-omp-")+12 {
		t.Fatalf("template name = %q, want minion-omp-<12 hex>", base)
	}
	mutations := map[string]func(*Config){
		// ControlHost, LiteLLMHost and LiteLLMSecretURI are absent on purpose:
		// they shape the per-actor egress policy, which is reconciled on every
		// create, not the template.
		"control url":      func(c *Config) { c.ControlURL = "http://other:8081" },
		"audience":         func(c *Config) { c.ControlAudience = "https://minion.local/other" },
		"model base url":   func(c *Config) { c.LiteLLMBaseURL = "https://litellm-other/v1" },
		"worker selector":  func(c *Config) { c.WorkerLabel = "workload: other" },
		"git author name":  func(c *Config) { c.GitAuthorName = "someone-else" },
		"git author email": func(c *Config) { c.GitAuthorEmail = "else@example.com" },
		"image": func(c *Config) {
			c.ActorImage = "localhost:5001/minion/actor@sha256:ffffffffffffffffffffffffffffffff"
		},
		"cpu":              func(c *Config) { c.CPUMillicores = 4000 },
		"memory":           func(c *Config) { c.MemoryBytes = 8 << 30 },
		"atespace":         func(c *Config) { c.Atespace = "other" },
		"git identity off": func(c *Config) { c.GitAuthorName, c.GitAuthorEmail = "", "" },
	}
	for name, mutate := range mutations {
		cfg := templateConfig()
		mutate(&cfg)
		got, err := (&Client{cfg: cfg}).TemplateName()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got == base {
			t.Fatalf("%s did not change the template name (%q)", name, got)
		}
	}
}

func TestEgressAllowlistIsControllerAndModelOnly(t *testing.T) {
	c := &Client{cfg: Config{
		ControlHost:      "minion-controller.minion-system.svc.cluster.local:8080",
		ControlAudience:  "https://minion.local/control",
		LiteLLMHost:      "litellm-proxy.p.shared.int",
		LiteLLMSecretURI: "ate-secret://k8s.io/default/minion-system/minion-litellm/token",
	}}
	rules := c.egressRules()
	if len(rules) != 2 {
		t.Fatalf("rules = %d, want exactly the controller and the model gateway", len(rules))
	}
	control := rules[0].GetHttp()
	if control == nil {
		t.Fatal("first rule is not http")
	}
	if len(control.Hostnames) != 1 || control.Hostnames[0] != "minion-controller.minion-system.svc.cluster.local" {
		t.Fatalf("control hostnames = %v", control.Hostnames)
	}
	if len(control.Ports.GetNumbers()) != 1 || control.Ports.GetNumbers()[0] != 8080 {
		t.Fatalf("control ports = %v", control.Ports)
	}
	header := control.Effects.GetReplaceHeaders()
	if len(header) != 1 || header[0].GetHeader() != "Authorization" {
		t.Fatalf("control header = %+v", header)
	}
	jwt := header[0].GetActorJwt()
	if jwt == nil {
		t.Fatal("control rule does not inject an actor JWT")
	}
	if len(jwt.GetAudiences()) != 1 || jwt.GetAudiences()[0] != "https://minion.local/control" {
		t.Fatalf("audiences = %v", jwt.GetAudiences())
	}
	if jwt.GetExpirationSeconds() != 900 {
		t.Fatalf("expiration = %d, want 900", jwt.GetExpirationSeconds())
	}

	llm := rules[1].GetHttps()
	if llm == nil {
		t.Fatal("second rule is not https")
	}
	if len(llm.Hostnames) != 1 || llm.Hostnames[0] != "litellm-proxy.p.shared.int" {
		t.Fatalf("model hostnames = %v", llm.Hostnames)
	}
	cred := llm.Effects.GetReplaceHeaders()
	if len(cred) != 1 || cred[0].GetCredentialUri() != c.cfg.LiteLLMSecretURI {
		t.Fatalf("model credential = %+v", cred)
	}
	for _, rule := range rules {
		hosts := append(append([]string{}, rule.GetHttp().GetHostnames()...), rule.GetHttps().GetHostnames()...)
		for _, h := range hosts {
			if h == "github.com" || h == "api.github.com" {
				t.Fatalf("actor egress reaches a forge: %s", h)
			}
		}
	}
}

func TestNoModelRuleWithoutAHost(t *testing.T) {
	c := &Client{cfg: Config{ControlHost: "minion-controller.minion-system.svc.cluster.local:8080"}}
	if got := len(c.egressRules()); got != 1 {
		t.Fatalf("rules = %d, want only the control rule", got)
	}
}

func TestSplitHostPortDefaults(t *testing.T) {
	if host, port := splitHostPort("controller.svc:8080"); host != "controller.svc" || port != 8080 {
		t.Fatalf("got %s:%d", host, port)
	}
	if host, port := splitHostPort("controller.svc"); host != "controller.svc" || port != 80 {
		t.Fatalf("got %s:%d", host, port)
	}
}

// The routing header comes from the method argument. A caller that supplies
// one cannot redirect a call into another actor.
func TestRoutingIgnoresACallerSuppliedTarget(t *testing.T) {
	var got string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("ate-target-actor")
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	r := &Router{url: server.URL, atespace: "minion", client: server.Client()}
	resp, err := r.Invoke(context.Background(), "ag-1", InvokeRequest{
		Method: http.MethodGet,
		Path:   "/actor/v1/state",
		Header: map[string]string{"ate-target-actor": "minion/ag-other"},
	})
	if err != nil {
		t.Fatalf("invoke: %v", err)
	}
	resp.Body.Close()
	if got != "minion/ag-1" {
		t.Fatalf("routed to %q, want the argument's actor", got)
	}
}
