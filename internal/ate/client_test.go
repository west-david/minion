package ate

import (
	"testing"
)

func TestTemplateNameFollowsTheDigestAndSize(t *testing.T) {
	c := &Client{cfg: Config{
		ActorImage:    "localhost:5001/minion/actor@sha256:0123456789abcdef0123456789abcdef",
		CPUMillicores: 2000,
		MemoryBytes:   2 << 30,
	}}
	if got, want := c.TemplateName(), "minion-omp-0123456789ab-2000m-2gi"; got != want {
		t.Fatalf("template name = %q, want %q", got, want)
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
