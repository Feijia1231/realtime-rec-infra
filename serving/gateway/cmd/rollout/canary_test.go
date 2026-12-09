package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// A fake API server with the responses the real one gives for these calls.
func fakeAPI(t *testing.T, seen *[]string) *kube {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		*seen = append(*seen, r.Method+" "+r.URL.Path+" "+r.Header.Get("Content-Type")+" "+string(b))
		switch {
		case r.Method == "GET" && strings.HasSuffix(r.URL.Path, "/pods"):
			if r.URL.Query().Get("labelSelector") != "app=gateway" {
				t.Errorf("selector %q", r.URL.Query().Get("labelSelector"))
			}
			w.Write([]byte(`{"items":[
			 {"metadata":{"name":"s1","labels":{"track":"stable"}},"status":{"podIP":"10.0.0.1",
			   "conditions":[{"type":"Ready","status":"True"}],"containerStatuses":[{"restartCount":0}]}},
			 {"metadata":{"name":"c1","labels":{"track":"canary"}},"status":{"podIP":"10.0.0.2",
			   "conditions":[{"type":"Ready","status":"False"}],"containerStatuses":[{"restartCount":2}],
			   "initContainerStatuses":[{"restartCount":1}]}}]}`))
		case r.Method == "GET" && strings.HasSuffix(r.URL.Path, "/deployments/gateway-canary"):
			w.Write([]byte(`{"spec":{"template":{"spec":{
			 "containers":[{"name":"gateway","image":"rri-gateway:v2","args":["-version","v2"],"ports":[]}],
			 "initContainers":[{"name":"models","image":"rri-models:new"}]}}}}`))
		default:
			w.Write([]byte(`{}`))
		}
	}))
	t.Cleanup(srv.Close)
	return &kube{base: srv.URL, ns: "default", token: "x", hc: srv.Client()}
}

func TestPodsParsesReadyAndRestarts(t *testing.T) {
	var seen []string
	k := fakeAPI(t, &seen)
	ps, err := k.pods("app=gateway")
	if err != nil {
		t.Fatal(err)
	}
	if len(ps) != 2 || !ps[0].ready || ps[0].track != "stable" || ps[1].ready || ps[1].restarts != 3 {
		t.Fatalf("parsed %+v", ps)
	}
}

func TestPromoteCopiesCanarySpec(t *testing.T) {
	var seen []string
	k := fakeAPI(t, &seen)
	if _, err := k.promote("gateway-canary", "gateway"); err != nil {
		t.Fatal(err)
	}
	last := seen[len(seen)-1]
	if !strings.HasPrefix(last, "PATCH /apis/apps/v1/namespaces/default/deployments/gateway application/strategic-merge-patch+json") {
		t.Fatalf("patch call: %s", last)
	}
	var p struct {
		Spec struct {
			Template struct {
				Spec struct {
					Containers     []map[string]any `json:"containers"`
					InitContainers []map[string]any `json:"initContainers"`
				} `json:"spec"`
			} `json:"template"`
		} `json:"spec"`
	}
	json.Unmarshal([]byte(last[strings.Index(last, "{"):]), &p)
	c, ic := p.Spec.Template.Spec.Containers, p.Spec.Template.Spec.InitContainers
	if len(c) != 1 || c[0]["image"] != "rri-gateway:v2" || c[0]["ports"] != nil || len(ic) != 1 || ic[0]["image"] != "rri-models:new" {
		t.Fatalf("patch body: %+v / %+v", c, ic)
	}
}

func TestScaleIsAMergePatchOnTheScaleSubresource(t *testing.T) {
	var seen []string
	k := fakeAPI(t, &seen)
	if err := k.scale("gateway-canary", 0); err != nil {
		t.Fatal(err)
	}
	want := `PATCH /apis/apps/v1/namespaces/default/deployments/gateway-canary/scale application/merge-patch+json {"spec":{"replicas":0}}`
	if seen[0] != want {
		t.Fatalf("got %s", seen[0])
	}
}
