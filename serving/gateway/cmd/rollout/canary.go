package main

// Canary mode (design: docs/design-questions.md Q30): judge the pods of `gateway-canary`
// (label track=canary) against the stable pods (track=stable) and either promote the canary's
// pod spec to the stable Deployment or scale the canary to 0.
//
// Failure is detected two ways: from the Kubernetes API (a canary container restarted, or no
// canary pod Ready within -ready-timeout: a crashing binary has no traffic and no metrics), and
// from metrics (the same rules as the flag rollout, canary as "treatment", stable as "control"),
// judged only after -grace from the canary's first request (cold caches would look like a
// regression).
//
// It talks to the API over REST with the pod's ServiceAccount token: list pods, get / patch
// the two Deployments, patch the canary's scale (infra/k8s/canary.yaml grants exactly that).

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"time"
)

const saDir = "/var/run/secrets/kubernetes.io/serviceaccount"

type kube struct {
	base, ns, token string
	hc              *http.Client
}

func inCluster() (*kube, error) {
	token, err := os.ReadFile(saDir + "/token")
	if err != nil {
		return nil, err
	}
	ca, err := os.ReadFile(saDir + "/ca.crt")
	if err != nil {
		return nil, err
	}
	ns, _ := os.ReadFile(saDir + "/namespace")
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(ca)
	return &kube{
		base:  "https://" + os.Getenv("KUBERNETES_SERVICE_HOST") + ":" + os.Getenv("KUBERNETES_SERVICE_PORT"),
		ns:    string(ns),
		token: string(token),
		hc:    &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}}},
	}, nil
}

func (k *kube) do(method, path, ctype string, body any, out any) error {
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, k.base+path, rd)
	req.Header.Set("Authorization", "Bearer "+k.token)
	if ctype != "" {
		req.Header.Set("Content-Type", ctype)
	}
	resp, err := k.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return fmt.Errorf("%s %s: %d %s", method, path, resp.StatusCode, b)
	}
	if out != nil {
		return json.Unmarshal(b, out)
	}
	return nil
}

type podInfo struct {
	name, ip, track string
	ready           bool
	restarts        int32
}

func (k *kube) pods(selector string) ([]podInfo, error) {
	var list struct {
		Items []struct {
			Metadata struct {
				Name   string            `json:"name"`
				Labels map[string]string `json:"labels"`
			} `json:"metadata"`
			Status struct {
				PodIP      string `json:"podIP"`
				Conditions []struct {
					Type, Status string
				} `json:"conditions"`
				ContainerStatuses     []struct{ RestartCount int32 } `json:"containerStatuses"`
				InitContainerStatuses []struct{ RestartCount int32 } `json:"initContainerStatuses"`
			} `json:"status"`
		} `json:"items"`
	}
	err := k.do("GET", "/api/v1/namespaces/"+k.ns+"/pods?labelSelector="+url.QueryEscape(selector), "", nil, &list)
	if err != nil {
		return nil, err
	}
	var out []podInfo
	for _, it := range list.Items {
		p := podInfo{name: it.Metadata.Name, ip: it.Status.PodIP, track: it.Metadata.Labels["track"]}
		for _, c := range it.Status.Conditions {
			if c.Type == "Ready" && c.Status == "True" {
				p.ready = true
			}
		}
		for _, c := range it.Status.ContainerStatuses {
			p.restarts += c.RestartCount
		}
		for _, c := range it.Status.InitContainerStatuses {
			p.restarts += c.RestartCount
		}
		out = append(out, p)
	}
	return out, nil
}

func (k *kube) scale(deploy string, n int) error {
	return k.do("PATCH", "/apis/apps/v1/namespaces/"+k.ns+"/deployments/"+deploy+"/scale",
		"application/merge-patch+json", map[string]any{"spec": map[string]any{"replicas": n}}, nil)
}

// promote copies the canary's gateway container (image, args) and models initContainer image
// into the stable Deployment, which then rolls (maxUnavailable 0, Q28).
func (k *kube) promote(canary, stable string) (map[string]any, error) {
	var d struct {
		Spec struct {
			Template struct {
				Spec struct {
					Containers     []map[string]any `json:"containers"`
					InitContainers []map[string]any `json:"initContainers"`
				} `json:"spec"`
			} `json:"template"`
		} `json:"spec"`
	}
	if err := k.do("GET", "/apis/apps/v1/namespaces/"+k.ns+"/deployments/"+canary, "", nil, &d); err != nil {
		return nil, err
	}
	var cs, ics []map[string]any
	for _, c := range d.Spec.Template.Spec.Containers {
		if c["name"] == "gateway" {
			cs = append(cs, map[string]any{"name": "gateway", "image": c["image"], "args": c["args"]})
		}
	}
	for _, c := range d.Spec.Template.Spec.InitContainers {
		if c["name"] == "models" {
			ics = append(ics, map[string]any{"name": "models", "image": c["image"]})
		}
	}
	patch := map[string]any{"spec": map[string]any{"template": map[string]any{"spec": map[string]any{
		"containers": cs, "initContainers": ics}}}}
	return patch, k.do("PATCH", "/apis/apps/v1/namespaces/"+k.ns+"/deployments/"+stable,
		"application/strategic-merge-patch+json", patch, nil)
}

// sumArms: one pod's arms added together (a canary is judged on all its traffic).
func sumArms(s snapshot) *armStats {
	out := newArm()
	for _, a := range s {
		add(snapshot{"x": out}, snapshot{"x": a})
	}
	return out
}

type canaryConfig struct {
	canary, stable, selector string
	metricsPort              int
	readyTimeout, grace      time.Duration
	hold, window, tick       time.Duration
	maxWait                  time.Duration // no judgement possible for this long after Ready: roll back
	minN                     float64
}

func runCanary(cfg canaryConfig, emit func(map[string]any)) {
	k, err := inCluster()
	if err != nil {
		emit(map[string]any{"event": "error", "error": err.Error()})
		os.Exit(1)
	}
	rollback := func(reason string, extra map[string]any) {
		err := k.scale(cfg.canary, 0)
		ev := map[string]any{"event": "rollback", "reason": reason}
		if err != nil {
			ev["scale_error"] = err.Error()
		}
		for key, v := range extra {
			ev[key] = v
		}
		emit(ev)
	}
	start := time.Now()
	emit(map[string]any{"event": "canary_start"})
	var readySince, firstTraffic, judgeStart time.Time
	prev := map[string]snapshot{}
	var ticks []snapshot
	keep := int(cfg.window / cfg.tick)
	for range time.Tick(cfg.tick) {
		pods, err := k.pods(cfg.selector)
		if err != nil {
			emit(map[string]any{"event": "api_error", "error": err.Error()})
			continue
		}
		var canaryReady bool
		var restarts int32
		nCanary := 0
		for _, p := range pods {
			if p.track == "canary" {
				nCanary++
				restarts += p.restarts
				canaryReady = canaryReady || p.ready
			}
		}
		switch {
		case restarts > 0:
			rollback("canary_restarted", map[string]any{"restarts": restarts, "canary_pods": nCanary})
			return
		case !canaryReady && time.Since(start) > cfg.readyTimeout:
			rollback("canary_not_ready", map[string]any{"canary_pods": nCanary})
			return
		case !canaryReady:
			emit(map[string]any{"event": "waiting_ready", "canary_pods": nCanary})
			continue
		}
		if readySince.IsZero() {
			readySince = time.Now()
			emit(map[string]any{"event": "canary_ready"})
		}

		d := snapshot{}
		seen := map[string]bool{}
		for _, p := range pods {
			if !p.ready || p.ip == "" {
				continue
			}
			seen[p.ip] = true
			sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			cur, err := scrape(sctx, "http://"+p.ip+":"+strconv.Itoa(cfg.metricsPort)+"/metrics")
			cancel()
			if err != nil {
				continue
			}
			if pp, ok := prev[p.ip]; ok {
				arm := "control"
				if p.track == "canary" {
					arm = "treatment"
				}
				add(d, snapshot{arm: sumArms(delta(cur, pp))})
			}
			prev[p.ip] = cur
		}
		for ip := range prev {
			if !seen[ip] {
				delete(prev, ip)
			}
		}
		// Grace starts at the canary's first request, not at Ready: clients find a new pod only
		// when they re-resolve (up to -max-conn-age later), and a grace spent idle protects
		// nothing (found in Q30: the canary was judged on its first, coldest seconds).
		if firstTraffic.IsZero() {
			if t := d["treatment"]; t != nil && t.n > 0 {
				firstTraffic = time.Now()
				emit(map[string]any{"event": "canary_traffic"})
			} else if time.Since(readySince) > cfg.maxWait {
				rollback("canary_not_enough_traffic", nil)
				return
			}
		}
		if firstTraffic.IsZero() || time.Since(firstTraffic) < cfg.grace {
			continue // warm-up: not judged, not kept in the window
		}
		if judgeStart.IsZero() {
			judgeStart = time.Now()
		}
		ticks = append(ticks, d)
		if len(ticks) > keep {
			ticks = ticks[1:]
		}
		w := snapshot{}
		for _, t := range ticks {
			add(w, t)
		}
		j := judge(w, cfg.minN)
		emit(map[string]any{"event": "judge", "j": j})
		switch {
		case j.Fail != "":
			rollback(j.Fail, map[string]any{"j": j})
			return
		case !j.Enough && time.Since(judgeStart) > cfg.maxWait:
			// a canary nobody sends traffic to cannot be judged; do not wait forever (found Q30)
			rollback("canary_not_enough_traffic", map[string]any{"j": j})
			return
		case j.Enough && time.Since(judgeStart) >= cfg.hold:
			patch, err := k.promote(cfg.canary, cfg.stable)
			if err != nil {
				emit(map[string]any{"event": "error", "error": err.Error()})
				rollback("promote_failed", nil)
				return
			}
			// the stable Deployment now rolls to the canary's spec; the canary pod is not
			// needed any more
			_ = k.scale(cfg.canary, 0)
			emit(map[string]any{"event": "promoted", "patch": patch})
			return
		}
	}
}
