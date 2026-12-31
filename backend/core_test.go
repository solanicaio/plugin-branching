package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func envOf(vars map[string]string) func(string) string {
	return func(name string) string { return vars[name] }
}

func TestLocateCore(t *testing.T) {
	cases := []struct {
		name string
		env  map[string]string
		want coreLocation
	}{
		{
			name: "both variables set",
			env: map[string]string{
				"OPENEVEREST_URL":       "https://openeverest.example.com/",
				"OPENEVEREST_NAMESPACE": "everest-system",
				"POD_NAMESPACE":         "plugins",
			},
			want: coreLocation{
				URL: "https://openeverest.example.com", URLFrom: "OPENEVEREST_URL",
				Namespace: "everest-system", NamespaceFrom: "OPENEVEREST_NAMESPACE",
			},
		},
		{
			name: "no URL: core's default Service in OPENEVEREST_NAMESPACE",
			env: map[string]string{
				"OPENEVEREST_NAMESPACE": "everest-system",
				"POD_NAMESPACE":         "plugins",
			},
			want: coreLocation{
				URL:       "http://openeverest-server.everest-system.svc:8080",
				Namespace: "everest-system", NamespaceFrom: "OPENEVEREST_NAMESPACE",
			},
		},
		{
			name: "no namespace: core runs beside the plugin",
			env: map[string]string{
				"OPENEVEREST_URL": "http://core:8080",
				"POD_NAMESPACE":   "openeverest-system",
			},
			want: coreLocation{
				URL: "http://core:8080", URLFrom: "OPENEVEREST_URL",
				Namespace: "openeverest-system", NamespaceFrom: "POD_NAMESPACE",
			},
		},
		{
			name: "neither variable: the default Service in the pod's namespace",
			env:  map[string]string{"POD_NAMESPACE": "openeverest-system"},
			want: coreLocation{
				URL:       "http://openeverest-server.openeverest-system.svc:8080",
				Namespace: "openeverest-system", NamespaceFrom: "POD_NAMESPACE",
			},
		},
		{
			name: "blank values are unset",
			env: map[string]string{
				"OPENEVEREST_URL":       "  ",
				"OPENEVEREST_NAMESPACE": " ",
				"POD_NAMESPACE":         " openeverest-system ",
			},
			want: coreLocation{
				URL:       "http://openeverest-server.openeverest-system.svc:8080",
				Namespace: "openeverest-system", NamespaceFrom: "POD_NAMESPACE",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := locateCore(envOf(tc.env))
			if err != nil {
				t.Fatalf("locateCore: %v", err)
			}
			if got != tc.want {
				t.Errorf("locateCore = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestLocateCoreNoNamespace(t *testing.T) {
	// A URL alone is not enough: the namespace is part of the contract.
	for _, env := range []map[string]string{{}, {"OPENEVEREST_URL": "http://core:8080"}} {
		_, err := locateCore(envOf(env))
		if err == nil {
			t.Fatalf("locateCore(%v): want an error", env)
		}
		for _, name := range []string{"OPENEVEREST_NAMESPACE", "openeverest.namespace", "POD_NAMESPACE"} {
			if !strings.Contains(err.Error(), name) {
				t.Errorf("error %q does not name %s", err, name)
			}
		}
	}
}

func TestLocateCoreBadURL(t *testing.T) {
	for _, raw := range []string{"openeverest-server:8080", "ftp://core", "http://", "http://core/?a=b", "http://core/#x"} {
		_, err := locateCore(envOf(map[string]string{"OPENEVEREST_URL": raw, "POD_NAMESPACE": "ns"}))
		if err == nil {
			t.Errorf("locateCore(OPENEVEREST_URL=%q): want an error", raw)
			continue
		}
		if !strings.Contains(err.Error(), "openeverest.url") {
			t.Errorf("error %q does not name openeverest.url", err)
		}
	}
}

func TestURLHint(t *testing.T) {
	def, _ := locateCore(envOf(map[string]string{"POD_NAMESPACE": "openeverest-system"}))
	if h := def.urlHint(); !strings.Contains(h, "the default for OpenEverest in namespace openeverest-system (from POD_NAMESPACE)") || !strings.Contains(h, "openeverest.url") {
		t.Errorf("default urlHint = %q", h)
	}
	set, _ := locateCore(envOf(map[string]string{"OPENEVEREST_URL": "http://core:8080", "POD_NAMESPACE": "ns"}))
	if h := set.urlHint(); !strings.Contains(h, "http://core:8080 (from OPENEVEREST_URL)") {
		t.Errorf("urlHint = %q", h)
	}
}

func TestUserToken(t *testing.T) {
	cases := []struct {
		name    string
		headers map[string]string
		want    string
	}{
		{
			name:    "delegated user token from core's plugin proxy",
			headers: map[string]string{"OpenEverest-Delegated-Token": "delegated"},
			want:    "delegated",
		},
		{
			name: "the delegated token wins",
			headers: map[string]string{
				"OpenEverest-Delegated-Token": "delegated",
				"Authorization":               "Bearer direct",
			},
			want: "delegated",
		},
		{
			name:    "a direct request's bearer token",
			headers: map[string]string{"Authorization": "Bearer direct"},
			want:    "direct",
		},
		{name: "none"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/api/branches", nil)
			for k, v := range tc.headers {
				r.Header.Set(k, v)
			}
			got, err := userToken(r)
			if tc.want == "" {
				if err == nil {
					t.Errorf("userToken = %q, want an error", got)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Errorf("userToken = %q, %v, want %q", got, err, tc.want)
			}
		})
	}
}
