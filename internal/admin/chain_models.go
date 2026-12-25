package admin

import (
	"io"
	"net"
	"net/http"
	"strings"
	"time"
)

// handleChainModels returns the model catalog the public API serves. The
// admin listener asks the API listener on loopback with the first enabled
// server key, so the WebUI shows the same list (including the failover chain
// models and aliases) that clients see on /v1/models.
func (a *Server) handleChainModels(w http.ResponseWriter, r *http.Request) {
	cfg := a.manager.Config()
	key := cfg.FirstEnabledServerKey()
	if key == "" {
		writeAdminError(w, http.StatusServiceUnavailable, "models_unavailable", "no local server key is configured")
		return
	}
	host, port, err := net.SplitHostPort(strings.TrimSpace(cfg.Listen))
	if err != nil {
		writeAdminError(w, http.StatusBadGateway, "models_unavailable", "API listen address is not reachable")
		return
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	target := "http://" + net.JoinHostPort(host, port) + "/v1/models"
	request, err := http.NewRequestWithContext(r.Context(), http.MethodGet, target, nil)
	if err != nil {
		writeAdminError(w, http.StatusBadGateway, "models_unavailable", "could not build the model request")
		return
	}
	request.Header.Set("Authorization", "Bearer "+key)
	client := &http.Client{Timeout: 20 * time.Second}
	response, err := client.Do(request)
	if err != nil {
		writeAdminError(w, http.StatusBadGateway, "models_unavailable", "the API listener did not answer")
		return
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		writeAdminError(w, http.StatusBadGateway, "models_unavailable", "the API listener rejected the model request")
		return
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, 8<<20))
	if err != nil {
		writeAdminError(w, http.StatusBadGateway, "models_unavailable", "the model catalog could not be read")
		return
	}
	contentType := response.Header.Get("Content-Type")
	if contentType == "" {
		contentType = "application/json"
	}
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}
