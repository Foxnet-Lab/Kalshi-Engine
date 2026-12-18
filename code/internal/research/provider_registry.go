package research

// PROVIDERS-A §2 (v2.9 provider core): the 5-provider preset factory.
// Model refs are "<providerID>/<remoteModelID>" split on the FIRST "/" so
// multi-slash OpenRouter ids (openrouter/google/gemma-4-31b-it:free) resolve
// cleanly. Provider.Name() stays the FULL modelRef so ModelRouter ladder lookup
// and modelsUseProvider(..., "freeinference") match 1:1.
//
// A ref whose provider has an EMPTY APIKey (or an unknown provider with no
// default base URL) is skipped and recorded in `skipped` — partial keys never
// crash the boot.

import "strings"

// DefaultProviderBaseURLs are the built-in OpenAI-compatible API roots for the
// five preset providers (no trailing slash; requests go to {base}/chat/completions).
var DefaultProviderBaseURLs = map[string]string{
	"openrouter":    "https://openrouter.ai/api/v1",
	"freeinference": "https://freeinference.org/v1",
	"google":        "https://generativelanguage.googleapis.com/v1beta/openai",
	"opencode_zen":  "https://opencode.ai/inference/openai/v1",
	"opencode_go":   "https://opencode.ai/zen/go/v1",
}

// ProviderEndpoint is one provider's resolved connection config supplied by
// the caller (env/config layer): ID is the provider id (openrouter,
// freeinference, google, opencode_zen, opencode_go), BaseURL optionally
// overrides the built-in preset, APIKey is required to enable the provider,
// Headers optionally add/override per-request headers.
type ProviderEndpoint struct {
	ID      string
	BaseURL string
	APIKey  string
	Headers map[string]string
}

// ProviderDefaultBaseURL returns the built-in preset base URL for a provider id.
func ProviderDefaultBaseURL(providerID string) (string, bool) {
	u, ok := DefaultProviderBaseURLs[providerID]
	return u, ok
}

// splitModelRef splits "<providerID>/<remoteModelID>" on the FIRST "/" only —
// the remote id may contain further slashes (OpenRouter multi-slash model ids
// such as "google/gemma-4-31b-it:free"). ok=false for empty/malformed refs.
func splitModelRef(ref string) (providerID, remoteModelID string, ok bool) {
	ref = strings.TrimSpace(ref)
	i := strings.Index(ref, "/")
	if i <= 0 || i >= len(ref)-1 {
		return "", "", false
	}
	return ref[:i], ref[i+1:], true
}

// defaultProviderHeaders returns the preset extra headers for a provider
// (endpoint.Headers override these per key).
func defaultProviderHeaders(providerID string) map[string]string {
	switch providerID {
	case "openrouter":
		return map[string]string{
			"HTTP-Referer": "https://github.com/Foxnet-Lab/Kalshi-Engine",
			"X-Title":      "kalshi-engine",
		}
	case "opencode_go":
		return map[string]string{
			"x-opencode-client": "kalshi-engine",
		}
	}
	return nil
}

// BuildProviders constructs one HTTPProvider per enabled modelRef, in input
// order. Each ref is split on the first "/" into (providerID, remoteModelID);
// the provider's BaseURL comes from endpoints[providerID].BaseURL or the
// built-in preset; its APIKey is endpoints[providerID].APIKey. Any ref whose
// provider has an empty APIKey, unknown provider without a preset base URL, or
// malformed ref is recorded in `skipped` (never fatal).
func BuildProviders(modelRefs []string, endpoints map[string]ProviderEndpoint) (providers []Provider, skipped []string) {
	for _, rawRef := range modelRefs {
		ref := strings.TrimSpace(rawRef)
		if ref == "" {
			if rawRef != "" {
				skipped = append(skipped, rawRef)
			}
			continue
		}
		providerID, remoteModel, ok := splitModelRef(ref)
		if !ok {
			skipped = append(skipped, ref)
			continue
		}
		ep := endpoints[providerID]
		apiKey := strings.TrimSpace(ep.APIKey)
		baseURL := strings.TrimSpace(ep.BaseURL)
		if baseURL == "" {
			baseURL = DefaultProviderBaseURLs[providerID]
		}
		if apiKey == "" || baseURL == "" {
			// Missing key (or unknown provider without a preset base): skip —
			// partial keys never crash.
			skipped = append(skipped, ref)
			continue
		}
		headers := mergeProviderHeaders(defaultProviderHeaders(providerID), ep.Headers)
		providers = append(providers, NewHTTPProvider(HTTPProviderConfig{
			Name:    ref, // FULL modelRef (e.g. "freeinference/deepseek-v4-flash")
			BaseURL: baseURL,
			APIKey:  apiKey,
			Model:   remoteModel, // everything after the first "/"
			Headers: headers,
		}))
	}
	return providers, skipped
}

// mergeProviderHeaders copies defaults then applies overrides (nil-safe).
func mergeProviderHeaders(defaults, overrides map[string]string) map[string]string {
	out := map[string]string{}
	for k, v := range defaults {
		out[k] = v
	}
	for k, v := range overrides {
		out[k] = v
	}
	return out
}
