# Cloudflare Worker Relay for proxy-llm

## Overview
This worker accepts a request from the proxy-llm, extracts the upstream target from the `x-relay-target` and `x-relay-path` headers, and forwards the request to that upstream API. It then returns the upstream response unchanged.

## How it works
1. **Incoming request** – The proxy-llm forwards the request to the worker.
2. **Headers** – The worker reads:
   * `x-relay-target`: the base URL of the upstream API (e.g., `https://api.kilocode.ai`).
   * `x-relay-path`: the path and query string of the original request.
3. **Upstream URL** – Constructed as `targetOrigin + targetPath`.
4. **Headers** – All incoming headers are forwarded except for hop-by-hop headers (`host`, `cf-connecting-ip`, `cf-ray`, `x-relay-target`, `x-relay-path`).
5. **Request forwarding** – The worker forwards the request to the upstream using the same HTTP method, body, and headers.
6. **Response** – The response from the upstream is returned to the caller, preserving status, headers, and body.

## Deployment (Wrangler)

1. Install Wrangler:
   ```bash
   npm install -g wrangler
   ```
2. Create a new project:
   ```bash
   wrangler init proxy-llm-relay
   cd proxy-llm-relay
   ```
3. Replace `src/index.js` with the contents of `cloudflare-proxy-worker.js` (see file in `workers/`).
4. Add a route in `wrangler.toml`:
   ```toml
   [[routes]]
   pattern = "https://<account>.workers.dev/*"
   ```

## Example Deploy

```bash
wrangler deploy
```

After deployment, the worker URL (e.g., `https://my-worker.proxy-llm-relay.workers.dev`) can be added to `config.example.json` under `relay.urls` and used as an egress endpoint.

## Example usage in proxy-llm config

```json
"relay": {
  "enabled": true,
  "urls": ["https://my-worker.proxy-llm-relay.workers.dev"],
  "allowed_targets": [
    "https://api.kilocode.ai",
    "https://api.llm7.io",
    "https://llm7.io",
    "https://oai.endpoints.kepler.ai.cloud.ovh.net",
    "https://text.pollinations.ai"
  }
}
```

## Testing locally

You can run the worker locally with `wrangler dev`:

```bash
wrangler dev
```

Then send a test request:

```bash
curl -X POST http://127.0.0.1:8787/ \
  -H "Content-Type: application/json" \
  -H "x-relay-target: https://api.kilocode.ai" \
  -H "x-relay-path: /v1/chat/completions" \
  -d '{"model":"auto","messages":[{"role":"user","content":"Hello"}] }'
```

The worker will forward the request to `https://api.kilocode.ai/v1/chat/completions` and return the response.
```

Now we need to add the test for the Cloudflare worker. We already have a test that uses a mock server; the worker will be used later when deploying to actual Cloudflare. The test ensures that `acquireRelay` works with a proper URL and that the transport sets the correct headers.

Now we need to ensure the worker file is added to the repo. Let's add it.

We already created the file at `/Users/alekseimikhalkin/Documents/proxy-llm/workers/cloudflare-proxy-worker.js`. Let's verify it's tracked.
</think>
<tool_call>
<function=shell>
<parameter=command>
cd /Users/alekseimikhalkin/Documents/proxy-llm && git status --porcelain | grep workers