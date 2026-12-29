// Cloudflare Worker relay for proxy-llm.
//
// Deploy:
//   npm install -g wrangler
//   wrangler init proxy-llm-relay
//   # replace src/index.js with this file
//   wrangler deploy
//
// The worker expects the relay client (proxy-llm) to send the original
// upstream origin in `x-relay-target` and the original path + query in
// `x-relay-path`. It forwards the request there and streams the response back.

export default {
  async fetch(request) {
    if (request.method === "OPTIONS") {
      return new Response(null, {
        status: 204,
        headers: {
          "Access-Control-Allow-Origin": "*",
          "Access-Control-Allow-Headers": "*",
          "Access-Control-Allow-Methods": "GET,POST,OPTIONS",
        },
      });
    }

    const targetOrigin = request.headers.get("x-relay-target");
    const targetPath = request.headers.get("x-relay-path") || "/";

    if (!targetOrigin) {
      return new Response(JSON.stringify({ error: "x-relay-target header is required" }), {
        status: 400,
        headers: { "content-type": "application/json" },
      });
    }

    let targetUrl;
    try {
      targetUrl = new URL(targetPath, targetOrigin).toString();
    } catch (err) {
      return new Response(JSON.stringify({ error: "invalid relay target" }), {
        status: 400,
        headers: { "content-type": "application/json" },
      });
    }

    const headers = new Headers(request.headers);
    // Cloudflare adds its own connection-level headers; do not forward them.
    headers.delete("host");
    headers.delete("cf-connecting-ip");
    headers.delete("cf-ray");
    headers.delete("x-relay-target");
    headers.delete("x-relay-path");

    let body;
    if (request.method !== "GET" && request.method !== "HEAD") {
      body = await request.arrayBuffer();
    }

    let upstreamResponse;
    try {
      upstreamResponse = await fetch(targetUrl, {
        method: request.method,
        headers,
        body,
        redirect: "manual",
      });
    } catch (err) {
      return new Response(JSON.stringify({ error: "upstream request failed", detail: String(err) }), {
        status: 502,
        headers: { "content-type": "application/json" },
      });
    }

    const responseHeaders = new Headers(upstreamResponse.headers);
    // Allow the gateway to inspect CORS regardless of upstream behavior.
    responseHeaders.set("Access-Control-Allow-Origin", "*");

    return new Response(upstreamResponse.body, {
      status: upstreamResponse.status,
      statusText: upstreamResponse.statusText,
      headers: responseHeaders,
    });
  },
};
