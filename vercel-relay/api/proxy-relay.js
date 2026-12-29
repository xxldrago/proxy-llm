// Vercel Serverless Function - relay for proxy-llm
// Accepts request with x-relay-target and x-relay-path headers,
// forms the upstream URL and forwards the request, returning the response unchanged.

export default async function handler(req, res) {
  // 1. Handle pre-flight (CORS)
  if (req.method === 'OPTIONS') {
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Headers', '*');
    res.setHeader('Access-Control-Allow-Methods', 'GET,POST,OPTIONS');
    return res.status(204).end();
  }

  // 2. Read headers set by proxy-llm
  const targetOrigin = req.headers['x-relay-target'];
  const targetPath = req.headers['x-relay-path'] || '/';

  if (!targetOrigin) {
    return res.status(400).json({ error: 'x-relay-target header is required' });
  }

  // 3. Construct the upstream URL
  let upstreamUrl;
  try {
    upstreamUrl = new URL(targetPath, targetOrigin).toString();
  } catch (e) {
    return res.status(400).json({ error: 'invalid relay target' });
  }

  // 4. Copy headers except hop-by-hop
  const headers = new Headers();
  for (const [key, value] of Object.entries(req.headers)) {
    const lower = key.toLowerCase();
    if (
      lower === 'host' ||
      lower === 'cf-connecting-ip' ||
      lower === 'cf-ray' ||
      lower === 'x-relay-target' ||
      lower === 'x-relay-path' ||
      lower === 'content-length' || // recomputed by fetch
      lower === 'connection'
    ) {
      continue;
    }
    if (typeof value === 'string') {
      headers.set(lower, value);
    }
  }

  // 5. Read the body (for methods with a body)
  let body;
  if (req.method !== 'GET' && req.method !== 'HEAD') {
    body = JSON.stringify(req.body ?? {});
    headers.set('content-type', req.headers['content-type'] || 'application/json');
  }

  // 6. Forward the request to upstream
  let upstreamResponse;
  try {
    upstreamResponse = await fetch(upstreamUrl, {
      method: req.method,
      headers,
      body,
      cache: 'no-store',
    });
  } catch (err) {
    return res.status(502).json({ error: 'upstream request failed', detail: String(err) });
  }

  // 7. Return the response to the client (proxy-llm)
  const contentType = upstreamResponse.headers.get('content-type') || 'application/octet-stream';
  res.setHeader('Content-Type', contentType);
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET,POST,OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', '*');

  const buffer = Buffer.from(await upstreamResponse.arrayBuffer());
  return res.status(upstreamResponse.status).send(buffer);
}
