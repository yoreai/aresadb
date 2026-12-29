// Test-only adapter for fake-gcs-server 1.54. Its XML PUT handler requires
// the signed-URL selector and returns object metadata as JSON, not headers.
// Keep the original encoded path and stream object bytes in both directions.
import http from 'node:http';
import { pipeline } from 'node:stream';

const local = process.argv.includes('--local');
const host = local ? '127.0.0.1' : 'fake-gcs';
const port = local ? 14444 : 4443;
const listenPort = local ? 14443 : 4443;

http.createServer((req, res) => {
  const put = req.method === 'PUT';
  let path = req.url;
  if (put) {
    path += (path.includes('?') ? '&' : '?') + 'X-Goog-Algorithm=GOOG4-RSA-SHA256';
  }
  const headers = { host: `localhost:${listenPort}` };
  for (const key of ['content-type', 'content-length', 'range']) {
    if (req.headers[key]) headers[key] = req.headers[key];
  }
  const fail = () => {
    if (res.headersSent) return res.destroy();
    res.writeHead(502).end('fake-gcs-server unavailable or invalid upload metadata');
  };
  const upstream = http.request({ host, port, method: req.method, path, headers }, async reply => {
    if (!put || reply.statusCode !== 200) {
      res.writeHead(reply.statusCode, reply.headers);
      pipeline(reply, res, () => {});
      return;
    }
    try {
      let body = '';
      reply.setEncoding('utf8');
      for await (const chunk of reply) {
        body += chunk;
        if (body.length > 65536) throw new Error('oversized metadata');
      }
      const { etag, generation } = JSON.parse(body);
      if (!etag || !generation) return fail();
      res.writeHead(200, { ETag: `"${etag}"`, 'x-goog-generation': generation }).end();
    } catch {
      fail();
    }
  });
  upstream.on('error', fail);
  upstream.setTimeout(15000, () => upstream.destroy());
  req.on('aborted', () => upstream.destroy());
  req.pipe(upstream);
}).listen(listenPort, local ? '127.0.0.1' : '0.0.0.0');
