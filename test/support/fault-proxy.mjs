import { createServer, request } from 'node:http';
import { once } from 'node:events';

function hasCheckpoint(body) {
  try {
    const commit = JSON.parse(body.toString('utf8'));
    return (
      Array.isArray(commit.updates) &&
      commit.updates.some(
        (update) =>
          update.action === 'add-snapshot' &&
          typeof update.snapshot?.summary?.['tableflow.kafka.offsets'] === 'string',
      )
    );
  } catch {
    return false;
  }
}

export async function createFaultProxy(targetUrl) {
  const target = new URL(targetUrl);
  let armed;
  let barrier;
  const server = createServer(async (incoming, outgoing) => {
    try {
      const chunks = [];
      for await (const chunk of incoming) chunks.push(chunk);
      const body = Buffer.concat(chunks);
      const fault = incoming.method === 'POST' && hasCheckpoint(body) ? armed : undefined;
      if (incoming.method === 'POST' && hasCheckpoint(body) && barrier) {
        const current = barrier;
        const commit = JSON.parse(body.toString('utf8'));
        const snapshot = commit.updates.find((update) => update.action === 'add-snapshot')?.snapshot;
        current.commits.push({
          parent: snapshot?.['parent-snapshot-id'] ?? null,
          requirement:
            commit.requirements?.find(
              (requirement) => requirement.type === 'assert-ref-snapshot-id' && requirement.ref === 'main',
            )?.['snapshot-id'] ?? null,
        });
        if (current.commits.length === current.parties) {
          barrier = undefined;
          current.release();
          current.resolve(current.commits);
        } else {
          await current.wait;
        }
        if (outgoing.destroyed) return;
      }
      if (fault?.phase === 'before') {
        armed = undefined;
        fault.resolve();
        return;
      }
      const upstream = request(
        {
          hostname: target.hostname,
          port: target.port,
          path: incoming.url,
          method: incoming.method,
          headers: { ...incoming.headers, host: target.host },
        },
        (response) => {
          if (fault?.phase === 'after' && response.statusCode >= 200 && response.statusCode < 300) {
            response.resume();
            response.once('end', () => {
              armed = undefined;
              fault.resolve();
            });
            return;
          }
          outgoing.writeHead(response.statusCode, response.headers);
          response.pipe(outgoing);
        },
      );
      upstream.on('error', (error) => outgoing.destroy(error));
      upstream.end(body);
    } catch (error) {
      outgoing.destroy(error);
    }
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = server.address();
  return {
    url: `http://127.0.0.1:${address.port}`,
    arm(phase) {
      if (armed || barrier) throw new Error('A fault is already armed');
      return new Promise((resolve) => {
        armed = { phase, resolve };
      });
    },
    barrier(parties) {
      if (armed || barrier) throw new Error('A fault is already armed');
      let release;
      const wait = new Promise((resolve) => {
        release = resolve;
      });
      return new Promise((resolve) => {
        barrier = { parties, commits: [], wait, release, resolve };
      });
    },
    async close() {
      barrier?.release();
      barrier = undefined;
      server.closeAllConnections();
      await new Promise((resolve, reject) => server.close((error) => (error ? reject(error) : resolve())));
    },
  };
}
