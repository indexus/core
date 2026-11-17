// TCP forwarder: LISTEN_HOST:PORT -> TARGET_HOST:PORT.
// The gateway (dashboard/server.js) listens on 127.0.0.1 only; inside a
// container, Docker can publish only a port bound on 0.0.0.0. This forwards
// bytes and nothing else: HTTP, keep-alive and streaming pass unchanged.
//
//   node forward.mjs 0.0.0.0:5174 127.0.0.1:3847
//
// UNTESTED in the container. See DESIGN.md.
import net from "node:net";

const [listen = "0.0.0.0:5174", target = "127.0.0.1:3847"] = process.argv.slice(2);
const split = (address) => {
  const i = address.lastIndexOf(":");
  return [address.slice(0, i), Number(address.slice(i + 1))];
};
const [listenHost, listenPort] = split(listen);
const [targetHost, targetPort] = split(target);

const server = net.createServer((client) => {
  const upstream = net.connect(targetPort, targetHost);
  client.pipe(upstream).pipe(client);
  const close = () => {
    client.destroy();
    upstream.destroy();
  };
  client.on("error", close);
  upstream.on("error", close);
});
server.listen(listenPort, listenHost, () => console.log(`forwarding ${listen} -> ${target}`));
for (const signal of ["SIGTERM", "SIGINT"]) process.on(signal, () => process.exit(0));
