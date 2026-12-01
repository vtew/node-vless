import { WebSocketServer, createWebSocketStream } from "ws";
import http from "http";
import { Readable } from "stream";
import { once } from "events";
import { connect } from "net";
import { pipeline } from "stream/promises";
import { Tunnel, ConfigHandler } from "cloudflared";
import service from "./service.mjs";

const input = service.input();
const UUID = input.uuid.expose();
const USER = Buffer.from(UUID.replace(/-/g, ""), "hex");

const server = http.createServer((_, res) => {
  res.statusCode = 426;
  res.end();
});

new WebSocketServer({ server }).on("connection", (ws, req) =>
  handle(toReadable(req, ws), ws),
);

server.listen(service.port(), "0.0.0.0", () => {
  if (input.token) {
    const tunnel = Tunnel.withToken(input.token.expose());
    tunnel.on("error", (err) => console.error("tunnel:", err.message));
    new ConfigHandler(tunnel);
    tunnel.once("url", (url) => console.log(`SNI: ${url}`));
  } else {
    const tunnel = Tunnel.quick(`http://[::]:${service.port()}`);
    tunnel.on("error", (err) => console.error("tunnel:", err.message));
    tunnel.once("url", (url) =>
      console.log(`SNI: ${new URL(url).hostname}`),
    );
  }
});

const toReadable = (req, ws) => {
  ws.pause();
  const readable = new Readable({
    read: () => ws.resume(),
    destroy: (err, cb) => {
      ws.terminate();
      cb(err);
    },
  });
  const earlyData = req.headers["sec-websocket-protocol"];
  earlyData && readable.push(Buffer.from(earlyData, "base64"));
  ws.on("message", (data) => readable.push(data) || ws.pause());
  ws.on("close", () => readable.push(null));
  ws.on("error", (err) => readable.destroy(err));
  return readable;
};

const handle = async (readable, ws) => {
  let socket;
  try {
    const [chunk] = await once(readable, "data");
    const { port, address, offset } = decodeHeader(chunk);
    socket = connect({ host: address, port, noDelay: true });
    await once(socket, "connect");
    ws.send(new Uint8Array(2));
    socket.write(chunk.subarray(offset));
    await Promise.all([
      pipeline(readable, socket),
      pipeline(socket, createWebSocketStream(ws, { encoding: null })),
    ]);
  } catch {
  } finally {
    socket?.destroy();
    ws.terminate();
  }
};

const decodeHeader = (buf) => {
  let offset = 0;
  const id = buf.subarray(++offset, (offset += 16));
  if (!USER.equals(id)) {
    throw new Error();
  }
  offset += buf[offset] + 1;
  const command = buf[offset++];
  if (command !== 1) {
    throw new Error();
  }
  const port = buf.readUInt16BE(offset);
  offset += 2;
  let address;
  switch (buf[offset++]) {
    case 1:
      address = buf.subarray(offset, (offset += 4)).join(".");
      break;
    case 2:
      const len = buf[offset++];
      address = buf.subarray(offset, (offset += len)).toString();
      break;
    case 3:
      address = stringifyIPv6(buf.subarray(offset, (offset += 16)));
      break;
    default:
      throw new Error();
  }
  return { port, address, offset };
};

const stringifyIPv6 = (buf) =>
  Array.from({ length: 8 }, (_, i) =>
    buf.readUInt16BE(i * 2).toString(16),
  ).join(":");
