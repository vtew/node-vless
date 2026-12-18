import "dotenv/config";
import { randomUUID } from "node:crypto";
import { WebSocketServer, createWebSocketStream } from "ws";
import { on, once } from "node:events";
import { connect } from "node:net";
import { pipeline } from "node:stream/promises";
import { bin, install, Tunnel } from "cloudflared";

const PORT = process.env.PORT || 8080;
const UUID = process.env.UUID || randomUUID();
const USER_ID = Buffer.from(UUID.replace(/-/g, ""), "hex");
console.log(`UUID: ${UUID}`);

new WebSocketServer({ port: PORT })
  .on("listening", async () => {
    await install(bin, {});
    if (process.env.TOKEN) {
      Tunnel.withToken(process.env.TOKEN);
    } else {
      const [url] = await once(Tunnel.quick(`http://localhost:${PORT}`), "url");
      console.log(`SNI: ${new URL(url).hostname}`);
    }
  })
  .on("connection", async (ws, req) => {
    const duplex = createWebSocketStream(ws);
    duplex.on("error", Function.prototype);
    let socket;
    try {
      const buf = Buffer.from(
        req.headers["sec-websocket-protocol"] || "",
        "base64",
      );
      const signal = AbortSignal.timeout(10000);
      const { port, address } = await parse(duplex, buf, signal);
      socket = connect({ host: address, port, noDelay: true });
      socket.on("error", Function.prototype);
      await once(socket, "connect", { signal });
      socket.setTimeout(60000, () => socket.destroy());
      duplex.write(new Uint8Array(2));
      await Promise.all([pipeline(duplex, socket), pipeline(socket, duplex)]);
    } catch {
    } finally {
      socket?.destroy();
      duplex.destroy();
    }
  });

async function parse(stream, buf, signal) {
  const read = async (n) => {
    const drain = () => {
      let chunk;
      while (buf.length < n && (chunk = stream.read())) {
        buf = buf.length ? Buffer.concat([buf, chunk]) : chunk;
      }
      return buf.length >= n;
    };
    if (drain()) return;
    if (stream.readableEnded || stream.destroyed) throw new Error();
    for await (const _ of on(stream, "readable", {
      signal,
      close: ["end", "close"],
    })) {
      if (drain()) return;
    }
    throw new Error();
  };
  await read(22);
  let offset = 0;
  if (buf[offset++] || !USER_ID.equals(buf.subarray(offset, (offset += 16)))) {
    throw new Error();
  }
  await read((offset += 1 + buf[offset]) + 4);
  if (buf[offset++] !== 1) throw new Error();
  const port = buf.readUInt16BE(offset);
  offset += 2;
  let address;
  switch (buf[offset++]) {
    case 1:
      await read(offset + 4);
      address = buf.subarray(offset, (offset += 4)).join(".");
      break;
    case 2:
      await read(offset + 1);
      await read(offset + 1 + buf[offset]);
      address = String.fromCharCode(
        ...buf.subarray(offset + 1, (offset += 1 + buf[offset])),
      );
      break;
    case 3:
      await read(offset + 16);
      address = Array.from({ length: 8 }, () =>
        ((buf[offset++] << 8) | buf[offset++]).toString(16),
      ).join(":");
      break;
    default:
      throw new Error();
  }
  buf.length > offset && stream.unshift(buf.subarray(offset));
  return { port, address };
}
