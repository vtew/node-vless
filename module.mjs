// @ts-check
import { appRoot } from "@prisma/composer";
import { variable } from "@prisma/composer-prisma-cloud";
import dreamyRustBuffaloService from "./service.mjs";

export default appRoot("dreamy-rust-buffalo", ({ provision }) => {
  const uuid = provision(
    variable.secret({ name: "UUID" }),
  ); // Authenticates proxy clients on the WebSocket.
  const token = provision(
    variable.secret({ name: "TOKEN" }),
  ); // Runs the cloudflared tunnel that publishes the proxy.
  provision(dreamyRustBuffaloService, {
    id: "dreamyrustbuffalo",
    input: { uuid, token },
  });
});
