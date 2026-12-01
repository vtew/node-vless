// @ts-check
import node from "@prisma/composer/node";
import { compute } from "@prisma/composer-prisma-cloud";
import { secretString } from "@prisma/composer/arktype";
import { type } from "arktype";

export default compute({
  name: "dreamy-rust-buffalo",
  deps: {},
  build: node({
    module: import.meta.url,
    entry: "index.js",
    dependencies: "external",
  }),
  input: type({
    uuid: secretString(),
    "token?": secretString(),
  }),
});
