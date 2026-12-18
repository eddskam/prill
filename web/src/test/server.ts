import { setupServer } from "msw/node";

/** The mock BFF. Tests add handlers with `server.use(...)`. */
export const server = setupServer();
