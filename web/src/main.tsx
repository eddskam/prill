import "./index.css";

import { StrictMode } from "react";
import { createRoot } from "react-dom/client";

import { App } from "./App";
import { desktop } from "./lib/desktop";
import { applyTheme, savedTheme } from "./lib/theme";

applyTheme(savedTheme());

// The desktop app reads its saved token from the keychain first; in a
// browser this resolves at once.
void desktop.init().finally(() =>
  createRoot(document.getElementById("root")!).render(
    <StrictMode>
      <App />
    </StrictMode>,
  ),
);
