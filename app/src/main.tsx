import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { App } from "./App";
import { inTauri, tauriBackend } from "./backend";
import { mockBackend } from "./mock";
import "./styles.css";

// In the app: the real engine. In a plain browser (`npm run dev`): a mock,
// so the UI can be worked on without building the app.
const backend = inTauri() ? await tauriBackend() : mockBackend();

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <App backend={backend} />
  </StrictMode>,
);
