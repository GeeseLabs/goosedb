import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import "./index.css";
import { App } from "./App";
import { ProfilePlayer } from "./components/ProfilePlayer";

const capture = document.getElementById("goose-profile");
const standalonePlayer = (() => {
  try {
    const q = new URLSearchParams(window.location.search);
    return q.get("mode") === "player" || window.location.hash === "#standalone-profile";
  } catch {
    return false;
  }
})();

if (capture || standalonePlayer) {
  document.title = "GooseDB query profile";
}

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    {capture || standalonePlayer ? (
      <ProfilePlayer initialRawText={capture?.textContent ?? null} standalone />
    ) : (
      <App />
    )}
  </StrictMode>,
);
