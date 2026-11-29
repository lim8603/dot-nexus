import { render } from "preact";
import { App } from "./App";
import "./styles/app.css";

const root = document.getElementById("app");
if (root) {
  render(<App />, root);
}

if ("serviceWorker" in navigator) {
  window.addEventListener("load", () => {
    navigator.serviceWorker.register("/sw.js").catch(() => {
      // Non-fatal in non-secure contexts or restricted browsers.
    });
  });
}
