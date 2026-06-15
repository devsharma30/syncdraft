import { useMemo } from "react";
import { Editor } from "./components/Editor.js";

export function App() {
  // Doc ID from URL hash (so two tabs at #demo share a document).
  const docID = useMemo(() => window.location.hash.replace(/^#/, "") || "demo", []);
  const siteID = useMemo(() => crypto.randomUUID(), []);
  // Vite dev-server proxies /ws to ws://localhost:8080.
  const wsURL = `${window.location.protocol === "https:" ? "wss" : "ws"}://${window.location.host}/ws`;

  return (
    <div style={{ position: "fixed", inset: 0 }}>
      <Editor docID={docID} wsURL={wsURL} siteID={siteID} />
    </div>
  );
}
