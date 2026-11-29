import { useEffect } from "preact/hooks";
import { LoginScreen } from "./components/LoginScreen";
import { Workspace } from "./components/Workspace";
import { authReady, bootstrapApp, me } from "./state/store";

export function App() {
  useEffect(() => {
    void bootstrapApp();
  }, []);

  if (!authReady.value) {
    return (
      <div class="login-shell">
        <div class="loading-pill">Connecting to dot-nexus hub...</div>
      </div>
    );
  }

  return me.value ? <Workspace /> : <LoginScreen />;
}
