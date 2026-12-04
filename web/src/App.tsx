import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { useMemo, useState } from "react";
import { Link, Route, Routes } from "react-router-dom";
import { loadIdentity, saveIdentity } from "./api";
import { CasePage } from "./pages/CasePage";
import { LikertPage } from "./pages/LikertPage";
import { QueuePage } from "./pages/QueuePage";
import { StartScreen } from "./pages/StartScreen";
import { SessionContext } from "./session";
import type { Identity } from "./types";

const queryClient = new QueryClient({
  defaultOptions: {
    queries: { refetchOnWindowFocus: false, retry: false, staleTime: 15_000 },
  },
});

export function App() {
  const [identity, setIdentity] = useState<Identity | null>(() => loadIdentity());

  const session = useMemo(
    () =>
      identity
        ? {
            identity,
            signOut: () => {
              saveIdentity(null);
              queryClient.clear();
              setIdentity(null);
            },
          }
        : null,
    [identity],
  );

  if (!session) {
    return (
      <Shell>
        <StartScreen
          onStart={(id) => {
            saveIdentity(id);
            queryClient.clear();
            setIdentity(id);
          }}
        />
      </Shell>
    );
  }

  return (
    <QueryClientProvider client={queryClient}>
      <SessionContext.Provider value={session}>
        <Shell
          bar={
            <>
              <Link to="/" className="brand">
                AML case review
              </Link>
              <span className="grow" />
              <span className="who">
                {session.identity.reviewer} · bank {session.identity.bank}
              </span>
              <button type="button" className="link" onClick={session.signOut}>
                switch
              </button>
            </>
          }
        >
          <Routes>
            <Route path="/" element={<QueuePage />} />
            <Route path="/cases/:id" element={<CasePage />} />
            <Route path="/done" element={<LikertPage />} />
            <Route path="*" element={<p className="notice">Page not found. <Link to="/">Queue</Link></p>} />
          </Routes>
        </Shell>
      </SessionContext.Provider>
    </QueryClientProvider>
  );
}

function Shell({ bar, children }: { bar?: React.ReactNode; children: React.ReactNode }) {
  return (
    <div className="shell">
      <header className="topbar">{bar ?? <span className="brand">AML case review</span>}</header>
      <main>{children}</main>
      <footer className="footnote">
        No authentication: the reviewer name is only a label, not a login.
      </footer>
    </div>
  );
}
