import { createContext, useContext } from "react";
import type { Identity } from "./types";

export interface Session {
  identity: Identity;
  signOut: () => void;
}

export const SessionContext = createContext<Session | null>(null);

export function useSession(): Session {
  const s = useContext(SessionContext);
  if (!s) throw new Error("useSession outside SessionContext");
  return s;
}
