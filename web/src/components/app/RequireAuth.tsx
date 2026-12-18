import { useQueryClient } from "@tanstack/react-query";
import { type ReactNode, useEffect } from "react";
import { Navigate, useLocation } from "react-router";

import { onUnauthenticated } from "@/api/client";
import { keys, useMe } from "@/api/queries";

import { ErrorState, PageLoading } from "./States";

/** Renders its children only with a session; otherwise sends you to sign in, and back afterwards. */
export function RequireAuth({ children }: { children: ReactNode }) {
  const me = useMe();
  const location = useLocation();
  const qc = useQueryClient();

  // Any request answered 401 means the session expired: forget the user.
  useEffect(() => onUnauthenticated(() => qc.setQueryData(keys.me, null)), [qc]);

  if (me.isPending) return <PageLoading />;
  if (me.isError) return <ErrorState error={me.error} retry={() => me.refetch()} />;
  if (!me.data) {
    const next = location.pathname + location.search;
    return <Navigate to={`/login${next === "/" ? "" : `?next=${encodeURIComponent(next)}`}`} replace />;
  }
  return children;
}

export function RequireAdmin({ children }: { children: ReactNode }) {
  const { data: me } = useMe();
  if (me?.role !== "admin") return <Navigate to="/runs" replace />;
  return children;
}
