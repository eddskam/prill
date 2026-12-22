import { FlaskConical, Loader2, Play } from "lucide-react";
import { type FormEvent, useState } from "react";
import { Link, Navigate, useNavigate, useSearchParams } from "react-router";

import { useAuthOptions, useLogin, useMe, useRegister, useTryDemo } from "@/api/queries";
import { errorMessage } from "@/components/app/States";
import { Alert, AlertDescription } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";

/** Only same-site paths: `?next=https://evil.example` must not redirect off-site. */
export function safeNext(next: string | null) {
  return next && next.startsWith("/") && !next.startsWith("//") && !next.startsWith("/\\") ? next : "/runs";
}

export function AuthPage({ mode }: { mode: "login" | "register" }) {
  const [params] = useSearchParams();
  const next = safeNext(params.get("next"));
  const navigate = useNavigate();
  const me = useMe();
  const login = useLogin();
  const register = useRegister();
  const demo = useTryDemo();
  const options = useAuthOptions();
  const mutation = mode === "login" ? login : register;
  const [email, setEmail] = useState("");
  const [password, setPassword] = useState("");

  // `me` is set just before the demo's own response is: wait for it, as it
  // says which run to land on.
  if (me.data && !demo.isPending) {
    return <Navigate to={demo.data?.run_id ? `/runs/${demo.data.run_id}` : next} replace />;
  }
  if (mode === "register" && options.data?.signup === false) {
    return <Navigate to={`/login${params.size ? `?${params}` : ""}`} replace />;
  }

  const submit = (e: FormEvent) => {
    e.preventDefault();
    mutation.mutate({ email, password }, { onSuccess: () => navigate(next, { replace: true }) });
  };
  const other = mode === "login" ? "/register" : "/login";

  return (
    <div className="bg-muted/40 flex min-h-screen items-center justify-center p-4">
      <Card className="w-full max-w-sm">
        <CardHeader>
          <div className="mb-2 flex items-center gap-2 font-semibold">
            <FlaskConical className="text-primary size-5" /> Prill
          </div>
          <h1 className="text-xl leading-none font-semibold">
            {mode === "login" ? "Sign in" : "Create an account"}
          </h1>
          <CardDescription>
            {mode === "login" ? "Evaluate LLMs on your own datasets." : "It takes a few seconds."}
          </CardDescription>
        </CardHeader>
        <CardContent>
          {options.data?.guest && (
            <div className="mb-6 grid gap-2 border-b pb-6">
              <Button onClick={() => demo.mutate({})} disabled={demo.isPending || mutation.isPending}>
                {demo.isPending ? <Loader2 className="animate-spin" /> : <Play />}
                Try the demo
              </Button>
              <p className="text-muted-foreground text-xs">
                No account needed. You get your own space with a sample evaluation running, deleted after 24
                hours.
              </p>
              {demo.isError && (
                <Alert variant="destructive">
                  <AlertDescription>{errorMessage(demo.error)}</AlertDescription>
                </Alert>
              )}
            </div>
          )}
          <form onSubmit={submit} className="grid grid-cols-1 gap-4">
            <div className="grid gap-2">
              <Label htmlFor="email">Email</Label>
              <Input
                id="email"
                type="email"
                autoComplete="email"
                required
                value={email}
                onChange={(e) => setEmail(e.target.value)}
              />
            </div>
            <div className="grid gap-2">
              <Label htmlFor="password">Password</Label>
              <Input
                id="password"
                type="password"
                autoComplete={mode === "login" ? "current-password" : "new-password"}
                required
                minLength={mode === "register" ? 8 : undefined}
                value={password}
                onChange={(e) => setPassword(e.target.value)}
              />
              {mode === "register" && <p className="text-muted-foreground text-xs">At least 8 characters.</p>}
            </div>
            {mutation.isError && (
              <Alert variant="destructive">
                <AlertDescription>{errorMessage(mutation.error)}</AlertDescription>
              </Alert>
            )}
            <Button
              type="submit"
              variant={options.data?.guest ? "outline" : "default"}
              disabled={mutation.isPending || demo.isPending}
            >
              {mutation.isPending && <Loader2 className="animate-spin" />}
              {mode === "login" ? "Sign in" : "Create account"}
            </Button>
            {options.data?.signup && (
              <p className="text-muted-foreground text-center text-sm">
                {mode === "login" ? "New here? " : "Already have an account? "}
                <Link
                  to={`${other}${params.size ? `?${params}` : ""}`}
                  className="text-primary underline-offset-4 hover:underline"
                >
                  {mode === "login" ? "Create an account" : "Sign in"}
                </Link>
              </p>
            )}
          </form>
        </CardContent>
      </Card>
    </div>
  );
}
