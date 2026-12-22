import { FlaskConical, Loader2, Monitor } from "lucide-react";
import { type FormEvent, useState } from "react";

import { Alert, AlertDescription } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { ConnectError, desktop, normalizeServer } from "@/lib/desktop";

const LOCAL = "http://localhost:8000";

/** The desktop app's first screen: which Prill server to use. */
export function ConnectPage({ onConnected }: { onConnected: () => void }) {
  const [address, setAddress] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  const connect = async (input: string) => {
    const url = normalizeServer(input);
    if (!url) {
      setError("Enter a web address, such as https://prill.example.com.");
      return;
    }
    setBusy(true);
    setError(null);
    try {
      await desktop.connect(url);
      onConnected();
    } catch (e) {
      setError(e instanceof ConnectError ? e.message : `Couldn't connect to ${url}.`);
    } finally {
      setBusy(false);
    }
  };
  const submit = (e: FormEvent) => {
    e.preventDefault();
    void connect(address);
  };

  return (
    <div className="bg-muted/40 flex min-h-screen items-center justify-center p-4">
      <Card className="w-full max-w-md">
        <CardHeader>
          <div className="mb-2 flex items-center gap-2 font-semibold">
            <FlaskConical className="text-primary size-5" /> Prill
          </div>
          <h1 className="text-xl leading-none font-semibold">Connect to a server</h1>
          <CardDescription>
            Your datasets, evals and runs live on a Prill server: a hosted one, or one you run yourself.
          </CardDescription>
        </CardHeader>
        <CardContent>
          <form onSubmit={submit} className="grid grid-cols-1 gap-4">
            <div className="grid gap-2">
              <Label htmlFor="server">Server address</Label>
              <Input
                id="server"
                placeholder="https://prill.example.com"
                autoComplete="url"
                autoFocus
                required
                value={address}
                onChange={(e) => setAddress(e.target.value)}
              />
            </div>
            {error && (
              <Alert variant="destructive">
                <AlertDescription>{error}</AlertDescription>
              </Alert>
            )}
            <Button type="submit" disabled={busy}>
              {busy && <Loader2 className="animate-spin" />} Connect
            </Button>
            <Button type="button" variant="outline" disabled={busy} onClick={() => void connect(LOCAL)}>
              <Monitor /> This computer ({LOCAL.replace("http://", "")})
            </Button>
          </form>
        </CardContent>
      </Card>
    </div>
  );
}
