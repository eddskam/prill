import { ArrowLeftRight, FlaskConical, LogOut, Monitor, Moon, Sun } from "lucide-react";
import { useState } from "react";
import { NavLink, Outlet, useNavigate } from "react-router";

import { useLogout, useMe } from "@/api/queries";
import { Button } from "@/components/ui/button";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuRadioGroup,
  DropdownMenuRadioItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { desktop, isDesktop } from "@/lib/desktop";
import { formatDate } from "@/lib/format";
import { applyTheme, savedTheme, type Theme } from "@/lib/theme";
import { cn } from "@/lib/utils";

const nav = [
  { to: "/runs", label: "Runs" },
  { to: "/evals", label: "Evals" },
  { to: "/datasets", label: "Datasets" },
];

export function AppShell() {
  const { data: me } = useMe();
  const logout = useLogout();
  const navigate = useNavigate();
  const [theme, setTheme] = useState<Theme>(savedTheme);
  const guestUntil = me?.expires_at;
  const links = me?.role === "admin" ? [...nav, { to: "/models", label: "Models" }] : nav;

  return (
    <div className="min-h-screen">
      <header className="bg-background/90 sticky top-0 z-40 border-b backdrop-blur">
        <div className="mx-auto flex h-14 max-w-6xl items-center gap-2 px-4 sm:gap-6">
          <NavLink to="/runs" className="flex items-center gap-2 font-semibold">
            <FlaskConical className="text-primary size-5" />
            Prill
          </NavLink>
          <nav className="flex items-center gap-1 text-sm" aria-label="Main">
            {links.map((l) => (
              <NavLink
                key={l.to}
                to={l.to}
                className={({ isActive }) =>
                  cn(
                    "text-muted-foreground hover:text-foreground rounded-md px-2 py-1.5 transition-colors sm:px-3",
                    isActive && "bg-accent text-foreground font-medium",
                  )
                }
              >
                {l.label}
              </NavLink>
            ))}
          </nav>
          <div className="ml-auto">
            <DropdownMenu>
              <DropdownMenuTrigger asChild>
                <Button variant="ghost" size="sm" className="max-w-56 truncate">
                  {guestUntil ? "Guest" : me?.email}
                </Button>
              </DropdownMenuTrigger>
              <DropdownMenuContent align="end" className="w-52">
                <DropdownMenuLabel className="text-muted-foreground text-xs font-normal">
                  {guestUntil
                    ? "Once you leave, you can't return to this space."
                    : `Signed in as ${me?.role}`}
                </DropdownMenuLabel>
                <DropdownMenuSeparator />
                <DropdownMenuLabel className="text-xs">Theme</DropdownMenuLabel>
                <DropdownMenuRadioGroup
                  value={theme}
                  onValueChange={(v) => {
                    setTheme(v as Theme);
                    applyTheme(v as Theme);
                  }}
                >
                  <DropdownMenuRadioItem value="system">
                    <Monitor /> System
                  </DropdownMenuRadioItem>
                  <DropdownMenuRadioItem value="light">
                    <Sun /> Light
                  </DropdownMenuRadioItem>
                  <DropdownMenuRadioItem value="dark">
                    <Moon /> Dark
                  </DropdownMenuRadioItem>
                </DropdownMenuRadioGroup>
                <DropdownMenuSeparator />
                {isDesktop && (
                  <DropdownMenuLabel className="text-muted-foreground truncate text-xs font-normal">
                    {desktop.server()}
                  </DropdownMenuLabel>
                )}
                {isDesktop && (
                  <DropdownMenuItem
                    onSelect={() =>
                      void desktop.disconnect().then(() => {
                        // Back to the server picker, with nothing cached.
                        window.location.assign("/");
                      })
                    }
                  >
                    <ArrowLeftRight /> Switch server
                  </DropdownMenuItem>
                )}
                <DropdownMenuItem
                  onSelect={() => logout.mutate(undefined, { onSettled: () => navigate("/login") })}
                >
                  <LogOut /> {guestUntil ? "Leave the demo" : "Sign out"}
                </DropdownMenuItem>
              </DropdownMenuContent>
            </DropdownMenu>
          </div>
        </div>
      </header>
      {guestUntil && (
        <p className="bg-muted/60 text-muted-foreground border-b px-4 py-2 text-center text-sm">
          You're trying Prill as a guest. The models are simulated, and everything here is deleted after{" "}
          {formatDate(guestUntil)}.
        </p>
      )}
      <main className="mx-auto max-w-6xl px-4 py-8">
        <Outlet />
      </main>
    </div>
  );
}
