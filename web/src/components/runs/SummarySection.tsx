import {
  Bar,
  BarChart,
  CartesianGrid,
  LabelList,
  Legend,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";

import type { ModelSummary, RunSummary } from "@/api/types";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import {
  Table,
  TableBody,
  TableCell,
  TableFooter,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { errorKindLabel, formatInt, formatMs, formatPercent, formatUsd, niceTicks } from "@/lib/format";

const axis = { fontSize: 12, fill: "var(--muted-foreground)" };

function ChartTooltip({
  active,
  payload,
  label,
  format,
}: {
  active?: boolean;
  payload?: { name?: string; value?: number; color?: string }[];
  label?: string;
  format: (v: number) => string;
}) {
  if (!active || !payload?.length) return null;
  return (
    <div className="bg-popover text-popover-foreground rounded-md border px-3 py-2 text-xs shadow-md">
      <div className="mb-1 font-medium">{label}</div>
      {payload.map((p) => (
        <div key={p.name} className="flex items-center gap-2">
          <span className="size-2 rounded-sm" style={{ background: p.color }} />
          <span className="text-muted-foreground">{p.name}</span>
          <span className="ml-auto tabular-nums">{p.value === undefined ? "—" : format(p.value)}</span>
        </div>
      ))}
    </div>
  );
}

const height = (n: number) => 40 + n * 44;

/** Pass rate per model: one hue, ranked, values printed at the bar ends. */
function PassRateChart({ models }: { models: ModelSummary[] }) {
  const data = models
    .filter((m) => m.pass_rate !== null)
    .map((m) => ({ name: m.display_name, passRate: m.pass_rate ?? 0 }))
    .sort((a, b) => b.passRate - a.passRate);
  if (!data.length) return <p className="text-muted-foreground text-sm">Nothing scored yet.</p>;
  return (
    <ResponsiveContainer width="100%" height={height(data.length)}>
      <BarChart data={data} layout="vertical" margin={{ left: 8, right: 48 }} barCategoryGap={8}>
        <CartesianGrid horizontal={false} stroke="var(--border)" />
        <XAxis
          type="number"
          domain={[0, 1]}
          tickFormatter={(v: number) => formatPercent(v, 0)}
          tick={axis}
          axisLine={false}
          tickLine={false}
        />
        <YAxis type="category" dataKey="name" width={120} tick={axis} axisLine={false} tickLine={false} />
        <Tooltip
          cursor={{ fill: "var(--muted)" }}
          content={<ChartTooltip format={(v) => formatPercent(v)} />}
        />
        <Bar
          dataKey="passRate"
          name="Pass rate"
          fill="var(--series-1)"
          radius={[0, 4, 4, 0]}
          barSize={14}
          isAnimationActive={false}
        >
          <LabelList
            dataKey="passRate"
            position="right"
            formatter={(v) => formatPercent(Number(v))}
            style={{ ...axis, fill: "var(--foreground)" }}
          />
        </Bar>
      </BarChart>
    </ResponsiveContainer>
  );
}

/** p50 and p95 latency per model: two series of the same unit on one axis. */
function LatencyChart({ models }: { models: ModelSummary[] }) {
  const data = models
    .filter((m) => m.latency_p50_ms !== null)
    .map((m) => ({ name: m.display_name, p50: m.latency_p50_ms, p95: m.latency_p95_ms }));
  if (!data.length) return <p className="text-muted-foreground text-sm">No latencies yet.</p>;
  const ticks = niceTicks(Math.max(...data.map((d) => d.p95 ?? d.p50 ?? 0)));
  return (
    <ResponsiveContainer width="100%" height={height(data.length) + 24}>
      <BarChart data={data} layout="vertical" margin={{ left: 8, right: 56 }} barGap={2} barCategoryGap={10}>
        <CartesianGrid horizontal={false} stroke="var(--border)" />
        <XAxis
          type="number"
          domain={[0, ticks.at(-1) ?? 0]}
          ticks={ticks}
          tickFormatter={(v: number) => formatMs(v)}
          tick={axis}
          axisLine={false}
          tickLine={false}
        />
        <YAxis type="category" dataKey="name" width={120} tick={axis} axisLine={false} tickLine={false} />
        <Tooltip cursor={{ fill: "var(--muted)" }} content={<ChartTooltip format={(v) => formatMs(v)} />} />
        <Legend
          verticalAlign="top"
          align="right"
          iconType="circle"
          iconSize={8}
          wrapperStyle={{ fontSize: 12, paddingBottom: 8 }}
        />
        {(["p50", "p95"] as const).map((k, i) => (
          <Bar
            key={k}
            dataKey={k}
            name={k}
            fill={`var(--series-${i + 1})`}
            radius={[0, 4, 4, 0]}
            barSize={10}
            isAnimationActive={false}
          >
            <LabelList
              dataKey={k}
              position="right"
              formatter={(v) => formatMs(Number(v))}
              style={{ ...axis, fontSize: 11 }}
            />
          </Bar>
        ))}
      </BarChart>
    </ResponsiveContainer>
  );
}

export function SummarySection({ summary }: { summary: RunSummary }) {
  const models = summary.models;
  if (!models.length) return null;
  return (
    <div className="grid grid-cols-1 gap-4">
      <Card>
        <CardHeader>
          <CardTitle className="text-base">By model</CardTitle>
          <CardDescription>
            Pass rate is passed ÷ scored; errors (no answer) are counted separately. Latency is over scored
            tasks.
          </CardDescription>
        </CardHeader>
        <CardContent>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Model</TableHead>
                <TableHead className="text-right">Pass rate</TableHead>
                <TableHead className="text-right">Mean score</TableHead>
                <TableHead className="text-right">Passed / failed / errors</TableHead>
                <TableHead className="text-right">p50</TableHead>
                <TableHead className="text-right">p95</TableHead>
                <TableHead className="text-right">Tokens in / out</TableHead>
                <TableHead className="text-right">Cost</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {models.map((m) => (
                <TableRow key={m.provider_model_id}>
                  <TableCell>
                    <div className="font-medium">{m.display_name}</div>
                    {m.errors.length > 0 && (
                      <div className="text-muted-foreground text-xs">
                        {m.errors.map((e) => `${e.count} ${errorKindLabel(e.kind)}`).join(", ")}
                      </div>
                    )}
                  </TableCell>
                  <TableCell className="text-right font-medium tabular-nums">
                    {formatPercent(m.pass_rate)}
                  </TableCell>
                  <TableCell className="text-right tabular-nums">
                    {m.mean_score === null ? "—" : m.mean_score.toFixed(3)}
                  </TableCell>
                  <TableCell className="text-right tabular-nums">
                    {formatInt(m.counts.passed)} / {formatInt(m.counts.failed)} /{" "}
                    {formatInt(m.counts.errored)}
                  </TableCell>
                  <TableCell className="text-right tabular-nums">{formatMs(m.latency_p50_ms)}</TableCell>
                  <TableCell className="text-right tabular-nums">{formatMs(m.latency_p95_ms)}</TableCell>
                  <TableCell className="text-muted-foreground text-right tabular-nums">
                    {formatInt(m.input_tokens)} / {formatInt(m.output_tokens)}
                  </TableCell>
                  <TableCell className="text-right tabular-nums">
                    {formatUsd(m.cost_micros)}
                    {summary.judge && (
                      <div className="text-muted-foreground text-xs">
                        + {formatUsd(m.judge_cost_micros)} judging
                      </div>
                    )}
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
            <TableFooter>
              {summary.judge && (
                <TableRow>
                  <TableCell colSpan={7} className="font-normal">
                    Judge: {summary.judge.display_name}
                  </TableCell>
                  <TableCell className="text-right font-normal tabular-nums" data-testid="judge-cost">
                    {formatUsd(summary.judge.cost_micros)}
                  </TableCell>
                </TableRow>
              )}
              <TableRow>
                <TableCell colSpan={7}>Total cost</TableCell>
                <TableCell className="text-right tabular-nums" data-testid="total-cost">
                  {formatUsd(summary.cost_micros)}
                </TableCell>
              </TableRow>
            </TableFooter>
          </Table>
        </CardContent>
      </Card>
      <div className="grid grid-cols-1 gap-4 md:grid-cols-2">
        <Card>
          <CardHeader>
            <CardTitle className="text-base">Pass rate</CardTitle>
          </CardHeader>
          <CardContent>
            <PassRateChart models={models} />
          </CardContent>
        </Card>
        <Card>
          <CardHeader>
            <CardTitle className="text-base">Latency</CardTitle>
          </CardHeader>
          <CardContent>
            <LatencyChart models={models} />
          </CardContent>
        </Card>
      </div>
    </div>
  );
}
