import { count } from "@/lib/formatting";

export type MetricCard = {
  label: string;
  value: number;
  unit?: string;
  baselinePercent?: number;
};

export function SectionCards({ cards }: { cards: MetricCard[] }) {
  return (
    <dl
      className={`grid rounded-xl border bg-card gap-y-4 py-4 ${cards.length === 3 ? "sm:grid-cols-3" : "grid-cols-2 @2xl/main:grid-cols-4"}`}
    >
      {cards.map(({ label, value, unit, baselinePercent }) => (
        <div key={label} className="min-w-0 px-4 lg:px-6">
          <dt className="text-sm text-muted-foreground">{label}</dt>
          <dd className="mt-1 text-2xl font-semibold tracking-tight tabular-nums">
            {count(value)}
          </dd>
          {unit && <dd className="text-xs text-muted-foreground">{unit}</dd>}
          {baselinePercent !== undefined && (
            <dd className="mt-3">
              <div className="h-2 overflow-hidden rounded-full bg-muted">
                <div
                  className="h-full rounded-full bg-chart-1"
                  style={{ width: baselinePercent + "%" }}
                />
              </div>
              <span className="text-xs font-medium text-primary">
                {baselinePercent.toFixed(1)}% of full storage
              </span>
            </dd>
          )}
        </div>
      ))}
    </dl>
  );
}
