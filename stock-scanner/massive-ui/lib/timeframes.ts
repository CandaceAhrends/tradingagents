/** The live chart's timeframes: Massive multiplier / timespan, bar length, and how many calendar days to seed from. */
export const CHART_TFS = {
  "1m": { mult: 1, span: "minute", ms: 60_000, lookbackDays: 7 },
  "5m": { mult: 5, span: "minute", ms: 300_000, lookbackDays: 14 },
  "15m": { mult: 15, span: "minute", ms: 900_000, lookbackDays: 30 },
  "30m": { mult: 30, span: "minute", ms: 1_800_000, lookbackDays: 60 },
  "1h": { mult: 1, span: "hour", ms: 3_600_000, lookbackDays: 120 },
} as const;
export type ChartTf = keyof typeof CHART_TFS;
export const TF_ORDER: ChartTf[] = ["1m", "5m", "15m", "30m", "1h"];
export const isChartTf = (tf: string): tf is ChartTf => tf in CHART_TFS;
