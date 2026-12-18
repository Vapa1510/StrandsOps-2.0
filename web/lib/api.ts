/**
 * Strictly read-only client for the StrandsOps 2.0 AWS API Gateway HTTP API.
 * Never fabricates telemetry and never silently falls back to simulation.
 */

import { APP_CONFIG } from "@/lib/config";

export type DataQuality = "fresh" | "stale" | "unavailable";

export interface LiveEcsStatus {
  status: "ok" | "unavailable";
  desired_count: number | null;
  running_count: number | null;
  pending_count: number | null;
  active_task_definition: string | null;
  known_good_task_definition: string | null;
  matches_known_good?: boolean | null;
  deployment_in_progress: boolean | null;
}

export interface LiveSqsStatus {
  queue_name: string;
  approximate_messages_visible: number | null;
  approximate_messages_not_visible: number | null;
  dlq_count: number | null;
}

export interface LiveMetricsStatus {
  orders_processed_5m: number | null;
  order_errors_5m: number | null;
  error_rate_pct: number | null;
  p50_latency_ms?: number | null;
  p95_latency_ms?: number | null;
  p99_latency_ms: number | null;
  latency_avg_ms?: number | null;
  latency_max_ms?: number | null;
  metric_timestamp: string | null;
  fresh: boolean;
}

export interface LiveOrdersSummary {
  pending: number;
  completed: number;
  failed: number;
  total: number;
  delayed_value_inr: number;
  completion_rate_pct: number | null;
}

export interface LiveIncidentEvent {
  step: string;
  title: string;
  details: string;
  status: string;
  timestamp: string;
  metadata?: Record<string, unknown>;
}

export interface LiveIncidentRecord {
  incident_id: string;
  title: string;
  severity: string;
  status: string;
  alarm_name: string;
  trigger_source: string;
  detected_at: string;
  resolved_at?: string;
  mttr_seconds?: number;
  affected_services?: string[];
  root_cause?: string;
  remediation_summary?: string;
  postmortem_markdown?: string;
  safety_checks?: Array<Record<string, unknown>>;
  events?: LiveIncidentEvent[];
}

export interface LiveDashboardResponse {
  source: "aws-live";
  read_only: boolean;
  timestamp: string;
  data_quality: DataQuality;
  reasons: string[];
  cluster: string;
  service: string;
  ecs: LiveEcsStatus;
  sqs: LiveSqsStatus;
  metrics: LiveMetricsStatus;
  alarm: {
    alarm_name: string;
    state: string;
    state_reason: string;
  };
  orders: LiveOrdersSummary | null;
  agent_heartbeat: {
    status?: string;
    active_incident_id?: string | null;
    timestamp?: string;
  } | null;
  latest_incident: LiveIncidentRecord | null;
  recent_incidents: LiveIncidentRecord[];
}

export type LiveFetchState =
  | { state: "ok"; data: LiveDashboardResponse }
  | { state: "stale"; data: LiveDashboardResponse }
  | { state: "unavailable"; error: string; data?: LiveDashboardResponse };

export async function fetchLiveDashboard(
  baseUrl: string = APP_CONFIG.apiBaseUrl
): Promise<LiveFetchState> {
  if (!baseUrl) {
    return {
      state: "unavailable",
      error:
        "NEXT_PUBLIC_API_BASE_URL is not configured. Live AWS telemetry is unavailable (no silent fallback to simulation).",
    };
  }

  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 8000);
  try {
    const res = await fetch(`${baseUrl}/dashboard`, {
      method: "GET",
      headers: { Accept: "application/json" },
      cache: "no-store",
      signal: controller.signal,
    });
    if (!res.ok) {
      return {
        state: "unavailable",
        error: `AWS read-only API returned HTTP ${res.status}`,
      };
    }
    const data: LiveDashboardResponse = await res.json();
    if (data.data_quality === "unavailable") {
      return {
        state: "unavailable",
        error: data.reasons?.join("; ") || "AWS telemetry unavailable",
        data,
      };
    }
    if (data.data_quality === "stale") {
      return { state: "stale", data };
    }
    return { state: "ok", data };
  } catch (err) {
    const msg = err instanceof Error ? err.message : "Network request failed";
    return {
      state: "unavailable",
      error: `Unable to reach Live AWS API (${msg})`,
    };
  } finally {
    clearTimeout(timeout);
  }
}

export async function fetchLivePostmortem(
  incidentId: string,
  baseUrl: string = APP_CONFIG.apiBaseUrl
): Promise<{ ok: boolean; markdown?: string; error?: string }> {
  if (!baseUrl) {
    return { ok: false, error: "Live AWS API URL not configured." };
  }
  try {
    const res = await fetch(`${baseUrl}/incidents/${encodeURIComponent(incidentId)}/postmortem`, {
      method: "GET",
      cache: "no-store",
    });
    if (!res.ok) {
      return { ok: false, error: `HTTP ${res.status}` };
    }
    const data = await res.json();
    return { ok: true, markdown: data.markdown_report };
  } catch (err) {
    return { ok: false, error: err instanceof Error ? err.message : "Fetch failed" };
  }
}
