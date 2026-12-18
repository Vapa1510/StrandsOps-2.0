"use client";

import React from "react";
import { Shield, Activity, Gauge, AlertTriangle, ArrowRight, Lock } from "lucide-react";
import { ClusterState, SLA_MAX_ERROR_RATE, SLA_MAX_P99_MS } from "@/lib/engine";
import { LiveDashboardResponse } from "@/lib/api";

interface HeroStripProps {
  mode: "live" | "simulation";
  clusterState: ClusterState | null;
  liveData: LiveDashboardResponse | null;
  liveError: string | null;
  onRunTriage: () => void;
  onScrollToChaos: () => void;
  loading: boolean;
}

export function HeroStrip({
  mode,
  clusterState,
  liveData,
  liveError,
  onRunTriage,
  onScrollToChaos,
  loading,
}: HeroStripProps) {
  let peakErrorDisplay = "0.0%";
  let maxP99Display = "0 ms";
  let statusValue = "NORMAL";
  let statusLabel = "Cluster within SLA";
  let errorTone: "ok" | "warn" | "danger" = "ok";
  let p99Tone: "ok" | "warn" | "danger" = "ok";
  let statusTone: "ok" | "warn" | "danger" = "ok";

  if (mode === "live") {
    if (!liveData || liveData.data_quality === "unavailable") {
      peakErrorDisplay = "—";
      maxP99Display = "—";
      statusValue = "UNAVAILABLE";
      statusLabel = liveError || "Live AWS API disconnected";
      errorTone = "warn";
      p99Tone = "warn";
      statusTone = "danger";
    } else {
      const err = liveData.metrics.error_rate_pct;
      const p99 = liveData.metrics.p99_latency_ms;
      peakErrorDisplay = err !== null ? `${err.toFixed(1)}%` : "Unavailable";
      maxP99Display = p99 !== null ? `${p99.toFixed(0)} ms` : "Unavailable";
      statusValue = liveData.alarm.state || liveData.data_quality.toUpperCase();
      statusLabel =
        liveData.alarm.state === "ALARM"
          ? "CloudWatch Alarm active"
          : liveData.data_quality === "fresh"
          ? "Live AWS telemetry fresh"
          : `Data quality: ${liveData.data_quality}`;

      errorTone = err === null ? "warn" : err > SLA_MAX_ERROR_RATE * 100 ? "danger" : "ok";
      p99Tone = p99 === null ? "warn" : p99 > SLA_MAX_P99_MS ? "danger" : "ok";
      statusTone =
        liveData.alarm.state === "ALARM"
          ? "danger"
          : liveData.data_quality !== "fresh"
          ? "warn"
          : "ok";
    }
  } else {
    const services = clusterState ? Object.values(clusterState.services) : [];
    const peakError = services.length
      ? Math.max(...services.map((s) => s.error_rate * 100))
      : 0;
    const maxP99 = services.length ? Math.max(...services.map((s) => s.p99_ms)) : 0;
    const status = clusterState?.status ?? "NORMAL";
    const slaOk =
      peakError <= SLA_MAX_ERROR_RATE * 100 && maxP99 <= SLA_MAX_P99_MS && status === "NORMAL";

    peakErrorDisplay = `${peakError.toFixed(1)}%`;
    maxP99Display = `${maxP99.toFixed(0)} ms`;
    statusValue = status;
    statusLabel = slaOk ? "Cluster within SLA" : "Attention required";
    errorTone = peakError > SLA_MAX_ERROR_RATE * 100 ? "danger" : "ok";
    p99Tone = maxP99 > SLA_MAX_P99_MS ? "danger" : "ok";
    statusTone = status === "INCIDENT" ? "danger" : status === "REMEDIATING" ? "warn" : "ok";
  }

  return (
    <section className="cloudrix-spotlight text-center pt-6 pb-2 sm:pt-10">
      <div className="flex flex-wrap items-center justify-center gap-2 mb-5 animate-fade-up">
        <span className="glass-chip">
          <Shield className="w-3.5 h-3.5 text-brand-bright" />
          Allowlisted &amp; policy-gated remediation
        </span>
        <span className="glass-chip">
          <Activity className="w-3.5 h-3.5 text-brand-bright" />
          Soak + canary verified recovery
        </span>
        <span className="glass-chip text-slate-300">
          {mode === "live" ? "Live AWS (Read-Only UI)" : "Interactive Simulator"}
        </span>
      </div>

      <h1 className="font-display text-3xl sm:text-4xl md:text-5xl font-bold tracking-tight text-white max-w-3xl mx-auto leading-[1.15] animate-fade-up">
        Autonomous SRE for{" "}
        <span className="bg-gradient-to-r from-brand-bright to-cyan-300 bg-clip-text text-transparent">
          festive commerce
        </span>
      </h1>

      <p className="mt-4 max-w-xl mx-auto text-sm sm:text-base text-slate-400 leading-relaxed animate-fade-up">
        {mode === "live"
          ? "EventBridge-triggered Bedrock agent running on ECS Fargate, reading live CloudWatch, SQS, and DynamoDB order health."
          : "Stage a simulated outage, check blast radius, apply a bounded fix, and verify recovery."}
      </p>

      {mode === "simulation" ? (
        <div className="mt-7 flex flex-wrap items-center justify-center gap-3 animate-fade-up">
          <button type="button" onClick={onScrollToChaos} className="btn-ghost">
            Stage an outage
          </button>
          <button
            type="button"
            onClick={onRunTriage}
            disabled={loading}
            className="btn-brand"
          >
            Run triage
            <ArrowRight className="w-4 h-4" />
          </button>
        </div>
      ) : (
        <div className="mt-6 flex justify-center">
          <span className="inline-flex items-center gap-2 px-3.5 py-1.5 rounded-xl border border-brand/25 bg-[#071225]/80 text-xs text-slate-300">
            <Lock className="w-3.5 h-3.5 text-brand-bright" />
            Public dashboard is strictly read-only · Chaos &amp; resets are operator CLI-controlled
          </span>
        </div>
      )}

      <div className="mt-10 grid grid-cols-1 sm:grid-cols-3 gap-3.5 max-w-3xl mx-auto animate-fade-up">
        <StatCard
          icon={<AlertTriangle className="w-4 h-4" />}
          value={peakErrorDisplay}
          label={mode === "live" ? "Error rate (latest 60s)" : "Peak error rate"}
          tone={errorTone}
        />
        <StatCard
          icon={<Gauge className="w-4 h-4" />}
          value={maxP99Display}
          label="P99 processing latency"
          tone={p99Tone}
        />
        <StatCard
          icon={<Activity className="w-4 h-4" />}
          value={statusValue}
          label={statusLabel}
          tone={statusTone}
        />
      </div>
    </section>
  );
}

function StatCard({
  icon,
  value,
  label,
  tone,
}: {
  icon: React.ReactNode;
  value: string;
  label: string;
  tone: "ok" | "warn" | "danger";
}) {
  const toneClass =
    tone === "danger"
      ? "text-rose-300"
      : tone === "warn"
      ? "text-amber-300"
      : "text-emerald-300";

  return (
    <div className="glass-panel-strong relative overflow-hidden px-5 py-4 text-left">
      <div className="absolute inset-x-0 bottom-0 h-16 bg-gradient-to-t from-brand/20 to-transparent pointer-events-none animate-glow-pulse" />
      <div className="relative flex items-start gap-3">
        <div className="mt-0.5 flex h-8 w-8 items-center justify-center rounded-lg border border-brand/30 bg-brand/10 text-brand-bright">
          {icon}
        </div>
        <div>
          <div className={`font-display text-2xl font-bold tracking-tight ${toneClass}`}>
            {value}
          </div>
          <div className="text-xs text-slate-400 mt-0.5">{label}</div>
        </div>
      </div>
    </div>
  );
}
