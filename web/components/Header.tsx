"use client";

import React, { useEffect, useState } from "react";
import { RefreshCw, Cpu, Hexagon, Cloud, FlaskConical } from "lucide-react";
import { ClusterState } from "@/lib/engine";
import { DataQuality } from "@/lib/api";
import { APP_CONFIG } from "@/lib/config";

interface HeaderProps {
  mode: "live" | "simulation";
  onModeChange: (mode: "live" | "simulation") => void;
  clusterState: ClusterState | null;
  liveStatusLabel?: string;
  dataQuality?: DataQuality | "loading";
  onReset: () => void;
  loading: boolean;
}

export function Header({
  mode,
  onModeChange,
  clusterState,
  liveStatusLabel,
  dataQuality,
  onReset,
  loading,
}: HeaderProps) {
  const [time, setTime] = useState<string>("");

  useEffect(() => {
    const updateTime = () => {
      const now = new Date();
      setTime(now.toISOString().replace("T", " ").substring(11, 19) + " UTC");
    };
    updateTime();
    const interval = setInterval(updateTime, 1000);
    return () => clearInterval(interval);
  }, []);

  const status =
    mode === "live"
      ? liveStatusLabel || "UNAVAILABLE"
      : clusterState?.status || "NORMAL";
  const isIncident = status === "INCIDENT" || status === "ALARM" || status === "UNAVAILABLE";
  const isRemediating = status === "REMEDIATING" || status === "STALE";

  return (
    <header className="sticky top-0 z-50 border-b border-brand/15 bg-[#050a14]/85 backdrop-blur-xl px-4 sm:px-6 py-2.5">
      <div className="max-w-7xl mx-auto flex items-center justify-between gap-3 flex-wrap">
        {/* Left Side: Brand Logo & Title */}
        <div className="flex items-center gap-3 shrink-0">
          <div className="relative flex h-9 w-9 items-center justify-center rounded-xl border border-brand/40 bg-brand/15 text-brand-bright shadow-neon-blue">
            <Hexagon className="w-5 h-5" strokeWidth={1.75} />
            <div className="absolute inset-0 rounded-xl bg-brand/20 blur-md -z-10" />
          </div>
          <div>
            <div className="flex items-center gap-2">
              <h1 className="font-display text-base font-bold text-white tracking-tight">
                StrandsOps
              </h1>
              <span className="text-[10px] uppercase tracking-[0.14em] px-1.5 py-0.5 rounded-md border border-brand/35 bg-brand/10 text-brand-soft font-semibold">
                2.0
              </span>
            </div>
            <p className="text-[11px] text-slate-400 hidden sm:block">
              Festive Commerce Reliability · Read-only AWS + Simulation
            </p>
          </div>
        </div>

        {/* Mode Toggle: Live AWS | Simulation */}
        <div
          className="flex items-center rounded-xl border border-brand/25 bg-[#071225]/90 p-1 text-xs"
          role="group"
          aria-label="Dashboard mode"
        >
          <button
            type="button"
            onClick={() => onModeChange("live")}
            className={`flex items-center gap-1.5 px-3 py-1 rounded-lg font-medium transition-colors ${
              mode === "live"
                ? "bg-brand/25 text-white border border-brand/45"
                : "text-slate-400 hover:text-slate-200"
            }`}
          >
            <Cloud className="w-3.5 h-3.5" />
            <span>Live AWS</span>
          </button>
          <button
            type="button"
            onClick={() => onModeChange("simulation")}
            className={`flex items-center gap-1.5 px-3 py-1 rounded-lg font-medium transition-colors ${
              mode === "simulation"
                ? "bg-amber-500/20 text-amber-200 border border-amber-500/40"
                : "text-slate-400 hover:text-slate-200"
            }`}
          >
            <FlaskConical className="w-3.5 h-3.5" />
            <span>Simulation</span>
          </button>
        </div>

        {/* Right Side: Region, Model, Status, Controls */}
        <div className="flex items-center gap-2 shrink-0 text-xs">
          <div className="hidden sm:flex items-center gap-1 px-2.5 py-1.5 rounded-lg border border-brand/20 bg-brand-muted/40 text-slate-300">
            <span className="text-slate-500">Region</span>
            <span className="text-brand-soft font-mono font-medium">{APP_CONFIG.awsRegion}</span>
          </div>

          <div className="hidden md:flex items-center gap-1.5 px-2.5 py-1.5 rounded-lg border border-purple-500/30 bg-purple-950/40 text-purple-300">
            <Cpu className="w-3.5 h-3.5 text-purple-400" />
            <span className="font-medium">{APP_CONFIG.bedrockModelLabel}</span>
          </div>

          {mode === "live" && dataQuality && (
            <span
              className={`px-2 py-1 rounded-lg border font-mono text-[10px] uppercase font-semibold ${
                dataQuality === "fresh"
                  ? "bg-emerald-950/50 border-emerald-500/40 text-emerald-300"
                  : dataQuality === "stale" || dataQuality === "loading"
                  ? "bg-amber-950/60 border-amber-500/50 text-amber-300"
                  : "bg-rose-950/60 border-rose-500/50 text-rose-300"
              }`}
            >
              {dataQuality}
            </span>
          )}

          <div
            className={`flex items-center gap-2 px-3 py-1.5 rounded-lg border font-semibold ${
              isIncident
                ? "bg-rose-950/60 border-rose-500/50 text-rose-300 shadow-neon-rose"
                : isRemediating
                ? "bg-amber-950/60 border-amber-500/50 text-amber-300 shadow-neon-amber"
                : "bg-emerald-950/50 border-emerald-500/40 text-emerald-300 shadow-neon-green"
            }`}
          >
            <span
              className={`w-2 h-2 rounded-full ${
                isIncident
                  ? "bg-rose-500 animate-ping"
                  : isRemediating
                  ? "bg-amber-500 animate-pulse"
                  : "bg-emerald-400"
              }`}
            />
            <span className="font-mono text-[11px]">{status}</span>
          </div>

          <div className="hidden xl:block text-slate-500 font-mono text-[11px] px-1">
            {time}
          </div>

          {mode === "simulation" && (
            <button
              onClick={onReset}
              disabled={loading}
              className="flex items-center gap-1.5 px-3 py-1.5 rounded-lg border border-slate-700/80 bg-slate-800/80 hover:bg-slate-700/90 text-slate-200 text-xs font-medium transition-colors disabled:opacity-50"
              title="Reset Simulation Cluster to Baseline"
            >
              <RefreshCw className={`w-3.5 h-3.5 ${loading ? "animate-spin" : ""}`} />
              <span>Reset</span>
            </button>
          )}
        </div>
      </div>
    </header>
  );
}
