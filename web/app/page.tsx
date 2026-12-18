"use client";

import React, { useEffect, useState, useCallback, useRef } from "react";
import { AlertTriangle } from "lucide-react";
import { Header } from "@/components/Header";
import { HeroStrip } from "@/components/HeroStrip";
import { BusinessImpactPanel } from "@/components/BusinessImpactPanel";
import { TopologyMap } from "@/components/TopologyMap";
import { ChaosDeck } from "@/components/ChaosDeck";
import { AgentConsole } from "@/components/AgentConsole";
import { TelemetryTable } from "@/components/TelemetryTable";
import { ActionDrawer } from "@/components/ActionDrawer";
import { PostmortemModal } from "@/components/PostmortemModal";
import { ClusterState, AgentStep } from "@/lib/engine";
import {
  fetchLiveDashboard,
  fetchLivePostmortem,
  LiveDashboardResponse,
  DataQuality,
} from "@/lib/api";
import { APP_CONFIG } from "@/lib/config";

export default function Home() {
  const [mode, setMode] = useState<"live" | "simulation">(
    APP_CONFIG.apiBaseUrl ? "live" : "simulation"
  );
  const [clusterState, setClusterState] = useState<ClusterState | null>(null);
  const [liveData, setLiveData] = useState<LiveDashboardResponse | null>(null);
  const [liveQuality, setLiveQuality] = useState<DataQuality | "loading">("loading");
  const [liveError, setLiveError] = useState<string | null>(null);

  const [agentSteps, setAgentSteps] = useState<AgentStep[]>([]);
  const [remediationSummary, setRemediationSummary] = useState<string | null>(null);
  const [simPostmortemMarkdown, setSimPostmortemMarkdown] = useState<string>("");
  const [livePostmortemMarkdown, setLivePostmortemMarkdown] = useState<string>("");
  const [isPostmortemOpen, setIsPostmortemOpen] = useState<boolean>(false);
  const [loading, setLoading] = useState<boolean>(false);
  const [selectedService, setSelectedService] = useState<string | null>(null);
  const chaosRef = useRef<HTMLDivElement>(null);

  const fetchSimTelemetry = useCallback(async () => {
    try {
      const res = await fetch("/api/telemetry");
      if (res.ok) {
        const data: ClusterState = await res.json();
        setClusterState(data);
        if (data.postmortem) {
          setSimPostmortemMarkdown(data.postmortem);
        }
      }
    } catch (err) {
      console.error("Simulation telemetry fetch failed:", err);
    }
  }, []);

  const fetchLive = useCallback(async () => {
    const result = await fetchLiveDashboard();
    if (result.state === "ok") {
      setLiveData(result.data);
      setLiveQuality("fresh");
      setLiveError(null);
      setLivePostmortemMarkdown(result.data.latest_incident?.postmortem_markdown || "");
    } else if (result.state === "stale") {
      setLiveData(result.data);
      setLiveQuality("stale");
      setLiveError(result.data.reasons?.join("; ") || "Live AWS metrics are stale");
      setLivePostmortemMarkdown(result.data.latest_incident?.postmortem_markdown || "");
    } else {
      setLiveData(result.data ?? null);
      setLiveQuality("unavailable");
      setLiveError(result.error);
      setLivePostmortemMarkdown(result.data?.latest_incident?.postmortem_markdown || "");
    }
  }, []);

  useEffect(() => {
    if (mode === "simulation") {
      fetchSimTelemetry();
      const interval = setInterval(fetchSimTelemetry, 2500);
      return () => clearInterval(interval);
    } else {
      setLiveQuality("loading");
      fetchLive();
      const interval = setInterval(fetchLive, 5000);
      return () => clearInterval(interval);
    }
  }, [mode, fetchSimTelemetry, fetchLive]);

  const handleInjectChaos = async (
    scenario: "poison_pill" | "connection_leak" | "circuit_breaker_trip" | "bad_deployment"
  ) => {
    if (mode !== "simulation") return;
    setLoading(true);
    try {
      const res = await fetch("/api/chaos", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ action: "inject", scenario }),
      });
      if (res.ok) {
        const data = await res.json();
        setClusterState(data.state);
        setRemediationSummary(null);
        setAgentSteps([]);
      }
    } catch (err) {
      console.error("Chaos injection failed:", err);
    } finally {
      setLoading(false);
    }
  };

  const handleAutonomousHeal = async () => {
    if (mode !== "simulation") return;
    setLoading(true);
    try {
      const res = await fetch("/api/chat", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          query: "Investigate the active incident, check blast radius, fix, and re-verify",
        }),
      });
      if (res.ok) {
        const data = await res.json();
        setAgentSteps(data.steps || []);
        setRemediationSummary(data.remediationSummary || null);
        if (data.postmortem) {
          setSimPostmortemMarkdown(data.postmortem);
        }
        await fetchSimTelemetry();
      }
    } catch (err) {
      console.error("Triage failed:", err);
    } finally {
      setLoading(false);
    }
  };

  const handleReset = async () => {
    if (mode !== "simulation") return;
    setLoading(true);
    try {
      const res = await fetch("/api/chaos", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ action: "reset" }),
      });
      if (res.ok) {
        const data = await res.json();
        setClusterState(data.state);
        setAgentSteps([]);
        setRemediationSummary(null);
        setSimPostmortemMarkdown("");
      }
    } catch (err) {
      console.error("Reset failed:", err);
    } finally {
      setLoading(false);
    }
  };

  const handleSubmitQuery = async (query: string) => {
    if (mode !== "simulation") return;
    setLoading(true);
    try {
      const res = await fetch("/api/chat", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ query }),
      });
      if (res.ok) {
        const data = await res.json();
        setAgentSteps(data.steps || []);
        setRemediationSummary(data.remediationSummary || null);
        if (data.postmortem) {
          setSimPostmortemMarkdown(data.postmortem);
        }
        await fetchSimTelemetry();
      }
    } catch (err) {
      console.error("Agent query failed:", err);
    } finally {
      setLoading(false);
    }
  };

  const handleExecuteAction = async (action: string, target: string) => {
    if (mode !== "simulation") {
      return { success: false, message: "Disabled in read-only Live AWS mode." };
    }
    try {
      const res = await fetch("/api/remediate", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ action, target }),
      });
      const data = await res.json();
      if (data.state) {
        setClusterState(data.state);
      }
      return data;
    } catch (err) {
      console.error("Manual action failed:", err);
      return { success: false, message: "Action execution failed." };
    }
  };

  const handleOpenPostmortem = async () => {
    if (mode === "live" && liveData?.latest_incident?.incident_id) {
      const fetched = await fetchLivePostmortem(liveData.latest_incident.incident_id);
      if (fetched.ok && fetched.markdown) {
        setLivePostmortemMarkdown(fetched.markdown);
      }
    }
    setIsPostmortemOpen(true);
  };

  const liveStatusLabel =
    liveQuality === "unavailable"
      ? "UNAVAILABLE"
      : liveData?.alarm.state === "ALARM"
      ? "ALARM"
      : liveQuality === "stale"
      ? "STALE"
      : "HEALTHY";

  const activePostmortemMarkdown =
    mode === "live"
      ? liveData?.latest_incident?.postmortem_markdown || livePostmortemMarkdown
      : simPostmortemMarkdown;

  const hasLivePostmortem = Boolean(activePostmortemMarkdown);

  return (
    <div className="min-h-screen flex flex-col">
      <Header
        mode={mode}
        onModeChange={setMode}
        clusterState={clusterState}
        liveStatusLabel={liveStatusLabel}
        dataQuality={mode === "live" ? liveQuality : undefined}
        onReset={handleReset}
        loading={loading}
      />

      <main className="flex-1 max-w-7xl w-full mx-auto px-4 sm:px-6 pb-10 space-y-6">
        {mode === "live" && liveError && (
          <div className="mt-4 rounded-xl border border-rose-500/40 bg-rose-950/35 px-4 py-3 text-xs text-rose-200 flex items-center gap-2.5">
            <AlertTriangle className="w-4 h-4 text-rose-400 shrink-0" />
            <div>
              <strong className="font-semibold">Live AWS Status ({liveQuality}):</strong> {liveError}
            </div>
          </div>
        )}

        <HeroStrip
          mode={mode}
          clusterState={clusterState}
          liveData={liveData}
          liveError={liveError}
          onRunTriage={handleAutonomousHeal}
          onScrollToChaos={() =>
            chaosRef.current?.scrollIntoView({ behavior: "smooth", block: "start" })
          }
          loading={loading}
        />

        <BusinessImpactPanel mode={mode} liveData={liveData} clusterState={clusterState} />

        <div ref={chaosRef}>
          <ChaosDeck
            mode={mode}
            onInjectChaos={handleInjectChaos}
            onAutonomousHeal={handleAutonomousHeal}
            onReset={handleReset}
            loading={loading}
            hasActiveIncident={clusterState?.status === "INCIDENT"}
          />
        </div>

        {(mode === "live" || clusterState) && (
          <TopologyMap
            mode={mode}
            liveData={liveData}
            services={clusterState?.services || {}}
            queue={
              clusterState?.queue || {
                queue_name: "order-processing-queue",
                approximate_messages: 0,
                in_flight_messages: 0,
                dlq_messages: 0,
                poison_pill_ids: [],
              }
            }
            selectedService={selectedService}
            onSelectService={(s) => setSelectedService(s)}
          />
        )}

        <div className="grid grid-cols-1 lg:grid-cols-12 gap-6">
          <div className="lg:col-span-6">
            <AgentConsole
              mode={mode}
              steps={agentSteps}
              liveIncident={liveData?.latest_incident || null}
              remediationSummary={remediationSummary}
              loading={loading}
              onSubmitQuery={handleSubmitQuery}
              onOpenPostmortem={handleOpenPostmortem}
              hasPostmortem={hasLivePostmortem}
            />
          </div>

          <div className="lg:col-span-6 space-y-6">
            {(mode === "live" || clusterState) && (
              <TelemetryTable
                mode={mode}
                liveData={liveData}
                services={clusterState?.services || {}}
              />
            )}
            {(mode === "live" || clusterState) && (
              <ActionDrawer
                mode={mode}
                services={clusterState?.services || {}}
                onExecuteAction={handleExecuteAction}
                loading={loading}
              />
            )}
          </div>
        </div>
      </main>

      <PostmortemModal
        isOpen={isPostmortemOpen}
        onClose={() => setIsPostmortemOpen(false)}
        markdown={activePostmortemMarkdown}
      />

      <footer className="border-t border-brand/15 bg-[#050a14]/80 backdrop-blur-md px-4 py-4 text-center text-xs text-slate-500">
        StrandsOps 2.0 · {mode === "live" ? "Live AWS (Read-Only API)" : "Interactive Simulator"} ·
        Region {APP_CONFIG.awsRegion} · Account {APP_CONFIG.awsAccountId}
      </footer>
    </div>
  );
}
