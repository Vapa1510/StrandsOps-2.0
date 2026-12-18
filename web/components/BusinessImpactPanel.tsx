"use client";

import React from "react";
import { ShoppingBag, IndianRupee, Server, CheckCircle2 } from "lucide-react";
import { LiveDashboardResponse } from "@/lib/api";
import { ClusterState } from "@/lib/engine";

interface BusinessImpactPanelProps {
  mode: "live" | "simulation";
  liveData: LiveDashboardResponse | null;
  clusterState: ClusterState | null;
}

export function BusinessImpactPanel({
  mode,
  liveData,
  clusterState,
}: BusinessImpactPanelProps) {
  let pendingOrders = "—";
  let delayedValue = "—";
  let workerInstances = "—";
  let completionRate = "—";
  let subtitle = "Festive checkout order throughput & SLA revenue protection";

  if (mode === "live") {
    if (liveData?.orders) {
      pendingOrders = String(liveData.orders.pending);
      delayedValue = `₹${liveData.orders.delayed_value_inr.toLocaleString("en-IN")}`;
      completionRate =
        liveData.orders.completion_rate_pct !== null
          ? `${liveData.orders.completion_rate_pct.toFixed(1)}%`
          : "—";
    }
    if (liveData?.ecs && liveData.ecs.running_count !== null && liveData.ecs.desired_count !== null) {
      workerInstances = `${liveData.ecs.running_count} / ${liveData.ecs.desired_count} tasks`;
    }
    subtitle = "Live DynamoDB strandops-orders & ECS worker capacity";
  } else if (clusterState) {
    const qPending = clusterState.queue.approximate_messages;
    const estOrderValue = 1499;
    const workerReplicas = clusterState.services["inventory-worker"]?.replicas ?? 2;
    const avgErr =
      Object.values(clusterState.services).reduce((acc, s) => acc + s.error_rate, 0) /
      Math.max(Object.keys(clusterState.services).length, 1);

    pendingOrders = String(qPending);
    delayedValue = `₹${(qPending * estOrderValue).toLocaleString("en-IN")}`;
    workerInstances = `${workerReplicas} replicas`;
    completionRate = `${Math.max(0, (1 - avgErr) * 100).toFixed(1)}%`;
    subtitle = "Simulated festive commerce impact preview";
  }

  return (
    <section className="glass-panel p-5">
      <div className="flex flex-col sm:flex-row sm:items-center justify-between gap-2 mb-4">
        <div>
          <h2 className="font-display text-base font-bold text-white tracking-tight">
            Festive business impact
          </h2>
          <p className="text-xs text-slate-400">{subtitle}</p>
        </div>
        <span className="text-[11px] font-mono px-2.5 py-1 rounded-lg border border-brand/25 bg-brand/10 text-brand-soft self-start">
          {mode === "live" ? "AWS DynamoDB + ECS" : "Simulator projection"}
        </span>
      </div>

      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3.5">
        <ImpactCard
          icon={<ShoppingBag className="w-4 h-4 text-amber-300" />}
          label="Pending orders"
          value={pendingOrders}
        />
        <ImpactCard
          icon={<IndianRupee className="w-4 h-4 text-rose-300" />}
          label="Delayed order value"
          value={delayedValue}
        />
        <ImpactCard
          icon={<Server className="w-4 h-4 text-brand-bright" />}
          label="Worker instances"
          value={workerInstances}
        />
        <ImpactCard
          icon={<CheckCircle2 className="w-4 h-4 text-emerald-300" />}
          label="Order completion rate"
          value={completionRate}
        />
      </div>
    </section>
  );
}

function ImpactCard({
  icon,
  label,
  value,
}: {
  icon: React.ReactNode;
  label: string;
  value: string;
}) {
  return (
    <div className="rounded-xl border border-brand/15 bg-[#071225]/70 px-4 py-3.5">
      <div className="flex items-center gap-2 text-xs text-slate-400 mb-1.5">
        {icon}
        <span>{label}</span>
      </div>
      <div className="font-display text-xl font-bold text-white tracking-tight">{value}</div>
    </div>
  );
}
