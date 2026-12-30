import { Queue } from "bullmq";
import { redisConnection } from "./redis.client";
import { CampaignGateway } from "@/modules/websockets/campaign.gateway";
import prisma from "@/server/lib/prisma";

export const CAMPAIGN_EXECUTION_QUEUE_NAME = "campaign-execution-queue";
export const REACTIVATION_EXECUTION_QUEUE_NAME = "reactivation-execution-queue";

export function buildReactivationCorrelationId(
  dateStr: string,   // "2026-09-17"
  companyId: string,
  didNumber: string,
  stage: "q1" | "q2" | "q3"
): string {
  const compShort = companyId.replace(/-/g, "").slice(0, 8);
  const didDigits = didNumber.replace(/\D/g, "").slice(-6);
  return `reactivation-${dateStr}-${compShort}-${didDigits}-${stage}`;
}

export type CampaignExecutionJobData = {
  companyId: string;
  campaignId: string;
  didNumber: string;
  leads: any[];
  channels: number;
  isReactivation?: boolean;
  qStage?: "Q1" | "Q2" | "Q3";
  scheduledAt?: string;
  uploadedFileName?: string;
  /** Stable date key (YYYY-MM-DD) so wave chaining can build the correct correlationId */
  reactivationDateKey?: string;
  /** Full original lead list carried through all waves for filtering */
  allOriginalLeads?: any[];
};

export const campaignExecutionQueue = redisConnection 
  ? new Queue<CampaignExecutionJobData>(CAMPAIGN_EXECUTION_QUEUE_NAME, {
      connection: redisConnection,
      defaultJobOptions: {
        attempts: 1, // Don't auto-retry the entire campaign loop
        removeOnComplete: true,
        removeOnFail: true,
      },
    })
  : null;

export const reactivationExecutionQueue = redisConnection 
  ? new Queue<CampaignExecutionJobData>(REACTIVATION_EXECUTION_QUEUE_NAME, {
      connection: redisConnection,
      defaultJobOptions: {
        attempts: 1, // Don't auto-retry the entire campaign loop
        removeOnComplete: true,
        removeOnFail: true,
      },
    })
  : null;

export async function startCampaignJob(data: CampaignExecutionJobData, delayMs?: number) {
  if (!campaignExecutionQueue) {
    throw new Error("Redis not configured. Cannot start campaign.");
  }

  // Pre-flight credit check: Reject immediately if company has 0 credits remaining
  const creditBalance = await prisma.creditBalance.findUnique({
    where: { companyId: data.companyId },
    select: { creditsRemaining: true }
  });
  if (!creditBalance || (creditBalance.creditsRemaining ?? 0) <= 0) {
    throw new Error("Cannot start campaign. Company credit balance is 0. Please top up your account.");
  }
  
  // We use a unique Job ID so multiple schedules can coexist without overwriting each other
  const uniqueJobId = data.isReactivation && data.campaignId
    ? data.campaignId
    : `campaign-${data.companyId}-${data.qStage || 'new'}-${Date.now()}`;
  
  // Determine the correct state key and queue based on campaign type
  const redisKey = data.isReactivation 
    ? `campaign-state:reactivation:${data.companyId}` 
    : `campaign-state:live:${data.companyId}`;
  const targetQueue = data.isReactivation ? reactivationExecutionQueue : campaignExecutionQueue;

  if (!targetQueue) {
    throw new Error("Target queue not configured.");
  }
  
  // Prevent immediate running campaigns if one is already active in their respective queue
  if (!delayMs) {
    try {
      const stateStr = await redisConnection!.get(redisKey);
      if (stateStr) {
        const state = JSON.parse(stateStr);
        if (state.status === "running") {
          throw new Error("A campaign of this type is already currently running for this company.");
        }
      }

      // Reactivation campaigns run independently without being force-paused by live campaigns
      // Both queues coordinate smoothly via Bonvoice channel capacity
    } catch (e: any) {
      if (e.message.includes("already currently running")) throw e;
      console.error("Error checking existing campaign state:", e);
    }
  }

  // Deduplicate leads by phone to prevent multiple calls to the same number
  const uniqueLeadsMap = new Map();
  for (const lead of data.leads) {
    if (lead?.phone) {
      const corePhone = lead.phone.replace(/\D/g, "").slice(-10);
      uniqueLeadsMap.set(corePhone, lead);
    }
  }
  const deduplicatedLeads = Array.from(uniqueLeadsMap.values());
  data.leads = deduplicatedLeads;

  // Clear any existing force-stop flag so newly scheduled or launched campaigns run cleanly
  if (redisConnection) {
    try {
      if (data.isReactivation) {
        await redisConnection.del(`reactivation-force-stop-flag:${data.companyId}`);
      } else {
        await redisConnection.del(`campaign-force-stop-flag:${data.companyId}`);
      }
    } catch {}
  }

  // Set initial state in Redis
  const initialState = {
    campaignId: data.campaignId,
    status: delayMs ? "scheduled" : "running",
    activeJobId: !delayMs ? uniqueJobId : undefined,
    totalContacts: data.leads.length,
    completedCalls: 0,
    successfulCalls: 0,
    failedCalls: 0,
    leads: data.leads,
    isReactivation: !!data.isReactivation,
    qStage: data.qStage,
    scheduledAt: delayMs ? data.scheduledAt : undefined,
    uploadedFileName: data.uploadedFileName,
    // Carried through all reactivation waves so the runner can filter on completion
    allOriginalLeads: data.allOriginalLeads ?? data.leads,
    reactivationDateKey: data.reactivationDateKey,
  };

  if (delayMs) {
    // For scheduled jobs: only record in Redis if nothing is currently running or scheduled earlier
    const curStr = await redisConnection!.get(redisKey);
    let isRunning = false;
    let isEarlierScheduled = false;
    if (curStr) {
      try {
        const cur = JSON.parse(curStr);
        if (cur.status === "running") isRunning = true;
        if (cur.status === "scheduled" && cur.scheduledAt && data.scheduledAt && new Date(cur.scheduledAt) < new Date(data.scheduledAt)) {
          isEarlierScheduled = true;
        }
      } catch (e) {}
    }
    if (!isRunning && !isEarlierScheduled) {
      await redisConnection!.set(redisKey, JSON.stringify(initialState));
      const gateway = CampaignGateway.getInstance();
      if (gateway) gateway.broadcastCampaignUpdate(data.companyId, initialState);
    }
  } else {
    await redisConnection!.set(redisKey, JSON.stringify(initialState));
    const gateway = CampaignGateway.getInstance();
    if (gateway) gateway.broadcastCampaignUpdate(data.companyId, initialState);
  }

  // Remove any stale/existing job with this unique ID before adding
  try {
    const existing = await targetQueue.getJob(uniqueJobId);
    if (existing) {
      await existing.remove();
    }
  } catch (e) {}

  // Enqueue the job (with optional delay for scheduled waves)
  await targetQueue.add(uniqueJobId, data, {
    jobId: uniqueJobId,
    delay: delayMs ? Math.max(0, delayMs) : undefined,
    removeOnComplete: true,
    removeOnFail: true,
  });
}

export async function getCampaignState(companyId: string, type: "live" | "reactivation" = "live") {
  if (!redisConnection) return null;
  const redisKey = type === "reactivation" ? `campaign-state:reactivation:${companyId}` : `campaign-state:live:${companyId}`;
  const state = await redisConnection.get(redisKey);
  if (state) return JSON.parse(state);

  // Fallback: if Redis has no state, check BullMQ for any pending delayed reactivation jobs
  // This handles the case where Redis state was cleared but the BullMQ job is still scheduled
  const targetQueue = type === "reactivation" ? reactivationExecutionQueue : campaignExecutionQueue;
  if (targetQueue) {
    try {
      const delayedJobs = await targetQueue.getDelayed();
      const pending = delayedJobs.find(
        (job) => job.data.companyId === companyId
      );
      if (pending) {
        const scheduledState = {
          campaignId: pending.data.campaignId,
          status: "scheduled",
          totalContacts: pending.data.leads?.length || 0,
          completedCalls: 0,
          successfulCalls: 0,
          failedCalls: 0,
          leads: pending.data.leads || [],
          isReactivation: true,
          qStage: pending.data.qStage,
          scheduledAt: pending.data.scheduledAt,
          uploadedFileName: pending.data.uploadedFileName,
        };
        // Re-write to Redis so future requests are fast
        await redisConnection.set(`campaign-state:${companyId}`, JSON.stringify(scheduledState));
        return scheduledState;
      }
    } catch (e) {
      console.error("[getCampaignState] BullMQ fallback check failed:", e);
    }
  }

  return null;
}

export async function clearCampaignState(companyId: string, type: "live" | "reactivation" = "live") {
  if (!redisConnection) return;
  const redisKey = type === "reactivation" ? `campaign-state:reactivation:${companyId}` : `campaign-state:live:${companyId}`;
  await redisConnection.del(redisKey);
  
  const gateway = CampaignGateway.getInstance();
  if (gateway) {
    gateway.broadcastCampaignUpdate(companyId, { status: "idle", leads: [] });
  }
}

export async function forceStopCampaignState(companyId: string, type?: "live" | "reactivation") {
  if (!redisConnection) return null;

  const isReactivationOnly = type === "reactivation";
  const stopFlagName = isReactivationOnly
    ? `reactivation-force-stop-flag:${companyId}`
    : `campaign-force-stop-flag:${companyId}`;

  // 1. Set the persistent Redis stop flag for the target campaign type
  try {
    await redisConnection.set(stopFlagName, Date.now().toString(), "EX", 86400);
  } catch (flagErr) {
    console.error(`[forceStopCampaignState] Failed to set stop flag ${stopFlagName} in Redis:`, flagErr);
  }

  // 2. Immediately fail in-flight calls in DB scoped strictly to the campaign type
  let updatedCount = 0;
  try {
    const callFilter: any = {
      companyId,
      direction: "OUTBOUND",
      status: { in: ["PENDING", "QUEUED", "DISPATCHING", "RINGING", "QUEUED_AT_PROVIDER", "ANSWERED"] }
    };

    if (isReactivationOnly) {
      callFilter.correlationId = { startsWith: "reactivation-" };
    } else {
      // Exclude lead reactivation calls when stopping live campaigns!
      callFilter.NOT = { correlationId: { startsWith: "reactivation-" } };
    }

    const res = await prisma.callLog.updateMany({
      where: callFilter,
      data: {
        status: "FAILED",
        durationSeconds: 0,
        providerStatus: "force_stopped",
        updatedAt: new Date()
      }
    });
    updatedCount = res.count;
    console.log(`[forceStopCampaignState] Marked ${updatedCount} active ${isReactivationOnly ? 'reactivation' : 'live'} calls as FAILED for company ${companyId}`);
  } catch (dbErr) {
    console.error("[forceStopCampaignState] Failed to update call logs in DB:", dbErr);
  }

  // 3. Cancel retry jobs if stopping live campaign
  if (!isReactivationOnly) {
    try {
      await (prisma as any).contactRetryJob.updateMany({
        where: { companyId, status: "PENDING" },
        data: { status: "CANCELLED", skipReason: "Campaign force stopped", updatedAt: new Date() }
      });
    } catch (rErr) {
      console.error("[forceStopCampaignState] Failed to cancel retry jobs:", rErr);
    }
  }

  // 4. Remove/cancel BullMQ jobs strictly for the target queue
  try {
    const targetQueue = isReactivationOnly ? reactivationExecutionQueue : campaignExecutionQueue;
    if (targetQueue) {
      const delayed = await targetQueue.getDelayed();
      for (const job of delayed) {
        if (job.data?.companyId === companyId) {
          await job.remove().catch(() => {});
        }
      }
      const active = await targetQueue.getActive();
      for (const job of active) {
        if (job.data?.companyId === companyId) {
          await (job as any).moveToFailed?.(new Error("Campaign forcefully stopped by user"), "0").catch(() => {});
        }
      }
    }
  } catch (qErr) {
    console.error("[forceStopCampaignState] Failed to clear BullMQ queue jobs:", qErr);
  }

  // 5. Update Redis keys strictly for target type
  const keysToUpdate = isReactivationOnly
    ? [`campaign-state:reactivation:${companyId}`]
    : [`campaign-state:live:${companyId}`, `campaign-state:${companyId}`];

  let primaryState: any = null;

  for (const redisKey of keysToUpdate) {
    try {
      const stateStr = await redisConnection.get(redisKey);
      let newState: any;
      if (stateStr) {
        const state = JSON.parse(stateStr);
        newState = {
          ...state,
          status: "force_stopped",
          failedCalls: (state.failedCalls || 0) + updatedCount,
          completedCalls: (state.completedCalls || 0) + updatedCount,
          activeJobId: undefined,
          stoppedAt: new Date().toISOString()
        };
      } else {
        newState = {
          status: "force_stopped",
          failedCalls: updatedCount,
          completedCalls: updatedCount,
          activeJobId: undefined,
          stoppedAt: new Date().toISOString()
        };
      }
      await redisConnection.set(redisKey, JSON.stringify(newState));
      if (!primaryState) primaryState = newState;
    } catch (kErr) {
      console.error(`[forceStopCampaignState] Error setting key ${redisKey}:`, kErr);
    }
  }

  if (!primaryState) {
    primaryState = {
      status: "force_stopped",
      stoppedAt: new Date().toISOString()
    };
    await redisConnection.set(`campaign-state:live:${companyId}`, JSON.stringify(primaryState));
  }

  // 6. Broadcast WebSocket update so UI instantly updates
  const gateway = CampaignGateway.getInstance();
  if (gateway) {
    gateway.broadcastCampaignUpdate(companyId, primaryState);
  }

  return primaryState;
}

export async function pauseCampaignState(companyId: string, type: "live" | "reactivation" = "live") {
  if (!redisConnection) return null;
  const redisKey = type === "reactivation" ? `campaign-state:reactivation:${companyId}` : `campaign-state:live:${companyId}`;
  const stateStr = await redisConnection.get(redisKey);
  if (stateStr) {
    const state = JSON.parse(stateStr);
    if (state.status === "running") {
      const newState = { ...state, status: "paused" };
      await redisConnection.set(redisKey, JSON.stringify(newState));
      const gateway = CampaignGateway.getInstance();
      if (gateway) gateway.broadcastCampaignUpdate(companyId, newState);
      return newState;
    }
  }
  return null;
}

export async function resumeCampaignState(companyId: string, type: "live" | "reactivation" = "live") {
  if (!redisConnection) return null;
  const redisKey = type === "reactivation" ? `campaign-state:reactivation:${companyId}` : `campaign-state:live:${companyId}`;
  const stateStr = await redisConnection.get(redisKey);
  if (stateStr) {
    const state = JSON.parse(stateStr);
    if (state.status === "paused") {
      const newState = { ...state, status: "running" };
      await redisConnection.set(redisKey, JSON.stringify(newState));
      const gateway = CampaignGateway.getInstance();
      if (gateway) gateway.broadcastCampaignUpdate(companyId, newState);
      return newState;
    }
  }
  return null;
}
