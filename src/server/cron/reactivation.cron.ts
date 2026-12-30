import cron from "node-cron";
import prisma from "@/server/lib/prisma";
import { startCampaignJob, buildReactivationCorrelationId, reactivationExecutionQueue } from "@/server/queues/campaign-execution.queue";
import { redisConnection } from "@/server/queues/redis.client";

// ─────────────────────────────────────────────────────────────────────────────
// Shared extraction function — called both by the nightly cron AND by the
// startup recovery guard so the server never misses a nightly run.
// ─────────────────────────────────────────────────────────────────────────────
export async function runReactivationExtraction(now: Date): Promise<void> {
  const istFmt = new Intl.DateTimeFormat("en-CA", { timeZone: "Asia/Kolkata", year: "numeric", month: "2-digit", day: "2-digit" });
  const istHourFmt = new Intl.DateTimeFormat("en-US", { timeZone: "Asia/Kolkata", hour: "numeric", hour12: false });
  const istHour = parseInt(istHourFmt.format(now), 10);

  // If running at night (e.g. 23:50 IST), the failed calls being reactivated are from today in IST.
  // If running during daytime recovery (e.g. 10:00 AM IST), the failed calls are from yesterday in IST.
  const isNightlyRun = istHour >= 22;
  const targetDateObj = isNightlyRun ? now : new Date(now.getTime() - 24 * 60 * 60 * 1000);
  const targetDateKey = istFmt.format(targetDateObj); // "YYYY-MM-DD"
  const startOfTargetDay = new Date(`${targetDateKey}T00:00:00+05:30`);
  const endOfTargetDay = new Date(`${targetDateKey}T23:59:59.999+05:30`);

  console.log(`[Reactivation Engine] Running extraction for targetDateKey=${targetDateKey} (${startOfTargetDay.toISOString()} to ${endOfTargetDay.toISOString()})`);

  const failedCalls = await prisma.callLog.findMany({
    where: {
      direction: "OUTBOUND",
      startedAt: { gte: startOfTargetDay, lte: endOfTargetDay },
      companyId: { not: null },
      AND: [
        {
          OR: [
            { status: { in: ["FAILED", "MISSED", "BUSY", "NO_ANSWER", "CANCELLED"] } },
            { durationSeconds: 0 },
          ]
        },
        {
          OR: [
            { correlationId: { isSet: false } },
            { correlationId: null },
            { correlationId: { not: { startsWith: "reactivation-" } } }
          ]
        }
      ]
    },
    include: { lead: true, phoneNumber: true },
  });

  console.log(`[Reactivation Engine] Found ${failedCalls.length} failed calls today.`);

  // Group by exact IST calendar day + companyId + didNumber
  const buckets: Record<string, { dateKey: string; companyId: string; didNumber: string; channels: number; leads: any[] }> = {};

  for (const call of failedCalls) {
    let currentLead = call.lead;
    if (!currentLead) {
      const wh: any = (call as any).providerWebhook || {};
      const fallbackPhone =
        wh.DestinationNumber ||
        wh.callingNo ||
        wh.dstNum ||
        wh.destination ||
        (call.providerCallId && call.providerCallId.includes("-") ? call.providerCallId.split("-")[2] : "");
      if (fallbackPhone) {
        const core = fallbackPhone.replace(/\D/g, "").slice(-10);
        if (core.length === 10) {
          currentLead = await prisma.lead.findFirst({
            where: { companyId: call.companyId!, phone: { contains: core } }
          });
          if (!currentLead) {
            try {
              let stage = await prisma.leadPipelineStage.findFirst({ where: { companyId: call.companyId! } });
              if (!stage) {
                stage = await prisma.leadPipelineStage.create({
                  data: { companyId: call.companyId!, name: "New", slug: "new", order: 1 }
                });
              }
              currentLead = await prisma.lead.create({
                data: {
                  companyId: call.companyId!,
                  phone: fallbackPhone.startsWith("+") ? fallbackPhone : `+91${core}`,
                  firstName: "Internal",
                  lastName: "Call",
                  stageId: stage.id,
                }
              });
            } catch (e) {}
          }
          if (currentLead) {
            await prisma.callLog.update({
              where: { id: call.id },
              data: { leadId: currentLead.id }
            }).catch(() => {});
          }
        }
      }
    }

    if (!currentLead || !currentLead.phone) continue;

    // Strict validation: Skip any number that doesn't have at least 10 digits
    const digitsOnly = currentLead.phone.replace(/\D/g, "");
    if (digitsOnly.length < 10) {
      console.warn(`[Reactivation Engine] Skipping invalid lead phone: ${currentLead.phone}`);
      continue;
    }

    const callDateKey = istFmt.format(call.startedAt);
    const key = `${callDateKey}-${call.companyId}-${call.phoneNumber?.number || "default"}`;
    if (!buckets[key]) {
      buckets[key] = {
        dateKey: callDateKey,
        companyId: call.companyId!,
        didNumber: call.phoneNumber?.number || "",
        channels: call.phoneNumber?.channels || 1,
        leads: [],
      };
    }
    const leadRecordId = currentLead.id || call.leadId;
    if (!buckets[key].leads.find((l) => l.id === leadRecordId)) {
      const pubId = (call as any).publicId || "";
      const cLogId = (call as any).callLogId || "";
      const isInternal =
        Boolean(pubId.startsWith("bonvoice-")) ||
        Boolean(cLogId.startsWith("CL") && !call.campaignId && !call.correlationId) ||
        Boolean(!call.leadId && !call.campaignId && !call.correlationId);

      const originalCallType =
        call.campaignId || (call.correlationId && call.correlationId.startsWith("camp-"))
          ? "Campaign"
          : isInternal
          ? "Internal"
          : "Lead";

      buckets[key].leads.push({
        ...currentLead,
        id: leadRecordId,
        phone: currentLead.phone,
        originalCallType,
      });
    }
  }


  for (const key of Object.keys(buckets)) {
    const bucket = buckets[key];
    if (bucket.leads.length === 0) continue;

    if (!bucket.didNumber) {
      const fallbackDid = await prisma.phoneNumber.findFirst({
        where: {
          companyId: bucket.companyId,
          direction: { in: ["OUTBOUND", "BOTH"] },
          status: "ACTIVE",
        },
      });
      if (fallbackDid) bucket.didNumber = fallbackDid.number;
      else {
        console.warn(`[Reactivation Engine] No active outbound DID for company ${bucket.companyId} — skipping.`);
        continue;
      }
    }

    const shortMonthNames = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
    const [yyyyStr, mmStr, ddStr] = bucket.dateKey.split("-");
    const bucketYyyy = parseInt(yyyyStr, 10);
    const bucketMm = parseInt(mmStr, 10);
    const bucketDd = parseInt(ddStr, 10);
    const dateLabel = `${ddStr} ${shortMonthNames[bucketMm - 1]}`;
    const uploadedFileName = `${dateLabel} Failed Leads`;

    // The reactivation waves ALWAYS run on the day following the failed leads date (bucket.dateKey + 1 day)
    const nextDate = new Date(Date.UTC(bucketYyyy, bucketMm - 1, bucketDd + 1));
    const nextYyyy = nextDate.getUTCFullYear();
    const nextMm = String(nextDate.getUTCMonth() + 1).padStart(2, "0");
    const nextDd = String(nextDate.getUTCDate()).padStart(2, "0");
    const reactivationDayStr = `${nextYyyy}-${nextMm}-${nextDd}`;

    // Exact wave fire times in IST (+05:30)
    const q1FireTime = new Date(`${reactivationDayStr}T10:00:00+05:30`);
    const q1CutoffTime = new Date(`${reactivationDayStr}T14:30:00+05:30`);
    const q2FireTime = new Date(`${reactivationDayStr}T15:00:00+05:30`);
    const q2CutoffTime = new Date(`${reactivationDayStr}T19:30:00+05:30`);
    const q3FireTime = new Date(`${reactivationDayStr}T20:00:00+05:30`);

    // Pre-flight credit check: Skip companies with 0 credits
    const creditBalance = await prisma.creditBalance.findUnique({
      where: { companyId: bucket.companyId },
      select: { creditsRemaining: true }
    });
    if (!creditBalance || (creditBalance.creditsRemaining ?? 0) <= 0) {
      console.warn(`[Reactivation Engine] Company ${bucket.companyId} has 0 credits (${creditBalance?.creditsRemaining ?? 0}). Skipping reactivation wave scheduling.`);
      continue;
    }

    const stagesToSchedule: Array<{ stage: "q1" | "q2" | "q3"; label: "Q1" | "Q2" | "Q3"; delay: number }> = [];

    // Evaluate Q1
    if (now.getTime() < q1CutoffTime.getTime()) {
      const delay = Math.max(0, q1FireTime.getTime() - now.getTime());
      stagesToSchedule.push({ stage: "q1", label: "Q1", delay });
    }

    // Evaluate Q2
    if (now.getTime() < q2CutoffTime.getTime()) {
      const delay = Math.max(0, q2FireTime.getTime() - now.getTime());
      stagesToSchedule.push({ stage: "q2", label: "Q2", delay });
    }

    // Evaluate Q3: Runs from 8:00 PM until 12:00 AM midnight IST (new day start)
    const q3CutoffTime = new Date(`${reactivationDayStr}T23:59:59.999+05:30`);
    if (now.getTime() < q3CutoffTime.getTime()) {
      const q3Delay = Math.max(0, q3FireTime.getTime() - now.getTime());
      stagesToSchedule.push({ stage: "q3", label: "Q3", delay: q3Delay });
    } else {
      console.log(`[Reactivation Engine] Q3 for ${reactivationDayStr} has already passed midnight cutoff. Skipping Q3.`);
    }

    for (const { stage, label, delay } of stagesToSchedule) {
      const correlationId = buildReactivationCorrelationId(
        bucket.dateKey,
        bucket.companyId,
        bucket.didNumber,
        stage
      );

      // Deduplicate: Don't schedule if already queued in BullMQ
      if (reactivationExecutionQueue) {
        const delayedJobs = await reactivationExecutionQueue.getDelayed();
        const activeJobs = await reactivationExecutionQueue.getActive();
        const waitingJobs = await reactivationExecutionQueue.getWaiting();
        const existingJob = [...delayedJobs, ...activeJobs, ...waitingJobs].find(j => j.data.campaignId === correlationId);
        if (existingJob) {
          if (existingJob.data.leads && existingJob.data.leads.length < bucket.leads.length) {
            console.log(`[Reactivation Engine] Updating existing job ${correlationId} with ${bucket.leads.length} leads (was ${existingJob.data.leads.length}).`);
            await existingJob.remove().catch(() => {});
          } else {
            console.log(`[Reactivation Engine] Job for ${correlationId} (${label}) already exists in queue (status: ${await existingJob.getState()}). Skipping duplicate.`);
            continue;
          }
        }
      }

      console.log(
        `[Reactivation Engine] Scheduling ${label} — Company: ${bucket.companyId}, DID: ${bucket.didNumber}, ` +
        `Leads: ${bucket.leads.length}, delay: ${Math.round(delay / 60000)}min, correlationId: ${correlationId}`
      );

      await startCampaignJob(
        {
          companyId:          bucket.companyId,
          campaignId:         correlationId,
          didNumber:          bucket.didNumber,
          leads:              bucket.leads,
          channels:           bucket.channels,
          isReactivation:     true,
          qStage:             label,
          uploadedFileName,
          scheduledAt:        new Date(now.getTime() + delay).toISOString(),
          reactivationDateKey: bucket.dateKey,
          allOriginalLeads:   bucket.leads,
        },
        delay
      );
    }
  }

  // Mark target date as extracted in Redis so recovery doesn't double-run
  if (redisConnection) {
    await redisConnection.set(
      `reactivation-extracted:${targetDateKey}`,
      "1",
      "EX",
      48 * 60 * 60 // expire after 48h
    );
    const [tY, tM, tD] = targetDateKey.split("-").map(Number);
    const nextDate = new Date(Date.UTC(tY, tM - 1, tD + 1));
    const nextStr = `${nextDate.getUTCFullYear()}-${String(nextDate.getUTCMonth() + 1).padStart(2, "0")}-${String(nextDate.getUTCDate()).padStart(2, "0")}`;
    await redisConnection.set(
      `reactivation-extracted:${nextStr}`,
      "1",
      "EX",
      48 * 60 * 60
    );
  }

  console.log(`[Reactivation Engine] Extraction complete for target date ${targetDateKey}.`);
}

// ─────────────────────────────────────────────────────────────────────────────
// Nightly cron — runs at 11:50 PM IST every day
// ─────────────────────────────────────────────────────────────────────────────
cron.schedule(
  "50 23 * * *",
  async () => {
    console.log("[Reactivation Engine] Nightly cron triggered.");
    try {
      await runReactivationExtraction(new Date());
    } catch (err) {
      console.error("[Reactivation Engine] Daily Extraction Error:", err);
    }
  },
  { timezone: "Asia/Kolkata" }
);
