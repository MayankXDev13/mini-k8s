import { jobCriScheduler, jobDispatcherScheduler } from "./queues/queues.js";
import { jobDispatchWorker, jobCriWorker } from "./queues/workers.js";

async function init() {
  // Fixed: await the Promise.all so errors surface and the process doesn't exit early
  await Promise.all([
    jobDispatcherScheduler.upsertJobScheduler(
      "job-dispatcher-scheduler", // repeat-job label (arbitrary, just needs to be stable)
      { every: 2 * 1000 },
    ),

    jobCriScheduler.upsertJobScheduler(
      "job-cri-scheduler",
      { every: 10 * 1000 },
    ),
  ]);

  console.log("[Init]: Schedulers registered");
  console.log("[Init]: Workers listening", {
    dispatcher: jobDispatchWorker.name,
    cri: jobCriWorker.name,
  });
}

init().catch((err) => {
  console.error("[Init]: Fatal error during startup", err);
  process.exit(1);
});