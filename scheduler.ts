import { jobCriScheduler, jobDispatcherScheduler, jobWatcherScheduler } from "./queues/queues.js";
import { jobDispatchWorker, jobCriWorker, jobWatcherWorker } from "./queues/workers.js";

async function init() {
  await Promise.all([
    jobDispatcherScheduler.upsertJobScheduler(
      "job-dispatcher-scheduler",
      { every: 2 * 1000 },
    ),

    jobCriScheduler.upsertJobScheduler(
      "job-cri-scheduler",
      { every: 2 * 1000 },
    ),

    jobWatcherScheduler.upsertJobScheduler(
      "job-watcher-scheduler",
      { every: 2 * 1000 },
    ),
  ]);

  console.log("[Init]: Schedulers registered");
  console.log("[Init]: Workers listening", {
    dispatcher: jobDispatchWorker.name,
    cri: jobCriWorker.name,
    watcher: jobWatcherWorker.name,
  });
}

init().catch((err) => {
  console.error("[Init]: Fatal error during startup", err);
  process.exit(1);
});