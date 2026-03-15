import { jobDispatcherScheduler } from "./queues/queues.js";
import { jobDispatchWorker } from "./queues/workers.js";

async function init() {
  Promise.all([
    jobDispatcherScheduler.upsertJobScheduler("job-dispatcher", {
      every: 2 * 1000,
    }),
  ]);
}

init();
