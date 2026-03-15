import { Queue } from "bullmq";

// Schedulers — names must match the Worker queue names in workers.ts
export const jobDispatcherScheduler = new Queue("job-dispatcher");
export const jobCriScheduler = new Queue("job-cri");
export const jobWatcherScheduler = new Queue("job-watcher");