import { Queue } from "bullmq";

// Schedulers
export const jobDispatcherScheduler = new Queue("job-dispatcher");