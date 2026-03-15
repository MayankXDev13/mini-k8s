import { Worker } from "bullmq"; // Removed non-existent `tryCatch` import
import { db } from "../db/db.js";
import { jobsTable, jobStatusEnumValues } from "../db/schema.js";
import { sql, inArray, eq } from "drizzle-orm";
import Docker from "dockerode";

const docker = new Docker({
  socketPath: "/var/run/docker.sock",
});

// ─── Job Dispatcher Worker ────────────────────────────────────────────────────
// Moves SUBMITTED jobs → RUNNABLE (batch of 5)
export const jobDispatchWorker = new Worker(
  "job-dispatcher", // Fixed: must match Queue("job-dispatcher") in queues.ts
  async () => {
    console.log(`[JobDispatcher]: Checking For New Submitted Jobs...`);

    await db.transaction(async (tx) => {
      const stmt = sql`
        SELECT id
        FROM ${jobsTable}
        WHERE ${jobsTable.status} = ${jobStatusEnumValues[0]}
        ORDER BY ${jobsTable.createdAt} ASC
        FOR UPDATE SKIP LOCKED
        LIMIT 5;
      `;

      const result = await tx.execute(stmt);
      const jobIds = result.rows.map((row) => row.id as string);

      console.log(
        `[JobDispatcher]: Found ${jobIds.length} Jobs In Submitted State`,
        jobIds,
      );

      if (jobIds.length > 0) {
        console.log(
          `[JobDispatcher]: Moving ${jobIds.length} Jobs To Runnable State`,
        );

        await tx
          .update(jobsTable)
          .set({ status: "RUNNABLE" })
          .where(inArray(jobsTable.id, jobIds));
      }
    });
  },
  {
    connection: {
      host: "127.0.0.1",
      port: 6379,
    },
  },
);

// ─── Job CRI Worker ───────────────────────────────────────────────────────────
// Picks up RUNNABLE jobs, pulls Docker image if needed, and starts the container
export const jobCriWorker = new Worker(
  "job-cri", // Fixed: must match Queue("job-cri") in queues.ts
  async () => {
    console.log(`[JobCriWorker]: Checking For New Runnable Jobs...`);

    let jobIds: string[] = [];

    await db.transaction(async (tx) => {
      const stmt = sql`
        SELECT id
        FROM ${jobsTable}
        WHERE ${jobsTable.status} = ${jobStatusEnumValues[1]}
        ORDER BY ${jobsTable.createdAt} ASC
        FOR UPDATE SKIP LOCKED
        LIMIT 1;
      `;

      const result = await tx.execute(stmt);
      jobIds = result.rows.map((row) => row.id as string);

      console.log(
        `[JobCriWorker]: Found ${jobIds.length} Jobs In Runnable State`,
        jobIds,
      );

      if (jobIds.length > 0) {
        await tx
          .update(jobsTable)
          .set({ status: "RUNNING" })
          .where(inArray(jobsTable.id, jobIds));
      }
    });

    for (const jobId of jobIds) {
      const [job] = await db
        .select()
        .from(jobsTable)
        .where(eq(jobsTable.id, jobId));

      // Fixed: guard against job disappearing between transaction and select
      if (!job) {
        console.warn(`[JobCriWorker]: Job ${jobId} not found, skipping`);
        continue;
      }

      const imageRef = `${job.image}:latest`;

      const existingImages = await docker.listImages({
        filters: { reference: [imageRef] },
      });

      if (!existingImages || existingImages.length === 0) {
        console.log(`[JobCriWorker]: Pulling Image ${imageRef}`);

        // Fixed: docker.pull() returns a stream — must be properly awaited
        await new Promise<void>((resolve, reject) => {
          docker.pull(imageRef, (err: Error, stream: NodeJS.ReadableStream) => {
            if (err) return reject(err);
            docker.modem.followProgress(stream, (progressErr: Error | null) => {
              if (progressErr) return reject(progressErr);
              resolve();
            });
          });
        });

        console.log(`[JobCriWorker]: Successfully Pulled Image ${imageRef}`);
      }

      console.log(`[JobCriWorker]: Creating Container For Job ${jobId}`);
      const container = await docker.createContainer({
        Image: imageRef,
        Tty: false,
        HostConfig: {
          AutoRemove: false,
        },
        Cmd: job.cmd?.split(" ") ?? [],
      });

      console.log(`[JobCriWorker]: Starting Container For Job ${jobId}`);

      try {
        await container.start();
        console.log(
          `[JobCriWorker]: Container Started Successfully For Job ${jobId}`,
        );
      } catch (error) {
        // Fixed: mark job as FAILED so it doesn't stay stuck in RUNNING forever
        console.error(
          `[JobCriWorker]: Failed To Start Container For Job ${jobId}`,
          error,
        );
        await db
          .update(jobsTable)
          .set({ status: "FAILED" })
          .where(eq(jobsTable.id, jobId));
      }
    }
  },
  {
    connection: {
      host: "127.0.0.1",
      port: 6379,
    },
  },
);