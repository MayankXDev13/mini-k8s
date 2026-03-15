import { Worker } from "bullmq";
import { db } from "../db/db.js";
import { jobsTable, jobStatusEnumValues } from "../db/schema.js";
import { sql, inArray, eq } from "drizzle-orm";
import Docker from "dockerode";

const docker = new Docker({
  socketPath: `${process.env.HOME}/.docker/desktop/docker.sock`,
});

function pullImage(docker: Docker, imageRef: string): Promise<void> {
  return new Promise((resolve, reject) => {
    docker.pull(
      imageRef,
      (err: Error | null, stream: NodeJS.ReadableStream) => {
        if (err) return reject(err);

        docker.modem.followProgress(stream, (err: Error | null) => {
          if (err) return reject(err);
          resolve();
        });
      },
    );
  });
}

export const jobDispatchWorker = new Worker(
  "job-dispatcher",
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

export const jobCriWorker = new Worker(
  "job-cri",
  async () => {
    console.log(`[JobCriWorker]: Checking For New Runnable Jobs...`);

    await db.transaction(async (tx) => {
      const stmt = sql`
        SELECT id FROM ${jobsTable}
        WHERE ${jobsTable.status} = ${jobStatusEnumValues[1]}
        ORDER BY ${jobsTable.createdAt} ASC
        FOR UPDATE SKIP LOCKED
        LIMIT 1;
      `;

      const result = await tx.execute(stmt);
      const jobIds = result.rows.map((row) => row.id as string);

      console.log(
        `[JobCriWorker]: Found ${jobIds.length} RUNNABLE jobs:`,
        jobIds,
      );

      if (jobIds.length > 0) {
        await tx
          .update(jobsTable)
          .set({ status: "RUNNING" })
          .where(inArray(jobsTable.id, jobIds));
      }

      for (const jobId of jobIds) {
        console.log(`[JobCriWorker]: Processing job ${jobId}`);

        const [job] = await db
          .select()
          .from(jobsTable)
          .where(eq(jobsTable.id, jobId));

        if (!job) {
          console.warn(`[JobCriWorker]: Job ${jobId} not found, skipping`);
          continue;
        }

        const imageRef = `${job.image}:latest`;

        try {
          const existingImages = await docker.listImages({
            filters: { reference: [imageRef] },
          });

          console.log(
            `[JobCriWorker]: ${existingImages.length} local image(s) found for ${imageRef}`,
          );

          if (existingImages.length === 0) {
            console.log(`[JobCriWorker]: Pulling image ${imageRef}`);
            await pullImage(docker, imageRef);
          }

          console.log(`[JobCriWorker]: Creating container for job ${jobId}`);

          const container = await docker.createContainer({
            Image: imageRef,
            Tty: false,
            HostConfig: {
              AutoRemove: false,
            },
            Cmd: job.cmd?.split(" ") ?? [],
          });

          console.log(`[JobCriWorker]: Starting container for job ${jobId}`);

          await container.start();

          console.log(
            `[JobCriWorker]: Container started for job ${jobId} (${container.id})`,
          );

          await db
            .update(jobsTable)
            .set({
              containerId: container.id,
            })
            .where(eq(jobsTable.id, jobId));
        } catch (error) {
          console.error(
            `[JobCriWorker]: Error processing job ${jobId}:`,
            error,
          );

          await db
            .update(jobsTable)
            .set({ status: "FAILED" })
            .where(eq(jobsTable.id, jobId));
        }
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

export const jobWatcherWorker = new Worker(
  "job-watcher",
  async () => {
    console.log(`[JobWatcherWorker]: Checking For New Running Jobs...`);
    await db.transaction(
      async (tx) => {
        const stmt = sql`
        SELECT id FROM ${jobsTable}
        WHERE ${jobsTable.status} = ${jobStatusEnumValues[2]}
        ORDER BY ${jobsTable.createdAt} ASC
        FOR UPDATE SKIP LOCKED
        LIMIT 1;
      `;

        const result = await tx.execute(stmt);
        const jobIds = result.rows.map((row) => row.id as string);


      },
      { accessMode: "read write", isolationLevel: "read committed" },
    );
  },
  {
    connection: {
      host: "127.0.0.1",
      port: 6379,
    },
  },
);
