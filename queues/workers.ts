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
    console.log(`[JobDispatcher]: Checking for submitted jobs`);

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

      console.log(`[JobDispatcher]: Found ${jobIds.length} jobs`, jobIds);

      if (jobIds.length > 0) {
        await tx
          .update(jobsTable)
          .set({ status: "RUNNABLE" })
          .where(inArray(jobsTable.id, jobIds));

        console.log(`[JobDispatcher]: Jobs moved to RUNNABLE`);
      }
    });
  },
  {
    connection: { host: "127.0.0.1", port: 6379 },
  },
);

export const jobCriWorker = new Worker(
  "job-cri",
  async () => {
    console.log(`[JobCriWorker]: Checking for RUNNABLE jobs`);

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
      const jobIds = result.rows.map((row) => row.id as string);

      if (jobIds.length === 0) {
        console.log(`[JobCriWorker]: No runnable jobs`);
        return;
      }

      await tx
        .update(jobsTable)
        .set({ status: "RUNNING" })
        .where(inArray(jobsTable.id, jobIds));

      for (const jobId of jobIds) {
        console.log(`[JobCriWorker]: Processing job ${jobId}`);

        const [job] = await tx
          .select()
          .from(jobsTable)
          .where(eq(jobsTable.id, jobId));

        if (!job) {
          console.warn(`[JobCriWorker]: Job ${jobId} not found`);
          continue;
        }

        const imageRef = `${job.image}:latest`;

        try {
          const existingImages = await docker.listImages({
            filters: { reference: [imageRef] },
          });

          if (existingImages.length === 0) {
            console.log(`[JobCriWorker]: Pulling image ${imageRef}`);
            await pullImage(docker, imageRef);
          }

          console.log(`[JobCriWorker]: Creating container`);

          const container = await docker.createContainer({
            Image: imageRef,
            Tty: false,
            Cmd: job.cmd?.split(" ") ?? [],
            HostConfig: {
              AutoRemove: false,
            },
          });

          await container.start();

          console.log(`[JobCriWorker]: Container started (${container.id})`);

          await tx
            .update(jobsTable)
            .set({
              status: "RUNNING",
              containerId: container.id,
            })
            .where(eq(jobsTable.id, jobId));
        } catch (error) {
          console.error(`[JobCriWorker]: Error processing job`, error);

          await tx
            .update(jobsTable)
            .set({ status: "FAILED" })
            .where(eq(jobsTable.id, jobId));
        }
      }
    });
  },
  {
    connection: { host: "127.0.0.1", port: 6379 },
  },
);

export const jobWatcherWorker = new Worker(
  "job-watcher",
  async () => {
    console.log(`[JobWatcherWorker]: Checking running jobs`);

    await db.transaction(async (tx) => {
      const stmt = sql`
        SELECT id
        FROM ${jobsTable}
        WHERE ${jobsTable.status} = ${jobStatusEnumValues[2]}
        ORDER BY ${jobsTable.createdAt} ASC
        FOR UPDATE SKIP LOCKED
        LIMIT 1;
      `;

      const result = await tx.execute(stmt);
      const jobIds = result.rows.map((row) => row.id as string);

      for (const jobId of jobIds) {
        console.log(`[JobWatcherWorker]: Inspecting job ${jobId}`);

        const [job] = await tx
          .select()
          .from(jobsTable)
          .where(eq(jobsTable.id, jobId));

        if (!job?.containerId) continue;

        try {
          const container = docker.getContainer(job.containerId);
          const containerStatus = await container.inspect();

          const state = containerStatus.State.Status;
          const exitCode = containerStatus.State.ExitCode;

          console.log(`[JobWatcherWorker]: Container state = ${state}`);

          if (state === "exited") {
            const finalStatus = exitCode === 0 ? "SUCCEEDED" : "FAILED";

            await tx
              .update(jobsTable)
              .set({
                status: finalStatus,
                containerId: null,
              })
              .where(eq(jobsTable.id, jobId));

            console.log(
              `[JobWatcherWorker]: Job ${jobId} finished with ${finalStatus}`,
            );

            await container.remove();
          }
        } catch (error) {
          console.error(
            `[JobWatcherWorker]: Error inspecting container`,
            error,
          );
        }
      }
    });
  },
  {
    connection: { host: "127.0.0.1", port: 6379 },
  },
);
