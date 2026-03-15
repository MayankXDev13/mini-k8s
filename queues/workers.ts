import { Worker } from "bullmq";
import { db } from "../db/db.js";
import { jobsTable, jobStatusEnumValues } from "../db/schema.js";
import { sql } from "drizzle-orm";

export const jobDispatchWorker = new Worker("job-dispatcher", async () => {
  console.log(`[JobDispatcher]: Checking For New Submitted Jobs...`);

  await db.transaction(async (tx) => {
    const stmt = sql`
            SELECT 
                id 
            FROM ${jobsTable}
            WHERE ${jobsTable.status} = ${jobStatusEnumValues[0]}
            ORDER BY ${jobsTable.createdAt} ASC
            FOR UPDATE SKIP LOCKED
            LIMIT 5;
        `;

    const result = await tx.execute(stmt);
    const jobIds = result.rows.map((row) => row.id);

    console.log(
      `[JobDispatcher]: Found ${jobIds.length} Jobs In Submitted State`,
      jobIds,
    );

    // TODO: Check if compute is available

    if (jobIds.length > 0) {
      console.log(
        `[JobDispatcher]: Moving ${jobIds.length} Jobs To Runnable State`,
      );
    }
  });
});
