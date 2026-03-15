import { pgTable, text, timestamp, uuid, pgEnum } from "drizzle-orm/pg-core";

export const jobStatusEnum = pgEnum("job_status_enum", ["SUBMITTED", "RUNNABLE", "RUNNING", "SUCCEEDED", "FAILED"]);

export const jobStatusEnumValues = jobStatusEnum.enumValues

export const jobsTable = pgTable("jobs", {
  id: uuid().primaryKey().defaultRandom(),
  image: text().notNull(),
  cmd: text().default(""),
  containerId: text("container_id"),
  status: jobStatusEnum("status").default("SUBMITTED").notNull(),
  createdAt: timestamp("created_at").defaultNow().notNull(),
  updatedAt: timestamp("updated_at").$onUpdate(() => new Date()),
});
