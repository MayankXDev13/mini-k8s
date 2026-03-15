import { pgTable, text, timestamp, uuid } from "drizzle-orm/pg-core";

export const jobsTable = pgTable("jobs", {
  id: uuid().primaryKey().defaultRandom(),
  image: text().notNull(),
  cmd: text().default(""),
  createdAt: timestamp("created_at").defaultNow().notNull(),
  updatedAt: timestamp("updated_at").$onUpdate(() => new Date()),
});
