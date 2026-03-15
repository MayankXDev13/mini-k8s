import express from "express";
import type { Application, Request, Response } from "express";
import { db } from "./db/db.js";
import { jobsTable } from "./db/schema.js";

const app: Application = express();
const PORT = 8000;

app.use(express.json());

app.get("/", async (req: Request, res: Response) => {
  return res.json({ message: "Server is up and Running" });
});

app.post("/job", async (req: Request, res: Response) => {
  const { image, cmd = null } = req.body;

  if (!image) {
    return res.status(400).json({ message: "Image is required" });
  }

  try {
    const [insertJob] = await db
      .insert(jobsTable)
      .values({
        image: image,
        cmd: cmd,
      })
      .returning({ id: jobsTable.id });

    return res.json({ jobId: insertJob?.id });
  } catch (error) {
    console.log(error);
    return res.status(500).json({ message: "Failed to create job" });
  }
});

app.listen(PORT, () => {
  console.log(`Server running on http://localhost:${PORT}`);
});
