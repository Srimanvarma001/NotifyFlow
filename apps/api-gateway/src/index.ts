import express from "express";
import cors from "cors";
import dotenv from "dotenv";
import { notifyRouter } from "./routes/notify";
import { statusRouter } from "./routes/status";

dotenv.config();

const app = express();
app.use(cors());
app.use(express.json());

app.use("/notify", notifyRouter);
app.use("/notifications", statusRouter);

app.get("/health", (_req, res) => res.json({ status: "ok" }));

const PORT = process.env.PORT ?? 3001;
app.listen(PORT, () => console.log(`API Gateway running on port ${PORT}`));