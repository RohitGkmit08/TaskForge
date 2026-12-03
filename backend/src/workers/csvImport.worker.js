
require("dotenv").config();

const { Worker } = require("bullmq");

const connection = require("../config/redis");
const connectDB = require("../config/db");
const Job = require("../models/Job");
const { processCsvImport } = require("../services/csvImport.service");

async function startWorker() {
  // Establish MongoDB connection before processing jobs.
  await connectDB();

  const worker = new Worker(
    "csv-import-queue",

    async (job) => {
      const mongoJobId = job.data.mongoJobId;

      try {
        console.log("Worker picked up job:", job.id);

        // Retrieve the job and atomically mark it as PROCESSING.
        const mongoJob = await Job.findByIdAndUpdate(
          mongoJobId,
          {
            status: "PROCESSING",
            $inc: { attempts: 1 },
          },
          // Return the updated document instead of the original document.
          { returnDocument: "after" }
        );

        if (!mongoJob) {
          throw new Error(`Job not found in MongoDB: ${mongoJobId}`);
        }

        // Validate the CSV file path before starting the import.
        if (
          !mongoJob.payload ||
          typeof mongoJob.payload.filePath !== "string" ||
          mongoJob.payload.filePath.trim() === ""
        ) {
          throw new Error(
            `Job ${mongoJobId} is missing a valid payload.filePath`
          );
        }

        // Delegate CSV parsing, validation, batching and persistence.
        const result = await processCsvImport(
          mongoJob.payload.filePath,
          mongoJobId,
          mongoJob.payload.batchSize
        );

        // Store the import summary and mark the job as completed.
        await Job.findByIdAndUpdate(mongoJobId, {
          status: "COMPLETED",
          progress: 100,
          result,
          error: null,
        });

        return result;

      } catch (error) {
        // Persist failure details in MongoDB.
        await Job.findByIdAndUpdate(mongoJobId, {
          status: "FAILED",
          error: error.message,
        });

        // Rethrow so BullMQ knows the processor failed
        // and can apply its configured retry policy.
        throw error;
      }
    },

    {
      // Redis connection used by BullMQ to communicate with the queue.
      connection,
    }
  );

  worker.on("completed", (job, result) => {
    console.log(`Job ${job.id} completed`);
    console.log("Result:", result);
  });

  worker.on("failed", (job, error) => {
    console.error(`Job ${job?.id} failed:`, error.message);
  });

  worker.on("error", (error) => {
    console.error("Worker error:", error);
  });

  console.log("CSV Import Worker is listening...");
}

startWorker().catch((error) => {
  console.error("Worker startup failed:", error);
  process.exit(1);
});
