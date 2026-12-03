const Job = require("../models/Job");
const csvImportQueue = require("../queues/csvImport.queue");

async function createJob(data) {
  // Step 1: Create the job record in MongoDB
  const job = await Job.create({
    type: data.type,
    payload: data.payload,
  });

  try {
    // Step 2: Adding a job to BullMQ. 
    // It takes 3 arguments - name of the job, data the worker will receive, Configuration for the queued job
    await csvImportQueue.add(
      "process-csv-import",
      // mongoJobId -> we have 2 separate systems here, MongoDB and BullMQ. Pass MongoDB's _id so the worker can retrieve the Job document.
      { mongoJobId: job._id.toString() },
      // jobId -> This gives the BullMQ job a predictable ID corresponding to the MongoDB record.
      { jobId: job._id.toString() }
    );
  } catch (error) {
    // Step 3: Mark the MongoDB job as failed if enqueueing fails
    await Job.findByIdAndUpdate(job._id, {
      status: "FAILED",
      error: error.message,
    });

    throw error;
  }

  return job;
}

async function getJobById(id) {
  return Job.findById(id);
}

module.exports = {
  createJob,
  getJobById,
};
