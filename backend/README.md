# TaskForge Backend

A high-performance, asynchronous background job processing and stream data ingestion engine built with **Node.js**, **Express 5**, **MongoDB**, **Redis**, and **BullMQ**.

TaskForge decouples time-consuming, I/O-intensive workloads from the HTTP request-response cycle. It combines distributed queue orchestration with Node.js stream processing and async generators to ingest and validate large datasets efficiently with bounded memory consumption.

---

## Table of Contents

- [Architectural Overview](#architectural-overview)
- [Key Features](#key-features)
- [Tech Stack](#tech-stack)
- [System Architecture & Data Flow](#system-architecture--data-flow)
- [Project Directory Layout](#project-directory-layout)
- [Environment Configuration](#environment-configuration)
- [Installation & Getting Started](#installation--getting-started)
- [Running the Services](#running-the-services)
- [API Reference](#api-reference)
- [Data Models & Schema](#data-models--schema)
- [Streaming & Batch Ingestion Pipeline](#streaming--batch-ingestion-pipeline)
- [Validation Engine](#validation-engine)
- [Testing & Diagnostics](#testing--diagnostics)

---

## Architectural Overview

Traditional synchronous APIs block the HTTP server when performing heavy operations like parsing large CSV files, transforming records, and persisting them to a database. TaskForge addresses this using a decoupled dual-process model:

1. **API Server (`src/server.js`)**: An Express application responsible for accepting client requests, validating inputs, creating a persistent job record in MongoDB, and enqueuing tasks onto BullMQ.
2. **Background Worker (`src/workers/csvImport.worker.js`)**: An independent worker process backed by Redis that dequeues jobs, coordinates state transitions, processes records in memory-safe streams and batches, and persists results.

```
[ Client / Dashboard ]
         |
         | 1. POST /api/jobs (Payload)
         v
+------------------+     2. Persist Job (QUEUED)     +-------------------+
|  Express.js API  | -----------------------------> |      MongoDB      |
|  (src/server.js) |                                |  (Job & Records)  |
+------------------+                                +-------------------+
         |                                                    ^
         | 3. Add to "csv-import-queue"                       |
         v                                                    |
+------------------+                                          |
|  Redis / BullMQ  |                                          |
+------------------+                                          |
         |                                                    |
         | 4. Dequeue task                                    |
         v                                                    |
+------------------+     5. Update State (PROCESSING)         |
| Background Worker| -----------------------------------------+
| (Worker Process) |     6. Stream, Validate, Batch & Insert  |
+------------------+ -----------------------------------------+
                         7. Mark COMPLETED / FAILED
```

---

## Key Features

- **Asynchronous Task Delegation**: Enqueues background work into Redis-backed BullMQ queues, instantly returning job identifiers to API clients.
- **Dual-State Synchronization**: Bridges BullMQ jobs with MongoDB `Job` documents via shared IDs for end-to-end auditability and querying.
- **Memory-Safe Streaming Pipeline**: Reads input files chunk-by-chunk using Node.js readable streams and `csv-parser`, avoiding heap exhaustion even on large datasets.
- **Backpressure-Aware Async Generators**: Implements `validateRecords` and `createBatches` via `async function*` and `yield`, allowing consumers to pull data on demand.
- **Fail-Safe Record Validation**: Validates and normalizes records individually. Invalid rows trigger isolation callbacks without interrupting valid row ingestion.
- **Bulk Database Persistence**: Writes validated records to MongoDB in configurable chunk sizes using `insertMany()`.
- **Observable Lifecycle Tracking**: Tracks detailed state (`QUEUED`, `PROCESSING`, `COMPLETED`, `FAILED`), execution attempts, numeric progress (0–100%), and error traces.

---

## Tech Stack

| Layer | Technology | Details |
| :--- | :--- | :--- |
| **Runtime** | Node.js | ES6+ async/await, Streams, Async Generators |
| **Web Framework** | Express 5 | Fast, minimalist web framework (`v5.3.0`) |
| **Queue & Broker** | BullMQ & Redis | Redis-backed distributed task queue (`bullmq v6.5.3`, `ioredis v6.0.0`) |
| **Database & ODM** | MongoDB & Mongoose | Flexible document database & schema modeling (`mongoose v9.11.4`) |
| **CSV Parser** | csv-parser | High-performance, streaming CSV parser (`v3.2.1`) |
| **Environment** | dotenv | Environment variable loader (`v18.0.9`) |
| **Dev Tooling** | nodemon | Hot-reloading server runner (`v3.1.14`) |

---

## System Architecture & Data Flow

### Job Execution Lifecycle

```
[ POST /api/jobs ]
       │
       ▼
 [ Job.create() ] ──> Status: "QUEUED", progress: 0
       │
       ▼
 [ BullMQ.add() ] ──> Queued in Redis ("csv-import-queue", data: { mongoJobId })
       │
       ▼
[ Worker Dequeues ] ──> Fetch Job & set Status: "PROCESSING", attempts: attempts + 1
       │                Validate payload.filePath
       ▼
[ Stream Pipeline ] ──> fs.createReadStream -> csv-parser -> validateRecords -> createBatches -> persistBatch
       │
   ┌───┴────────────────────────┐
   │ Success                    │ Failure / Exception
   ▼                            ▼
[ Status: "COMPLETED" ]     [ Status: "FAILED" ]
[ progress: 100       ]     [ error: err.message ]
[ result: { ... }     ]     (rethrown to BullMQ)
```

### Queue & Worker Synchronization

- **Queue Dispatch (`src/services/jobService.js`)**: Creates the MongoDB `Job` document first, then enqueues `"process-csv-import"` on `csv-import-queue` with `{ mongoJobId: job._id.toString() }` and BullMQ option `{ jobId: job._id.toString() }`. If enqueueing fails, the MongoDB job is marked `"FAILED"` with `error.message` before rethrowing.
- **Worker Execution (`src/workers/csvImport.worker.js`)**: Connects to MongoDB and Redis (`maxRetriesPerRequest: null`), atomically updates the `Job` document to `"PROCESSING"` while incrementing `attempts`, validates `mongoJob.payload.filePath`, and runs `processCsvImport(filePath, mongoJobId, batchSize)`. On failure, it records `"FAILED"` and `error.message` in MongoDB and rethrows so BullMQ registers the failure and can apply retry policies.

---

## Project Directory Layout

```text
backend/
├── .env.example                          # Sample environment configuration template
├── package.json                          # Dependencies and script definitions
├── README.md                             # Backend system documentation
│
├── src/
│   ├── app.js                            # Express app configuration & middleware
│   ├── server.js                         # API server entrypoint (listens on PORT)
│   │
│   ├── config/
│   │   ├── db.js                         # Mongoose MongoDB connection handler
│   │   └── redis.js                      # ioredis client configuration for BullMQ
│   │
│   ├── controllers/
│   │   └── jobController.js              # Express handlers for /api/jobs endpoints
│   │
│   ├── models/
│   │   ├── Job.js                        # Job tracking schema (status, progress, payload)
│   │   └── ImportedRecord.js             # Schema for persisted imported CSV records
│   │
│   ├── queues/
│   │   └── csvImport.queue.js            # BullMQ Queue instance ("csv-import-queue")
│   │
│   ├── routes/
│   │   └── jobRoutes.js                  # Route definitions for job management
│   │
│   ├── services/
│   │   ├── jobService.js                 # Business logic for job creation & retrieval
│   │   └── csvImport.service.js          # Streaming, generator-based batching & persistence
│   │
│   ├── validator/
│   │   └── csvValidator.js               # Row-level validation and schema sanitization
│   │
│   ├── workers/
│   │   └── csvImport.worker.js           # BullMQ worker process executing background jobs
│   │
│   ├── sample.csv                        # Sample CSV dataset for stream testing
│   ├── sample-validation.csv             # Sample CSV containing valid and invalid rows
│   │
│   ├── test-csv-record-validator-unit.js # Unit test suite for row validator
│   ├── test-csv-stream-parsing.js        # Stream parser integration test
│   ├── test-csv-stream-batching.js       # Stream + batch generator integration test
│   └── test-e2e-csv-import-pipeline.js   # End-to-end integration test with MongoDB
│
├── inspect-queue.js                      # Diagnostic tool to inspect BullMQ jobs in Redis
├── test-queue-connection.js              # Diagnostic script to verify Redis/BullMQ connection
├── test-batch-generator.js               # Generator unit test with mock data
├── test-csv-validation-and-batching.js   # Stream validation & batching test
├── test-persist-batch-mongodb.js         # Mongo persistence test
│
└── [educational stream labs]/            # Core stream mechanics demonstrations
    ├── streams.js                        # Readable stream & chunk events
    ├── pipe.js                           # Readable.pipe(writable)
    ├── backpressure.js                   # Backpressure handling with pause() & resume()
    ├── transform.js                      # Transform streams with stream.pipeline
    └── chain-transform.js                # Chained transformations
```

---

## Environment Configuration

Create a `.env` file in the `backend/` directory using `.env.example` as a template:

```bash
cp .env.example .env
```

### Configuration Variables

| Variable | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `PORT` | Number | `5001` | HTTP port for the Express API server |
| `NODE_ENV` | String | `development` | Runtime environment (`development`, `production`) |
| `MONGO_URI` | String | `mongodb://localhost:27017/taskforge` | MongoDB connection string |
| `REDIS_HOST` | String | `127.0.0.1` | Redis server hostname |
| `REDIS_PORT` | Number | `6379` | Redis server port |
| `REDIS_PASSWORD` | String | _(empty)_ | Defined in `.env.example` (not currently read by `src/config/redis.js`) |

---

## Installation & Getting Started

### Prerequisites

Ensure the following dependencies are installed and running on your system:
- **Node.js**: v18.0.0 or higher
- **MongoDB**: v6.0 or higher running locally or accessible via MongoDB Atlas
- **Redis**: v6.0 or higher running locally (e.g. `redis-server`) or via Docker:

```bash
# Optional: Start Redis using Docker
docker run -d --name taskforge-redis -p 6379:6379 redis:7-alpine
```

### Installation

Navigate to the `backend/` directory and install project dependencies:

```bash
cd backend
npm install
```

---

## Running the Services

TaskForge operates with two processes: the HTTP API server and the background worker.

### 1. Start the API Server

For development with hot-reload via nodemon:
```bash
npm run dev
```

For production mode:
```bash
npm start
```
*The server will initialize MongoDB and listen on `http://localhost:5001` (or your configured `PORT`).*

### 2. Start the Background Worker

Run the worker in a separate terminal window:
```bash
npm run worker
```
*The worker connects to MongoDB and Redis, listening for jobs on the `csv-import-queue`.*

---

## API Reference

Base URL: `http://localhost:5001`

### 1. Health Check

Verifies that the Express API server is running and reports process uptime.

- **URL**: `GET /health`

#### Responses
- **200 OK**:
```json
{
  "status": "ok",
  "uptime": 12.345,
  "timestamp": "2026-12-04T04:49:33.000Z"
}
```

---

### 2. Submit a New Job

Submits a background task for asynchronous execution.

- **URL**: `POST /api/jobs`
- **Headers**: `Content-Type: application/json`
- **Body**:

```json
{
  "type": "CSV_IMPORT",
  "payload": {
    "filePath": "/absolute/path/to/users.csv",
    "batchSize": 100
  }
}
```

#### Request Validation Rules
- `type` is required and must match supported job types (`CSV_IMPORT`).
- `payload` is required and must be an object (not an array or scalar).
- `payload.filePath` is required and must be a non-empty string (trimmed before storage).
- `payload.batchSize` is optional (defaults to `100`) and, when provided, must be a positive integer.

#### Responses
- **201 Created**: Job created and enqueued.
```json
{
  "job": {
    "_id": "674512f458d9a2417e2e8a10",
    "type": "CSV_IMPORT",
    "status": "QUEUED",
    "payload": {
      "filePath": "/absolute/path/to/users.csv",
      "batchSize": 100
    },
    "progress": 0,
    "attempts": 0,
    "result": null,
    "error": null,
    "createdAt": "2026-11-29T18:00:00.000Z",
    "updatedAt": "2026-11-29T18:00:00.000Z"
  }
}
```
- **400 Bad Request**: Missing or malformed parameters, invalid `CSV_IMPORT` payload fields, or Mongoose `ValidationError` (e.g., unsupported `type`).
```json
{
  "message": "type and a valid payload object are required"
}
```
```json
{
  "message": "payload.filePath must be a non-empty string"
}
```
```json
{
  "message": "payload.batchSize must be a positive integer"
}
```
- **500 Internal Server Error**: Unexpected server or queue dispatch failure. *(If BullMQ enqueueing fails, the MongoDB `Job` record is updated to `status: "FAILED"` with the error message).*
```json
{
  "message": "Internal server error"
}
```

---

### 3. Get Job Details & Status

Retrieves the current execution status, progress, and result of a job.

- **URL**: `GET /api/jobs/:id`
- **URL Parameters**: `id` - Valid MongoDB ObjectId

#### Responses
- **200 OK**:
```json
{
  "job": {
    "_id": "674512f458d9a2417e2e8a10",
    "type": "CSV_IMPORT",
    "status": "COMPLETED",
    "payload": {
      "filePath": "/absolute/path/to/users.csv",
      "batchSize": 100
    },
    "progress": 100,
    "attempts": 1,
    "result": {
      "totalRecords": 5,
      "validRecords": 4,
      "invalidRecords": 1,
      "batchesProcessed": 1
    },
    "error": null,
    "createdAt": "2026-11-29T18:00:00.000Z",
    "updatedAt": "2026-11-29T18:00:05.000Z"
  }
}
```
- **400 Bad Request**: Invalid MongoDB ObjectId format.
```json
{
  "message": "Invalid job ID"
}
```
- **404 Not Found**: Job does not exist.
```json
{
  "message": "Job not found"
}
```

---

## Data Models & Schema

### `Job` Model (`src/models/Job.js`)

Tracks the full lifecycle of an asynchronous job.

| Field | Type | Required | Default | Details |
| :--- | :--- | :--- | :--- | :--- |
| `type` | String | Yes | — | Enum: `["CSV_IMPORT"]` |
| `status` | String | Yes | `"QUEUED"` | Enum: `["QUEUED", "PROCESSING", "COMPLETED", "FAILED"]` |
| `payload` | Mixed | Yes | — | Arbitrary input parameters required for task execution |
| `progress` | Number | No | `0` | Numeric progress indicator (`0` to `100`) |
| `attempts` | Number | No | `0` | Execution attempt counter (increments on worker pickup) |
| `result` | Mixed | No | `null` | Task completion summary or output data |
| `error` | String | No | `null` | Error message captured on execution failure |
| `createdAt` | Date | Auto | Current Time | Managed by Mongoose `timestamps: true` |
| `updatedAt` | Date | Auto | Current Time | Managed by Mongoose `timestamps: true` |

### `ImportedRecord` Model (`src/models/ImportedRecord.js`)

Stores individually validated records persisted during a CSV import job.

| Field | Type | Required | Details |
| :--- | :--- | :--- | :--- |
| `jobId` | ObjectId | Yes | Reference to parent `Job` document |
| `name` | String | Yes | Trimmed record name |
| `age` | Number | Yes | Validated integer age (1–120) |
| `city` | String | Yes | Trimmed city string |

*(Configured with `versionKey: false` for optimized bulk insertions).*

---

## Streaming & Batch Ingestion Pipeline

The CSV processing module (`src/services/csvImport.service.js`) is engineered to process arbitrarily large files with a constant, bounded memory footprint.

```
[ Disk File ] 
      │ (fs.createReadStream)
      ▼
[ csv-parser Transform Stream ]
      │ (emits row objects)
      ▼
[ validateRecords(records, onInvalidRecord) ]  <-- async generator (pauses/yields valid rows)
      │ (yields clean records)
      ▼
[ createBatches(records, batchSize) ]          <-- async generator (yields batches of size N)
      │ (yields [ record1, record2 ])
      ▼
[ persistBatch(batch, jobId) ]                 <-- ImportedRecord.insertMany(documents)
```

### Async Generator Mechanics

1. **`validateRecords(records, onInvalidRecord)`**:
   - Consumes row objects from the parser using `for await (const record of records)`.
   - Runs `validateAndTransformRecord(record)`.
   - Bad records trigger `onInvalidRecord()` callback and are skipped (`continue`).
   - Clean, transformed records are yielded down the pipeline.
2. **`createBatches(records, batchSize = 2)`**:
   - Collects records up to `batchSize`.
   - Yields the batch array and freezes execution until the caller finishes database insertion.
   - Flushes remaining leftover records once the stream ends.
3. **`persistBatch(batch, jobId)`**:
   - Attaches `jobId` to every record in the batch.
   - Executes `ImportedRecord.insertMany(documents)` in a single database round-trip.
4. **`processCsvImport(filePath, jobId, batchSize = 2)`**:
   - Orchestrates the full pipeline, managing stream error forwarding via `readable.on("error", err => parser.destroy(err))`.
   - Returns a comprehensive summary: `{ totalRecords, validRecords, invalidRecords, batchesProcessed }`.

---

## Validation Engine

Located in `src/validator/csvValidator.js`, the row validator ensures only clean, type-safe data enters MongoDB:

- **`name`**: Must be a non-empty string after whitespace trimming.
- **`age`**: Must be convertible to an integer (`/^-?\d+$/`), strictly between `1` and `120`.
- **`city`**: Must be a non-empty string after whitespace trimming.

```javascript
const { validateAndTransformRecord } = require("./validator/csvValidator");

const result = validateAndTransformRecord({ name: " Alice ", age: "25", city: "Delhi" });
// Output:
// {
//   valid: true,
//   data: { name: "Alice", age: 25, city: "Delhi" },
//   errors: []
// }
```

When validation fails, all offending fields are returned with actionable error messages without crashing the ingestion flow:

```javascript
{
  valid: false,
  data: null,
  errors: [
    { field: "age", message: "Age must be between 1 and 120" }
  ]
}
```

---

## Testing & Diagnostics

The backend includes specialized test scripts and diagnostics to verify components in isolation:

### Diagnostic Scripts

- **Test Redis & BullMQ Queue Connection**:
  ```bash
  node test-queue-connection.js
  ```
- **Inspect Queued Job in BullMQ**:
  ```bash
  node inspect-queue.js
  ```

### Unit & Pipeline Tests

- **Run CSV Record Validator Unit Tests**:
  ```bash
  node src/test-csv-record-validator-unit.js
  ```
- **Test In-Memory Batch Generator**:
  ```bash
  node test-batch-generator.js
  ```
- **Test Stream Parsing with csv-parser**:
  ```bash
  node src/test-csv-stream-parsing.js
  ```
- **Test Stream Validation & Batching Flow**:
  ```bash
  node test-csv-validation-and-batching.js
  ```
- **Test Batch Persistence to MongoDB**:
  ```bash
  node test-persist-batch-mongodb.js
  ```
- **Run End-to-End CSV Import Pipeline (with DB insertion & verification)**:
  ```bash
  node src/test-e2e-csv-import-pipeline.js
  ```

### Stream Fundamentals Labs
The root directory also includes foundational scripts demonstrating core Node.js stream mechanics:
- `streams.js`: Readable streams, chunk buffers, and high water marks.
- `pipe.js`: Basic stream piping between read and write streams.
- `backpressure.js`: Manual backpressure management (`write() === false`, `pause()`, `drain`, `resume()`).
- `transform.js` & `chain-transform.js`: Stream transforms and chained pipelines using `stream.pipeline`.
