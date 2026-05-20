// SIMPLE QUEUE
import Bull from "bull";
import dotenv from "dotenv";
import { setTimeout } from "timers/promises";
import express from "express";
import { createBullBoard } from "@bull-board/api";
import { BullAdapter } from "@bull-board/api/bullAdapter.js";
import { ExpressAdapter } from "@bull-board/express";

dotenv.config();
const { REDIS_HOST, REDIS_PORT, REDIS_PASSWORD } = process.env;

// Queue configuration with Redis and Rate Limiter
const queueOptions = {
  redis: { 
    host: REDIS_HOST, 
    port: REDIS_PORT, 
    password: REDIS_PASSWORD, 
    maxRetriesPerRequest: null // Prevents app crash when Redis is offline, allowing it to wait for Redis
  },
  limiter: {
    max: 1,      // Max 1 job processed
    duration: 1000 // per 1000 milliseconds
  }
};

// DEFINE QUEUE
const burgerQueue = new Bull("burger", queueOptions);

// Setup Bull Board
const serverAdapter = new ExpressAdapter();
serverAdapter.setBasePath("/admin/queues");

createBullBoard({
  queues: [new BullAdapter(burgerQueue)],
  serverAdapter: serverAdapter,
});

// Setup Express Server
const app = express();

// Set Bull Board route
app.use("/admin/queues", serverAdapter.getRouter());

// Redirect root URL to Bull Board
app.get("/", (req, res) => {
  res.redirect("/admin/queues");
});

// REGISTER PROCESSER
burgerQueue.process(async (payload, done) => {
  try {
    // STEP 1
    payload.log("Preparing the burger!");
    payload.progress(20);
    await setTimeout(5000);

    // STEP 2
    if (Math.random() < 0.5) {
      throw new Error("Adding the cheese 🧀 failed!");
    }
    payload.log("Adding the cheese 🧀");
    payload.progress(40);
    await setTimeout(5000);

    // STEP 3
    payload.log("Adding the toppings 🥑🥓🍄");
    payload.progress(60);
    await setTimeout(5000);

    // STEP 4
    payload.log("Grilling the burger 🍔");
    payload.progress(80);
    await setTimeout(5000);

    // STEP 5
    payload.log("Burger ready! 🍔");
    payload.progress(100);
    done();
  } catch (error) {
    done(error);
  }

});

// Add event listeners to monitor Redis connection and Job states
burgerQueue.on("error", (error) => {
  console.error("❌ Queue connection error (is Redis running?):", error.message);
});

burgerQueue.on("active", (job) => {
  console.log(`⏳ Job ${job.id} starts processing: "${job.data.burger}"`);
});

burgerQueue.on("completed", (job) => {
  console.log(`✅ Job ${job.id} completed successfully!`);
});

burgerQueue.on("failed", (job, err) => {
  console.error(`❌ Job ${job.id} failed:`, err.message);
});

// ADD JOB TO QUEUE
const addJob = async () => {
  const promises = [...Array(10)].map(async (_, i) => {
    try {
      const job = await burgerQueue.add({
        burger: `Phileas Fogg special burger #${i + 1} 🍔`,
        cheese: "cheddar 🧀",
        toppings: ["avocado 🥑", "extra bacon 🥓", "fresh mushroom 🍄"],
      });
      console.log(`📥 Job added to queue! Job ID: ${job.id}`);
    } catch (error) {
      console.error("❌ Failed to add job to queue:", error.message);
    }
  });

  await Promise.all(promises);
};

addJob();

// Start listening on Port 3000
const PORT = 3000;
app.listen(PORT, () => {
  console.log(`🚀 Server is running on http://localhost:${PORT}`);
  console.log(`📊 Bull Board dashboard available at http://localhost:${PORT}/admin/queues`);
});