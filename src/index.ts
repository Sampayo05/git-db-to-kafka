import dotenv from 'dotenv';
dotenv.config();
import {logger} from "./config/logger";
import cron from "node-cron";
import {lifeCycle} from "./service/lifecycle";

const defaultCron = "00 17 * * *";

// cron.schedule(process.env.CRON_LIFECYCLE || defaultCron, () => {
    lifeCycle().then();
// })

process.on("uncaughtException", (err: Error) => {
    logger.error(`ERROR Stack trace ==> ${err.stack}`);
});