import dotenv from 'dotenv';
dotenv.config();
import {logger} from "./config/logger";
import cron from "node-cron";
import {lifeCycle} from "./service/lifecycle";
import {reversedata} from "./service/reversedata";

const defaultCron = "00 17 * * *";
const reverseCron = "00 18 * * *";

// cron.schedule(process.env.CRON_LIFECYCLE || defaultCron, () => {
    lifeCycle().then();
// })

// cron.schedule(process.env.CRON_REVERSEDATA || reverseCron, () => {
    reversedata().then();
// })

process.on("uncaughtException", (err: Error) => {
    logger.error(`ERROR Stack trace ==> ${err.stack}`);
});