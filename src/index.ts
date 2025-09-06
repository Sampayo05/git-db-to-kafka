import dotenv from 'dotenv';
dotenv.config();
import {kafkaConnector} from "./helpers/kafka-connectors";
import {logger} from "./config/logger";

kafkaConnector().then();

process.on("uncaughtException", (err: Error) => {
    logger.error(`ERROR Stack trace ==> ${err.stack}`);
});