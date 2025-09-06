import { Kafka, Producer } from "kafkajs";
import { logger } from "../config/logger";
import {poolDwh} from "../database/pool-dwh";
import moment from "moment";

const {KAFKA_CLIENT_ID, KAFKA_BROKERS, KAFKA_TOPIC, DB_SELECT_SIZE} = process.env;

const dbSelectSize = parseInt(DB_SELECT_SIZE || "1000");
const kafkaBrokers = KAFKA_BROKERS || "";
const kafkaClientId = KAFKA_CLIENT_ID || "";

const kafka = new Kafka({
    clientId: kafkaClientId,
    brokers: kafkaBrokers.split(";")
});
const producer = kafka.producer();

let canProcess = true;
let offset = 0;

export async function kafkaConnector(): Promise<void> {
    const startDate = Date.now();
    const sqlSelectMsisdn = "SELECT msisdn FROM devbox.dtm_ext_srp_valdate WHERE new_validity_date IS NOT NULL AND update_row = 0 AND report_date = $1 ORDER BY msisdn OFFSET $2 LIMIT $3";

    producer.connect().then(async (r) => {
        logger.info("------------------------- Successfully Connected to Kafka Producer -------------------------");
        while (canProcess) {
            try {
                const {rows, rowCount} = await poolDwh.query(sqlSelectMsisdn, [moment().format("YYYY-MM-DD"), offset, dbSelectSize]);
                logger.info(`Size of data retrieved; Offset: ${offset} ; dataSize: ${rowCount} ; [${(Date.now() - startDate) / 1000} s]`);
                for (const {msisdn} of rows) {
                    // Send msisdn to kafka
                    await producer.send({
                        topic: process.env.KAFKA_TOPIC || "",
                        messages: [{ value: JSON.stringify({
                                operation: "lifecycle",
                                msisdn
                            }) }]
                    });
                }
                if (rowCount < dbSelectSize) {
                    canProcess = false;
                } else {
                    offset = offset + dbSelectSize;
                }
            } catch (e: any) {
                logger.error(`Exception ; ${e.stack} ; [${(Date.now() - startDate) / 1000} s]`);
            }
        }
        logger.info("+++++++++++++++++++++++++ Successfully Finished Processing +++++++++++++++++++++++++");
    })
}