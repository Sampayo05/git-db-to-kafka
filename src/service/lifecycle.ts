import { logger } from "../config/logger";
import {poolDwh} from "../database/pool-dwh";
import moment from "moment";
import {initKafkaProducer, sendToKafkaTopic} from "../kafka/producer";

const {DB_SELECT_SIZE} = process.env;

const dbSelectSize = parseInt(DB_SELECT_SIZE || "1000");

let canProcess = true;
let offset = 0;

export const lifeCycle = async () => {
    await initKafkaProducer();
    const startDate: number = Date.now();
    const sqlSelectMsisdn: string = "SELECT msisdn FROM devbox.dtm_ext_srp_valdate WHERE new_validity_date IS NOT NULL AND update_row = 0 AND report_date = $1 ORDER BY msisdn OFFSET $2 LIMIT $3";

    while (canProcess) {
        try {
            const {rows, rowCount} = await poolDwh.query(sqlSelectMsisdn, [moment().format("YYYY-MM-DD"), offset, dbSelectSize]);
            logger.info(`Size of data retrieved; Offset: ${offset} ; dataSize: ${rowCount} ; [${(Date.now() - startDate) / 1000} s]`);
            for (const {msisdn} of rows) {
                await sendToKafkaTopic(process.env.KAFKA_TOPIC || "", [{
                    value: JSON.stringify({
                        operation: "lifecycle",
                        msisdn
                    })
                }])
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
}