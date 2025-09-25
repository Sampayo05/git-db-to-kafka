import { logger } from "../config/logger";
import {poolDwh} from "../database/pool-dwh";
import moment from "moment";
import { initKafkaProducer, sendToKafkaTopic, stopKafkaProducer } from "../kafka/producer";

const { DB_SELECT_SIZE } = process.env;
const dbSelectSize = parseInt(DB_SELECT_SIZE || "1000");

let canProcess = true;
let offset = 0;

export const reversedata = async (): Promise<void> => {
  await initKafkaProducer();
  const startDate: number = Date.now();

  const sqlSelectReverse: string = `SELECT mobile FROM RembourseData WHERE status = -1 AND reportDate = $1 AND reportId BETWEEN $2 AND $3 ORDER BY reportId OFFSET $4 LIMIT $5`;

  while (canProcess) {
    try {
      // Query the database
      const result = await poolDwh.query(sqlSelectReverse, [
        moment().format("YYYY-MM-DD"),
        1,
        999999,
        offset,
        dbSelectSize,
      ]);

      // Safely get rowCount as number
      const rows = result.rows;
      const rowCount: number = result.rowCount ?? 0;

      logger.info(
        `Size of data retrieved; Offset: ${offset} ; dataSize: ${rowCount} ; [${(Date.now() - startDate) / 1000} s]`
      );

      for (const { mobile } of rows) {
        const now = new Date();

        // Daily cutoff time: after 19:45 stop processing
        if (now.getHours() > 19 || (now.getHours() === 19 && now.getMinutes() > 45)) {
          logger.info("Daily cutoff reached, stopping reverse producer.");
          await stopKafkaProducer();
          return;
        }

        await sendToKafkaTopic(process.env.KAFKA_TOPIC_REVERSE || "", [
          {
            value: JSON.stringify({
              operation: "reversedata",
              mobile,
            }),
          },
        ]);
      }

      // Update offset or stop processing
      if (rowCount < dbSelectSize) {
        canProcess = false;
      } else {
        offset = offset + dbSelectSize;
      }
    } catch (e: any) {
      logger.error(
        `Exception ; ${e.stack} ; [${(Date.now() - startDate) / 1000} s]`
      );
      canProcess = false;
    }
  }

  logger.info(
    "+++++++++++++++++++++++++ Successfully Finished Processing Reverse Data +++++++++++++++++++++++++"
  );
  await stopKafkaProducer();
};
