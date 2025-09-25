import { Kafka, Producer } from 'kafkajs';
import { logger } from "../config/logger";

const {KAFKA_CLIENT_ID, KAFKA_BROKERS, KAFKA_TOPIC, DB_SELECT_SIZE} = process.env;

const kafkaBrokers = KAFKA_BROKERS || "";
const kafkaClientId = KAFKA_CLIENT_ID || "";

let kafkaInstance: Kafka | null = null;
let producer: Producer | null = null;

// Initialize kafka producer
export const initKafkaProducer = async (): Promise<void> => {
    if (producer) {
        logger.info('Kafka Producer already initialized');
        return;
    }

    kafkaInstance = new Kafka({
        clientId: kafkaClientId,
        brokers: kafkaBrokers.split(";")
    });

    producer = kafkaInstance.producer();

    await producer.connect();
    logger.info('Successfully Connected to Kafka Producer');
}


export const getKafkaProducer = (): Producer => {
    if (!producer) {
        throw new Error('Kafka producer not initialized. Call initKafkaProducer() first.');
    }
    return producer;
}


// Send messages to a specific topic
export const sendToKafkaTopic = async (topic: string, messages: { value: string }[]): Promise<void> => {
    const producer = getKafkaProducer();
    await producer.send({
        topic,
        messages,
    });
    logger.info(`Topic: ${topic} ; Messages: ${JSON.stringify(messages)}`);
}

// Stop producer activity 

export const stopKafkaProducer = async () => {
    if (producer) {
        try{
            await producer.disconnect();
            logger.info("[KAFKA PRODUCER] Disconnected.");
        }catch(err: any){
             logger.info(`[KAFKA PRODUCER] Error during disconnected: ${err.message}`);
        } finally {
            producer = null;
        }
      
    }
}