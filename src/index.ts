import dotenv from 'dotenv';
dotenv.config();

import {kafkaConnector} from "./helpers/kafka-connectors";
kafkaConnector().then();