from datetime import datetime
import json
import logging
import os

from confluent_kafka import (
    Consumer,
    Producer,
)
import psycopg2
from psycopg2 import sql


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('/app/logs/service.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
SCORING_TOPIC = os.getenv("KAFKA_SCORING_TOPIC", "scoring")

POSTGRES_DB = os.getenv("POSTGRES_DB", "my_db")
POSTGRES_USER = os.getenv("POSTGRES_USER", "admin")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "admin")
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")

add_record_to_table_query_template = """
INSERT INTO scores (
    transaction_id,
    timestamp,
    score,
    fraud_flag
) VALUES (%s, %s, %s, %s);
"""


class ProcessingServer:
    def __init__(self):
        self.consumer_config = {
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
            'group.id': 'scores-saver',
            'auto.offset.reset': 'latest',  # Если я правильно понял, то это подразумевает, что при разрыве подключения скипнутся какие-то сообщения и обработка продолжится с самых свежих, думаю подходящая логика здесь
        }
        self.producer_config = {
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        }
        self.consumer = Consumer(self.consumer_config)
        self.consumer.subscribe([SCORING_TOPIC])
        self.producer = Producer(self.producer_config)


    def process_messages(self):
        while True:
            msg = self.consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                logger.error(f"Kafka error: {msg.error()}")
                continue
            try:
                data = json.loads(msg.value().decode('utf-8'))[0]
                timestamp = int(datetime.now().timestamp())
                conn = psycopg2.connect(
                    user=POSTGRES_USER,
                    password=POSTGRES_PASSWORD,
                    host=POSTGRES_HOST,
                    port=POSTGRES_PORT,
                    dbname=POSTGRES_DB,
                )
                logger.info(f"Saving record:\ntransaction_id:\t{data['transaction_id']},\ntimestamp:\t{timestamp},\nscores:\t{data['score']},\nfraud_flag:\t{data['fraud_flag']}")
                try:
                    with conn.cursor() as cursor:
                        cursor.execute(
                            sql.SQL(add_record_to_table_query_template),
                            (data['transaction_id'], timestamp, data['score'], data['fraud_flag'])
                        )
                        conn.commit()
                        logger.info("Record successfully saved")
                except Exception as e:
                    conn.rollback()
                    logger.error(f"Error writing to table: {e}")
                finally:
                    conn.close()
            except Exception as e:
                logger.error(f"Error processing message: {e}")


if __name__ == "__main__":
    logger.info('Starting Kafka Fraud Scores Saver...')    
    service = ProcessingServer()
    try:
        service.process_messages()
    except KeyboardInterrupt:
        logger.info('Service stopped by user')
