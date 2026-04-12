import os
import logging
import bisect
import signal

from common import middleware, message_protocol, fruit_item

ID = int(os.environ["ID"])
MOM_HOST = os.environ["MOM_HOST"]
OUTPUT_QUEUE = os.environ["OUTPUT_QUEUE"]
SUM_AMOUNT = int(os.environ["SUM_AMOUNT"])
SUM_PREFIX = os.environ["SUM_PREFIX"]
AGGREGATION_AMOUNT = int(os.environ["AGGREGATION_AMOUNT"])
AGGREGATION_PREFIX = os.environ["AGGREGATION_PREFIX"]
TOP_SIZE = int(os.environ["TOP_SIZE"])


class AggregationFilter:
    def __init__(self):
        self.input_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, AGGREGATION_PREFIX, [f"{AGGREGATION_PREFIX}_{ID}"]
        )
        self.output_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, OUTPUT_QUEUE
        )

        self._fruit_top_per_client = {}
        self._eof_received_per_client = {}

        self._running = True

        signal.signal(signal.SIGTERM, self.handle_sigterm)

    def handle_sigterm(self, signum, frame):
        logging.info("Recieved SIGTERM signal")
        self._running = False
        self._stop_consuming_messages()

    def _stop_consuming_messages(self):
        logging.info("Stopping consuming messages")
        try:
            self.input_exchange.stop_consuming()
            self.output_queue.stop_consuming()
        except middleware.MessageMiddlewareDisconnectedError as e:
            logging.error(f"Error middleware disconnected: {e}")
        except Exception as e:
            logging.error(f"Error stopping consuming messages: {e}")

    def _process_data(self, client_id, fruit, amount):
        """
        Process a fruit data message. It will update the top of fruits for the client. 
        The top will be updated in a sorted way.
        """

        logging.info("Processing data message")
        if client_id not in self._fruit_top_per_client:
            self._fruit_top_per_client[client_id] = []
        fruit_top = self._fruit_top_per_client[client_id]
        for i in range(len(fruit_top)):
            if fruit_top[i].fruit == fruit:
                fruit_top[i] = fruit_top[i] + fruit_item.FruitItem(
                    fruit, amount
                )
                fruit_top.sort()
                self._fruit_top_per_client[client_id] = fruit_top
                return
        bisect.insort(fruit_top, fruit_item.FruitItem(fruit, amount))
        self._fruit_top_per_client[client_id] = fruit_top

    def _process_eof(self, client_id):
        """
        Process an EOF message. It will check if EOF messages were received from all sum nodes for the client, 
        and if so, it will send the top result to the output queue and clean the state of the client.
        """
        
        logging.info("Received EOF")

        if client_id not in self._eof_received_per_client:
            self._eof_received_per_client[client_id] = 0
        self._eof_received_per_client[client_id] += 1
        if self._eof_received_per_client[client_id] < SUM_AMOUNT:
            logging.info(f"Waiting for more EOF messages from client")
            return
        
        if client_id not in self._fruit_top_per_client:
            self._fruit_top_per_client[client_id] = []
        fruit_chunk = list(self._fruit_top_per_client[client_id][-TOP_SIZE:])
        fruit_chunk.reverse()
        fruit_top = list(
            map(
                lambda fruit_item: (fruit_item.fruit, fruit_item.amount),
                fruit_chunk,
            )
        )
        self.output_queue.send(message_protocol.internal.serialize(
                [message_protocol.internal.MsgType.FRUIT_TOP, client_id] + fruit_top
            )
        )

        del self._fruit_top_per_client[client_id]
        del self._eof_received_per_client[client_id]

    def _process_data_message(self, message, ack, nack):
        try:
            logging.info("Process message")
            fields = message_protocol.internal.deserialize(message)
            msg_type = fields[0]
            msg_fields = fields[1:]
            if msg_type == message_protocol.internal.MsgType.FRUIT_RECORD:
                self._process_data(*msg_fields)
            elif msg_type == message_protocol.internal.MsgType.END_OF_RECORDS:
                self._process_eof(*msg_fields)
            else:
                logging.error(f"Unknown message type: {msg_type}")
            ack()
        except middleware.MessageMiddlewareDisconnectedError as e:
            if self._running:
                logging.error(f"Connection with RabbitMQ server lost: {e}")
        except middleware.MessageMiddlewareMessageError as e:
            if self._running:
                logging.error(f"Error processing message: {e}")
        except Exception as e:
            if self._running:
                logging.error(f"Unexpected error: {e}")
                nack()
                self._stop_consuming_messages()

    def start(self):
        self.input_exchange.start_consuming(self._process_data_message)

        try:
            self.input_exchange.close()
            self.output_queue.close()
        except middleware.MessageMiddlewareCloseError as e:
            logging.error(f"Error closing RabbitMQ connections: {e}")

        if self._running:
            return 1
        return 0

def main():
    logging.basicConfig(level=logging.INFO)
    aggregation_filter = AggregationFilter()
    return aggregation_filter.start()


if __name__ == "__main__":
    main()
