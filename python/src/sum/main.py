import os
import logging
import threading
import queue
import signal
import hashlib

from common import middleware, message_protocol, fruit_item

ID = int(os.environ["ID"])
MOM_HOST = os.environ["MOM_HOST"]
INPUT_QUEUE = os.environ["INPUT_QUEUE"]
SUM_AMOUNT = int(os.environ["SUM_AMOUNT"])
SUM_PREFIX = os.environ["SUM_PREFIX"]
SUM_CONTROL_EXCHANGE = "SUM_CONTROL_EXCHANGE"
AGGREGATION_AMOUNT = int(os.environ["AGGREGATION_AMOUNT"])
AGGREGATION_PREFIX = os.environ["AGGREGATION_PREFIX"]

class SumFilter:
    def __init__(self):
        self.input_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, INPUT_QUEUE
        )
        self.sum_control_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, SUM_CONTROL_EXCHANGE, [SUM_PREFIX]
        )
        self.data_output_exchanges = []
        for i in range(AGGREGATION_AMOUNT):
            data_output_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
                MOM_HOST, AGGREGATION_PREFIX, [f"{AGGREGATION_PREFIX}_{i}"]
            )
            self.data_output_exchanges.append(data_output_exchange)

        self._amount_by_fruit_per_client = {} # Dictionary that maps each client to a dictionary that maps each fruit to its FruitItem.
        self._aggregators_routing_table = {} # Dictionary that maps each fruit to a dictionary that maps each client to an aggregator ID.
        self._lock_shared_state = threading.Lock()

        self._sender_working_queue = queue.Queue()

        self._running = True

        signal.signal(signal.SIGTERM, self.handle_sigterm)

    def handle_sigterm(self, signum, frame):
        logging.info("Recieved SIGTERM signal")
        self._running = False
        self._stop_consuming_messages()
        self._sender_working_queue.put(None)

    def _stop_consuming_messages(self):
        logging.info("Stopping consuming messages")
        try: 
            self.input_queue.stop_consuming()
            self.sum_control_exchange.stop_consuming()
            for data_output_exchange in self.data_output_exchanges:
                data_output_exchange.stop_consuming()
        except middleware.MessageMiddlewareDisconnectedError as e:
            logging.error(f"Error middleware disconnected: {e}")
        except Exception as e:
            logging.error(f"Error stopping consuming messages: {e}")

    def _process_data(self, client_id, fruit, amount):
        """
        Process a fruit data message. It will route the fruit to an aggregator and update the 
        sum of the fruit for the client.
        """

        logging.info(f"Process data")

        self._route_fruit(client_id, fruit)

        if client_id not in self._amount_by_fruit_per_client:
            self._amount_by_fruit_per_client[client_id] = {}
        amount_by_fruit = self._amount_by_fruit_per_client[client_id]

        amount_by_fruit[fruit] = amount_by_fruit.get(
            fruit, fruit_item.FruitItem(fruit, 0)
        ) + fruit_item.FruitItem(fruit, int(amount))

    def _route_fruit(self, client_id, fruit):
        """
        Assign (client_id, fruit) to an aggregator using consistent hashing.
        Ensures:
        - deterministic across sum nodes
        - uniform distribution of fruits to aggregators
        """

        if fruit in self._aggregators_routing_table and client_id in self._aggregators_routing_table[fruit]:
            return

        key = f"{client_id}:{fruit}".encode("utf-8")
        digest = hashlib.md5(key).hexdigest()
        hash_int = int(digest, 16)
        aggregator_id_sink = hash_int % AGGREGATION_AMOUNT

        self._save_aggregator_routing(client_id, fruit, aggregator_id_sink)

    def _save_aggregator_routing(self, client_id, fruit, aggregator_id):
        """
        Update the routing table with the information of a fruit routing. 
        """

        if fruit in self._aggregators_routing_table and client_id in self._aggregators_routing_table[fruit]:
            return

        if fruit not in self._aggregators_routing_table:
            self._aggregators_routing_table[fruit] = {}
        if client_id not in self._aggregators_routing_table[fruit]:
            self._aggregators_routing_table[fruit][client_id] = aggregator_id

    def _process_eof(self, client_id):
        self._publish_eof(client_id)
    
    def _publish_eof(self, client_id):
        """
        Publish an EOF message to the sum control exchange to notify that all records 
        of a client were processed and the sum result can be sent to the aggregators.
        """

        logging.info(f"Publishing EOF message")
        self._sender_working_queue.put((self.sum_control_exchange, message_protocol.internal.serialize([
            message_protocol.internal.MsgType.END_OF_RECORDS_NOTIF, client_id]
        )))

    def _process_eof_notif(self, client_id):
        """
        Send the sum result to the aggregators and broadcast an EOF message to the data 
        output exchanges to notify that the sum result was sent and no more messages of 
        the client will be sent.
        """
        
        logging.info(f"Process EOF notification")
        self._send_sum_result(client_id)
        logging.info(f"Broadcasting EOF message")
        for data_output_exchange in self.data_output_exchanges:
            self._sender_working_queue.put((data_output_exchange, message_protocol.internal.serialize(
                [message_protocol.internal.MsgType.END_OF_RECORDS, client_id]
            )))

        if client_id in self._amount_by_fruit_per_client:
            del self._amount_by_fruit_per_client[client_id]

    def _send_sum_result(self, client_id):
        """
        Send the sum result to the aggregator assigned to each fruit. The message will 
        be sent to the data output exchange of the aggregator. 
        """

        logging.info(f"Sending sum results to aggregators")
        if client_id not in self._amount_by_fruit_per_client:
            return
        fruits_final_sum = self._amount_by_fruit_per_client[client_id]
        for fruit_item in fruits_final_sum.values():
            sink_aggregator_id = self._aggregators_routing_table[fruit_item.fruit][client_id]
            exchange = self.data_output_exchanges[sink_aggregator_id]
            self._sender_working_queue.put((exchange, message_protocol.internal.serialize(
                [message_protocol.internal.MsgType.FRUIT_RECORD, client_id, fruit_item.fruit, fruit_item.amount]
            )))

    def _process_data_message(self, message, ack, nack):
        try:
            fields = message_protocol.internal.deserialize(message)
            msg_type = fields[0]
            msg_fields = fields[1:]
            with self._lock_shared_state:
                if msg_type == message_protocol.internal.MsgType.FRUIT_RECORD:
                    self._process_data(*msg_fields)
                elif msg_type == message_protocol.internal.MsgType.END_OF_RECORDS:
                    self._process_eof(*msg_fields)
                elif msg_type == message_protocol.internal.MsgType.END_OF_RECORDS_NOTIF:
                    self._process_eof_notif(*msg_fields)
                else:
                    logging.error(f"Unknown message type: {msg_type}")
            ack()
        except Exception as e:
            if self._running:
                logging.error(f"Unexpected error: {e}")
                nack()
                self._stop_consuming_messages()

    def _sender_loop(self):
        """
        Loop for sending messages asynchronously to the exchanges. Messages to be sent 
        will be received from the sender working queue.
        """

        while self._running or not self._sender_working_queue.empty():
            task = self._sender_working_queue.get()
            if task is None: # EXIT
                self._sender_working_queue.task_done()
                break
            exchange, message = task
            try:
                exchange.send(message)
            except middleware.MessageMiddlewareDisconnectedError as e:
                if self._running:
                    logging.error(f"Connection with RabbitMQ server lost: {e}")
            except middleware.MessageMiddlewareMessageError as e:
                if self._running:
                    logging.error(f"Error processing message: {e}")
            finally:
                self._sender_working_queue.task_done()

    def start(self):
        sender_thread = threading.Thread(target=self._sender_loop)
        sender_thread.start()

        sum_control_consumer_thread = threading.Thread(target=self.sum_control_exchange.start_consuming, 
                                                          args=(self._process_data_message,))
        sum_control_consumer_thread.start()

        self.input_queue.start_consuming(self._process_data_message)

        sum_control_consumer_thread.join()

        exit_code = 0
        if self._running:
            self._running = False
            exit_code = 1

        sender_thread.join()

        try:
            self.input_queue.close()
            self.sum_control_exchange.close()
            for data_output_exchange in self.data_output_exchanges:
                data_output_exchange.close()
        except middleware.MessageMiddlewareCloseError as e:
            logging.error(f"Error closing RabbitMQ connections: {e}")

        return exit_code

def main():
    logging.basicConfig(level=logging.INFO)
    sum_filter = SumFilter()
    return sum_filter.start()


if __name__ == "__main__":
    main()
