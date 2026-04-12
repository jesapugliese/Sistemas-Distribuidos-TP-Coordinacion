import os
import logging
import threading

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
        # Aca esta definiendo exchanges (topicos) por cada nodo de agregacion, y 
        # cada nodo de agregacion se suscribe a su propio exchange.
        # TODO: Cambiar.
        for i in range(AGGREGATION_AMOUNT):
            data_output_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
                MOM_HOST, AGGREGATION_PREFIX, [f"{AGGREGATION_PREFIX}_{i}"]
            )
            self.data_output_exchanges.append(data_output_exchange)

        self.amount_by_fruit_per_client = {}
        self._lock_amount_by_fruit_per_client = threading.Lock()

    def _process_data(self, client_id, fruit, amount):
        logging.info(f"Process data")
        if client_id not in self.amount_by_fruit_per_client:
            self.amount_by_fruit_per_client[client_id] = {}
        amount_by_fruit = self.amount_by_fruit_per_client[client_id]
        amount_by_fruit[fruit] = amount_by_fruit.get(
            fruit, fruit_item.FruitItem(fruit, 0)
        ) + fruit_item.FruitItem(fruit, int(amount))

    def _process_eof(self, client_id):
        self._publish_eof(client_id)
    
    def _publish_eof(self, client_id):
        logging.info(f"Publishing EOF message")
        self.sum_control_exchange.send(
            message_protocol.internal.serialize([
                message_protocol.internal.MsgType.END_OF_RECORDS_NOTIF, 
                client_id])
        )

    def _process_eof_notif(self, client_id):
        self._send_sum_result(client_id)
        logging.info(f"Broadcasting EOF message")
        for data_output_exchange in self.data_output_exchanges:
            data_output_exchange.send(message_protocol.internal.serialize([client_id]))

        if client_id in self.amount_by_fruit_per_client:
            del self.amount_by_fruit_per_client[client_id]

    def _send_sum_result(self, client_id):
        logging.info(f"Broadcasting data messages")
        if client_id not in self.amount_by_fruit_per_client:
            return
        fruits_final_sum = self.amount_by_fruit_per_client[client_id]
        for fruit_item in fruits_final_sum.values():
            for data_output_exchange in self.data_output_exchanges:
                data_output_exchange.send(
                    message_protocol.internal.serialize(
                        [client_id, fruit_item.fruit, fruit_item.amount]
                    )
                )

    def process_data_message(self, message, ack, nack):
        fields = message_protocol.internal.deserialize(message)
        msg_type = fields[0]
        message_fields = fields[1:]
        with self._lock_amount_by_fruit_per_client:
            if msg_type == message_protocol.internal.MsgType.FRUIT_RECORD:
                self._process_data(*message_fields)
            elif msg_type == message_protocol.internal.MsgType.END_OF_RECORDS:
                self._process_eof(*message_fields)
            elif msg_type == message_protocol.internal.MsgType.END_OF_RECORDS_NOTIF:
                self._process_eof_notif(*message_fields)
            else:
                logging.error(f"Unknown message type: {msg_type}")
        ack()

    def start(self):
        threading.Thread(target=self.sum_control_exchange.start_consuming, 
                                                          args=(self.process_data_message,)).start()
        self.input_queue.start_consuming(self.process_data_message)

def main():
    logging.basicConfig(level=logging.INFO)
    sum_filter = SumFilter()
    sum_filter.start()
    return 0


if __name__ == "__main__":
    main()
