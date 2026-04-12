import os
import logging

from common import middleware, message_protocol, fruit_item

MOM_HOST = os.environ["MOM_HOST"]
INPUT_QUEUE = os.environ["INPUT_QUEUE"]
OUTPUT_QUEUE = os.environ["OUTPUT_QUEUE"]
SUM_AMOUNT = int(os.environ["SUM_AMOUNT"])
SUM_PREFIX = os.environ["SUM_PREFIX"]
AGGREGATION_AMOUNT = int(os.environ["AGGREGATION_AMOUNT"])
AGGREGATION_PREFIX = os.environ["AGGREGATION_PREFIX"]
TOP_SIZE = int(os.environ["TOP_SIZE"])


class JoinFilter:
    def __init__(self):
        self.input_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, INPUT_QUEUE
        )
        self.output_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, OUTPUT_QUEUE
        )

        self._partial_tops_per_client = {}

    def _process_data(self, client_fruit_top):
        """
        Process a fruit top message received from the sum nodes. It will update the partial 
        tops of the client and, if partial tops were received from all aggregation nodes, 
        it will calculate the final top and send it to the output queue.
        """
        
        logging.info(f"Process data message")

        client_id = client_fruit_top[0]
        fruit_top = client_fruit_top[1:]

        if client_id not in self._partial_tops_per_client:
            self._partial_tops_per_client[client_id] = []
        self._partial_tops_per_client[client_id].append(fruit_top)
        if len(self._partial_tops_per_client[client_id]) < AGGREGATION_AMOUNT:
            logging.info(f"Waiting for more partial fruit top messages from client {client_id}")
            return

        final_fruit_top = self._calculate_final_top(self._partial_tops_per_client[client_id])
        self.output_queue.send(message_protocol.internal.serialize([client_id] + final_fruit_top))

    def _calculate_final_top(self, partial_tops):
        """
        Calculate the final top of fruits for a client based on the partial tops received from 
        all aggregation nodes.
        """
        
        fruit_amounts = {}
        for partial_top in partial_tops:
            for fruit, amount in partial_top:
                if fruit not in fruit_amounts:
                    fruit_amounts[fruit] = 0
                fruit_amounts[fruit] += amount
        sorted_fruits = sorted(fruit_amounts.items(), key=lambda item: item[1], reverse=True)
        return sorted_fruits[:TOP_SIZE]

    def process_message(self, message, ack, nack):
        logging.info("Received top")
        fields = message_protocol.internal.deserialize(message)
        msg_type = fields[0]
        msg_fields = fields[1:]
        if msg_type == message_protocol.internal.MsgType.FRUIT_TOP:
            self._process_data(msg_fields)
        else:
            logging.error(f"Unknown message type: {msg_type}")
        ack()

    def start(self):
        self.input_queue.start_consuming(self.process_message)


def main():
    logging.basicConfig(level=logging.INFO)
    join_filter = JoinFilter()
    join_filter.start()
    return 0


if __name__ == "__main__":
    main()
