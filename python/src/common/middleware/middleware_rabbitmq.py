import pika
import random
import string
from .middleware import *

class MessageMiddlewareQueueRabbitMQ(MessageMiddlewareQueue):

    def __init__(self, host, queue_name):
        self._connection = pika.BlockingConnection(pika.ConnectionParameters(host=host))
        self._channel = self._connection.channel()
        self._consuming = False
        self._queue_name = queue_name
        
        self._channel.queue_declare(queue=queue_name)
        self._channel.basic_qos(prefetch_count=1)

    def start_consuming(self, on_message_callback):
        def callback(ch, method, properties, body):
            message = body
            def ack(): ch.basic_ack(delivery_tag=method.delivery_tag)
            def nack(): ch.basic_nack(delivery_tag=method.delivery_tag)
            on_message_callback(message, ack, nack)

        self._channel.basic_consume(queue=self._queue_name, on_message_callback=callback)
        self._consuming = True
        try: 
            self._channel.start_consuming()
        except pika.exceptions.AMQPConnectionError as e:
            raise MessageMiddlewareDisconnectedError(str(e))
        except Exception as e:
            raise MessageMiddlewareMessageError(str(e))
        finally:
            self._consuming = False

    def stop_consuming(self):
        try: 
            if self._consuming and self._channel.is_open:
                self._channel.stop_consuming()
                self._consuming = False
        except pika.exceptions.AMQPConnectionError as e:
            raise MessageMiddlewareDisconnectedError(str(e))

    def send(self, message):
        try: 
            self._channel.basic_publish(exchange='', routing_key=self._queue_name, body=message)
        except pika.exceptions.AMQPConnectionError as e:
            raise MessageMiddlewareDisconnectedError(str(e))
        except Exception as e:
            raise MessageMiddlewareMessageError(str(e))

    def close(self):
        try: 
            if self._consuming and self._channel.is_open:
                self._channel.stop_consuming()
                self._consuming = False
            if self._channel.is_open:
                self._channel.close()
            if self._connection.is_open:
                self._connection.close()
        except Exception as e:
            raise MessageMiddlewareCloseError(str(e))


class MessageMiddlewareExchangeRabbitMQ(MessageMiddlewareExchange):
    
    def __init__(self, host, exchange_name, routing_keys):
        self._consume_connection = pika.BlockingConnection(pika.ConnectionParameters(host=host))
        self._consume_channel = self._consume_connection.channel()
        self._produce_connection = pika.BlockingConnection(pika.ConnectionParameters(host=host))
        self._produce_channel = self._produce_connection.channel()
        self._consuming = False
        self._exchange_name = exchange_name
        self._routing_keys = routing_keys
        
        self._consume_channel.exchange_declare(exchange=exchange_name, exchange_type='topic')
        self._produce_channel.exchange_declare(exchange=exchange_name, exchange_type='topic')
        self._consume_channel.basic_qos(prefetch_count=1)

    def start_consuming(self, on_message_callback):
        def callback(ch, method, properties, body):
            message = body
            def ack(): ch.basic_ack(delivery_tag=method.delivery_tag)
            def nack(): ch.basic_nack(delivery_tag=method.delivery_tag)
            on_message_callback(message, ack, nack)

        result = self._consume_channel.queue_declare(queue='', exclusive=True)
        queue_name = result.method.queue

        for rk in self._routing_keys:
            self._consume_channel.queue_bind(exchange=self._exchange_name, queue=queue_name, routing_key=rk)
        
        self._consume_channel.basic_consume(queue=queue_name, on_message_callback=callback)
        self._consuming = True
        try: 
            self._consume_channel.start_consuming()
        except pika.exceptions.AMQPConnectionError as e:
            raise MessageMiddlewareDisconnectedError(str(e))
        except Exception as e:
            raise MessageMiddlewareMessageError(str(e))
        finally:
            self._consuming = False

    def stop_consuming(self):
        try: 
            if self._consuming and self._consume_channel.is_open:
                self._consume_channel.stop_consuming()
                self._consuming = False
        except pika.exceptions.AMQPConnectionError as e:
            raise MessageMiddlewareDisconnectedError(str(e))

    def send(self, message):
        try: 
            for rk in self._routing_keys:
                self._produce_channel.basic_publish(exchange=self._exchange_name, routing_key=rk, body=message)
        except pika.exceptions.AMQPConnectionError as e:
            raise MessageMiddlewareDisconnectedError(str(e))
        except Exception as e:
            raise MessageMiddlewareMessageError(str(e))

    def close(self):
        try: 
            self._consume_channel.stop_consuming()
            if self._consume_channel.is_open:
                self._consume_channel.close()
            if self._produce_channel.is_open:
                self._produce_channel.close()
            if self._consume_connection.is_open:
                self._consume_connection.close()
            if self._produce_connection.is_open:
                self._produce_connection.close()
        except Exception as e:
            raise MessageMiddlewareCloseError(str(e))
