import json

class MsgType:
    FRUIT_RECORD = 1
    FRUIT_ROUTING_NOTIF = 2
    END_OF_RECORDS = 3
    END_OF_RECORDS_NOTIF = 4
    FRUIT_TOP = 5


def serialize(message):
    return json.dumps(message).encode("utf-8")


def deserialize(message):
    return json.loads(message.decode("utf-8"))
