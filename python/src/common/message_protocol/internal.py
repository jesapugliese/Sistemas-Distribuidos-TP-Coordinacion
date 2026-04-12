import json

class MsgType:
    FRUIT_RECORD = 1
    END_OF_RECORDS = 2
    END_OF_RECORDS_NOTIF = 3
    FRUIT_TOP = 4


def serialize(message):
    return json.dumps(message).encode("utf-8")


def deserialize(message):
    return json.loads(message.decode("utf-8"))
