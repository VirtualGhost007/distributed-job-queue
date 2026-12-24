import random
import time

def send_email(payload):
    time.sleep(3)
    return {'sent_to': payload.get('to', '@example')}

def resize_image(payload):
    time.sleep(2)
    return {"width": payload.get("width", 800), "status": "resized"}

def unreliable_task(payload: dict):
    if random.random() < 0.75:
        raise RuntimeError('Upstream connection timeout')
    return {'status': 'succeeded after retry'}


TASKS = {
    'send_email': send_email,
    'resize_image': resize_image,
    'unreliable_task': unreliable_task
}