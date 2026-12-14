import heapq
import random
from fastapi import FastAPI, HTTPException
from collections import deque
from pydantic import BaseModel, Field
import time
import threading

class JobCreate(BaseModel):
    task: str
    payload: dict = {}
    delayed_seconds: float = Field(default=0, ge=0)
    max_retries: int = Field(default=3, ge=0)


app = FastAPI()
jobs = {}
q = deque()
counter = 0
lock = threading.Lock()
delayed_heap = []
dlq = []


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

def worker_loop():
    while True:
        job_id = None
        with lock:
            while delayed_heap and time.time() >= delayed_heap[0][0]:
                ready, _id = heapq.heappop(delayed_heap)
                jobs[_id]['status'] = 'pending'
                q.append(_id)
            if q:
                job_id = q.popleft()

        if job_id is None:
            time.sleep(0.5)
            continue

        with lock:
            jobs[job_id]['status'] = 'running'
            task_name = jobs[job_id]['task']
            payload = jobs[job_id]['payload']

        try:
            result = TASKS[task_name](payload)
            with lock:
                jobs[job_id]['status'] = 'completed'
                jobs[job_id]['result'] = result
                jobs[job_id]['error'] = None
        except Exception as exc:
            with lock:
                jobs[job_id]['attempts'] += 1
                attempts = jobs[job_id]['attempts']
                jobs[job_id]['error'] = str(exc)
                max_retries = jobs[job_id]['max_retries']

                if attempts <= max_retries:
                    backoff = 2 ** attempts
                    jobs[job_id]['status'] = 'retrying'
                    heapq.heappush(delayed_heap, (time.time() + backoff, job_id))
                else:
                    jobs[job_id]['status'] = 'dead'
                    dlq.append(job_id)


threading.Thread(target=worker_loop, daemon=True).start()

@app.get('/jobs/dlq')
def get_dlq():
    with lock:
        return {'count': len(dlq), 'jobs': [jobs[jid] for jid in dlq]}


@app.get('/jobs/{job_id}')
def get_job(job_id: int):
    if job_id not in jobs:
        raise HTTPException(404, 'Job not found')
    return jobs[job_id]

@app.post('/jobs/{job_id}/retry')
def replay_dead_job(job_id: int):
    with lock:
        if job_id not in jobs:
            raise HTTPException(404, 'Job not found')
        if jobs[job_id]['status'] != 'dead':
            raise HTTPException(400, f'Job is "{jobs[job_id]['status']}", not "dead"')

        dlq.remove(job_id)
        jobs[job_id]['status'] = 'pending'
        jobs[job_id]['attempts'] = 0
        jobs[job_id]['error'] = None
        q.append(job_id)

    return {'job_id': job_id, 'status': 'pending'}



@app.post('/jobs', status_code=201)
def create_job(job: JobCreate):
    global counter
    if job.task not in TASKS:
        raise HTTPException(400, f"Unknown Task: {job.task}")

    with lock:
        status = 'pending'
        counter += 1
        job_id = counter
        if job.delayed_seconds > 0:
            heapq.heappush(delayed_heap, (time.time() + job.delayed_seconds, job_id))
            status = 'scheduled'

        jobs[job_id] = {
            'job_id': job_id,
            'task': job.task,
            'payload': job.payload,
            'delayed_seconds': job.delayed_seconds,
            'attempts': 0,
            'max_retries': job.max_retries,
            'status': status,
            'result': None,
            'error': None,
        }

        if status == 'pending':
            q.append(job_id)

    return {'job_id': job_id, 'status': status}
