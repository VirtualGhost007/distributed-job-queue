import heapq
import random
from fastapi import FastAPI, HTTPException, Depends
from collections import deque
import time
import threading
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.database import Base, SessionLocal, engine, get_db
from app.models import Job
from app.schemas import JobCreate, JobResponse

Base.metadata.create_all(bind=engine)

app = FastAPI(title='Distributed Job Queue')
q = deque()
lock = threading.Lock()
delayed_heap = []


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
        due_ids = []
        with lock:
            while delayed_heap and time.time() >= delayed_heap[0][0]:
                ready, _id = heapq.heappop(delayed_heap)
                due_ids.append(_id)
                q.append(_id)
            if q:
                job_id = q.popleft()

        if due_ids:
            with SessionLocal() as db:
                for did in due_ids:
                    due_job = db.get(Job, did)
                    if due_job and due_job.status in ('scheduled', 'retrying'):
                        due_job.status = 'pending'
                db.commit()

        if job_id is None:
            time.sleep(0.5)
            continue

        with SessionLocal() as db:
            job = db.get(Job, job_id)
            if not job:
                continue
            job.status = 'running'
            task_name = job.task
            payload = job.payload
            db.commit()

        try:
            result = TASKS[task_name](payload)
            with SessionLocal() as db:
                if job:
                    job = db.get(Job, job_id)
                    job.status = 'completed'
                    job.result = result
                    job.error = None
                    db.commit()

        except Exception as exc:
            with SessionLocal() as db:
                job = db.get(Job, job_id)
                if job:
                    job.attempts += 1
                    job.error = str(exc)

                if job.attempts <= job.max_retries:
                    backoff = 2 ** job.attempts
                    job.status = 'retrying'
                    db.commit()
                    with lock:
                        heapq.heappush(delayed_heap, (time.time() + backoff, job_id))
                else:
                    job.status = 'dead'
                    db.commit()


threading.Thread(target=worker_loop, daemon=True).start()

@app.get('/jobs/dlq', response_model=list[JobResponse])
def get_dlq(db: Session = Depends(get_db)):
    return db.scalars(select(Job).where(Job.status == 'dead').order_by(Job.id)).all()


@app.get('/jobs/{job_id}', response_model=JobResponse)
def get_job(job_id: int, db: Session = Depends(get_db)):
    job = db.get(Job, job_id)
    if not job:
        raise HTTPException(404, 'Job not found')
    return job

@app.post('/jobs/{job_id}/retry', response_model=JobResponse)
def replay_dead_job(job_id: int, db: Session = Depends(get_db)):
    job = db.get(Job, job_id)
    if not job:
        raise HTTPException(404, 'Job not found')
    if job.status != 'dead':
        raise HTTPException(400, f'Job is "{job.status}", not "dead"')

    job.status = 'pending'
    job.attempts = 0
    job.error = None
    db.commit()
    db.refresh(job)

    with lock:
        q.append(job.id)

    return job


@app.post('/jobs', status_code=201, response_model=JobResponse)
def create_job(job: JobCreate, db: Session = Depends(get_db)):
    if job.task not in TASKS:
        raise HTTPException(400, f"Unknown Task: {job.task}")

    status = 'scheduled' if job.delayed_seconds > 0 else 'pending'

    db_job = Job(
        task=job.task,
        payload=job.payload,
        delayed_seconds=job.delayed_seconds,
        max_retries=job.max_retries,
        status=status
    )
    db.add(db_job)
    db.commit()
    db.refresh(db_job)

    with lock:
        if status == 'scheduled':
            heapq.heappush(delayed_heap, (time.time() + job.delayed_seconds, db_job.id))
        else:
            q.append(db_job.id)

    return db_job
