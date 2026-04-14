# Sample Task Requests

Each JSON file in this directory is a ready-to-submit `POST /tasks` body.
Each sample file targets one video, while [scripts/submit_all_videos.sh](/Users/dhalijs1/playground/terminal-bench/perception-task/scripts/submit_all_videos.sh) combines all of them into one multi-video task.
Before using these samples, make sure the referenced video filenames exist under `/Users/dhalijs1/playground/terminal-bench/perception-task/videos`.

Example:

```bash
curl -X POST http://127.0.0.1:8080/tasks \
  -H 'Content-Type: application/json' \
  --data @samples/task-requests/car-detection.json
```

Available sample requests:

```bash
curl -X POST http://127.0.0.1:8080/tasks -H 'Content-Type: application/json' --data @samples/task-requests/car-detection.json
curl -X POST http://127.0.0.1:8080/tasks -H 'Content-Type: application/json' --data @samples/task-requests/classroom.json
curl -X POST http://127.0.0.1:8080/tasks -H 'Content-Type: application/json' --data @samples/task-requests/driver-action-recognition.json
curl -X POST http://127.0.0.1:8080/tasks -H 'Content-Type: application/json' --data @samples/task-requests/face-demographics-walking-and-pause.json
curl -X POST http://127.0.0.1:8080/tasks -H 'Content-Type: application/json' --data @samples/task-requests/face-demographics-walking.json
curl -X POST http://127.0.0.1:8080/tasks -H 'Content-Type: application/json' --data @samples/task-requests/head-pose-face-detection-female-and-male.json
curl -X POST http://127.0.0.1:8080/tasks -H 'Content-Type: application/json' --data @samples/task-requests/head-pose-face-detection-female.json
curl -X POST http://127.0.0.1:8080/tasks -H 'Content-Type: application/json' --data @samples/task-requests/head-pose-face-detection-male.json
curl -X POST http://127.0.0.1:8080/tasks -H 'Content-Type: application/json' --data @samples/task-requests/one-by-one-person-detection.json
curl -X POST http://127.0.0.1:8080/tasks -H 'Content-Type: application/json' --data @samples/task-requests/people-detection.json
curl -X POST http://127.0.0.1:8080/tasks -H 'Content-Type: application/json' --data @samples/task-requests/person-bicycle-car-detection.json
curl -X POST http://127.0.0.1:8080/tasks -H 'Content-Type: application/json' --data @samples/task-requests/store-aisle-detection.json
curl -X POST http://127.0.0.1:8080/tasks -H 'Content-Type: application/json' --data @samples/task-requests/worker-zone-detection.json
```
