# Notes

Team: Yerkebay Sulushash

**How to run my image:**

After GitHub Actions publishes the image, open the project folder at the same commit and run:

```bash
export IMAGE="ghcr.io/erkeba1s/cdc-lab2:$(git rev-parse HEAD)"
docker pull "$IMAGE"
docker compose up -d
curl http://localhost:8001/health
```

Docker Compose starts three nodes on ports 8001, 8002 and 8003. The last command checks node-a. To stop all three nodes, run `docker compose down`.

**One design decision and why:**

I used a separate queue and a background thread for each peer. For example, if node-a cannot reach node-c, it can still send messages to node-b. The thread for node-c keeps retrying the same message before sending the next one. This also keeps transfers and snapshot markers in the correct order.

**One bug I had, how I found it, and a link to the commit that fixed it:**

When I first ran `./test.sh`, the build stopped before the tests started. Docker reported `the Dockerfile cannot be empty`. I had created the file with `touch Dockerfile` but left it empty. I added a Python 3.12 base image, copied the project into `/app` and set the start command to run `node.py`. After that, Docker built the image and the tests started.

[Fix in commit 129e9a0](https://github.com/Erkeba1s/cdc-lab2/commit/129e9a0baf03615e292cb911841e864ad63cb4f7)
