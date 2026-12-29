# Notes

Team: Anastassiya Yelefteriadi, Aisana Olzhabayeva

**How to run my image:**

Clone the repository and open its main branch. Use the following commands to pull the published image and start three nodes:

```bash
IMAGE=ghcr.io/naskeriya/cdc-lab2:$(git rev-parse HEAD)
docker pull "$IMAGE"
docker network create lab2-net

docker run -d --name node-a --network lab2-net -p 8001:8000 -e NODE_ID=node-a -e PEERS=node-b:8000,node-c:8000 "$IMAGE"

docker run -d --name node-b --network lab2-net -p 8002:8000 -e NODE_ID=node-b -e PEERS=node-a:8000,node-c:8000 "$IMAGE"

docker run -d --name node-c --network lab2-net -p 8003:8000 -e NODE_ID=node-c -e PEERS=node-a:8000,node-b:8000 "$IMAGE"
```

**One design decision and why:**

I used a separate message queue and background thread for each peer. This allows a node to respond immediately, even when another node is unavailable. Failed messages are retried, and duplicate messages are ignored. FIFO queues also help preserve message order during snapshots.

**One bug I had, how I found it, and a link to the commit that fixed it:**

During Part 4, I accidentally removed the `pending` dictionary. The Chaos test failed because the server closed the connection without a response. I checked the error and reviewed my code. I restored `pending = {}` and ran the tests again. After implementing Part 6, all 14 local tests passed.

Fix: [Part 5 commit](https://github.com/naskeriya/cdc-lab2/commit/a8c03d8)