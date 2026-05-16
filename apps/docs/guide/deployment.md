# Deployment

Deploy EventFlow to production.

## Architecture

```
┌──────────────────┐     ┌──────────────────┐     ┌──────────────────┐
│   API Server     │     │   Worker Daemon  │     │ Scheduler Daemon │
│ (@eventflow/     │     │ (@eventflow/     │     │ (@eventflow/     │
│  client)         │     │  worker)         │     │  scheduler)      │
└────────┬─────────┘     └────────┬─────────┘     └────────┬─────────┘
         │                        │                        │
         └────────────────────────┴────────────────────────┘
                                  │
                                  ▼
                    ┌──────────────────────────┐
                    │   PostgreSQL Cluster     │
                    │   (Primary + Replicas)   │
                    └──────────────────────────┘
```

## Environment Variables

```env
# Database
DATABASE_URL=postgresql://user:pass@host:5432/eventflow
DATABASE_POOL_SIZE=20

# Worker
WORKER_CONCURRENCY=10
WORKER_POLL_INTERVAL=1s
WORKER_LOCK_TIMEOUT=30s
WORKER_ENABLE_NOTIFY=true

# Scheduler
SCHEDULER_ENABLED=true
SCHEDULER_POLL_INTERVAL=10s

# Logging
LOG_LEVEL=info
LOG_FORMAT=json

# Observability
OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4318
METRICS_PORT=9090
```

## Docker Setup

### API Server

```dockerfile
# Dockerfile.api
FROM node:20-alpine
WORKDIR /app
COPY package*.json ./
RUN npm ci --production
COPY . .
EXPOSE 3000
CMD ["node", "dist/api.js"]
```

### Worker

```dockerfile
# Dockerfile.worker
FROM node:20-alpine
WORKDIR /app
COPY package*.json ./
RUN npm ci --production
COPY . .
CMD ["node", "dist/worker.js"]
```

### Docker Compose

```yaml
version: '3.8'
services:
  postgres:
    image: postgres:16
    environment:
      POSTGRES_DB: eventflow
      POSTGRES_USER: eventflow
      POSTGRES_PASSWORD: ${DB_PASSWORD}
    volumes:
      - pgdata:/var/lib/postgresql/data
    ports:
      - "5432:5432"
  
  api:
    build:
      context: .
      dockerfile: Dockerfile.api
    environment:
      DATABASE_URL: postgresql://eventflow:${DB_PASSWORD}@postgres:5432/eventflow
    ports:
      - "3000:3000"
    depends_on:
      - postgres
  
  worker:
    build:
      context: .
      dockerfile: Dockerfile.worker
    environment:
      DATABASE_URL: postgresql://eventflow:${DB_PASSWORD}@postgres:5432/eventflow
      WORKER_CONCURRENCY: 10
    depends_on:
      - postgres
    deploy:
      replicas: 3
  
  scheduler:
    build:
      context: .
      dockerfile: Dockerfile.worker
    command: ["node", "dist/scheduler.js"]
    environment:
      DATABASE_URL: postgresql://eventflow:${DB_PASSWORD}@postgres:5432/eventflow
    depends_on:
      - postgres

volumes:
  pgdata:
```

## Kubernetes Deployment

```yaml
# deployment.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: eventflow-worker
spec:
  replicas: 5
  selector:
    matchLabels:
      app: eventflow-worker
  template:
    metadata:
      labels:
        app: eventflow-worker
    spec:
      containers:
      - name: worker
        image: myregistry/eventflow-worker:latest
        env:
        - name: DATABASE_URL
          valueFrom:
            secretKeyRef:
              name: eventflow-secrets
              key: database-url
        - name: WORKER_CONCURRENCY
          value: "10"
        resources:
          requests:
            memory: "256Mi"
            cpu: "250m"
          limits:
            memory: "512Mi"
            cpu: "500m"
```

## Database Setup

### Connection Pooling

```ts
import { createDatabase } from '@eventflow/postgres'

const db = createDatabase({
  connectionString: process.env.DATABASE_URL,
  max: 20,  // Connection pool size
})
```

### Read Replicas

```ts
// Write to primary
const primary = createDatabase({ connectionString: PRIMARY_URL })

// Read from replica
const replica = createDatabase({ connectionString: REPLICA_URL })

const storeWrite = createPostgresStore(primary)
const storeRead = createPostgresStore(replica)
```

### Migrations

Run migrations on deploy:

```bash
npm run migrate
```

Or in code:

```ts
import { runMigrations } from '@eventflow/postgres'
await runMigrations(db)
```

## Scaling

### Horizontal Scaling

Run multiple workers:

```bash
# Worker 1
WORKER_ID=worker-1 node dist/worker.js

# Worker 2
WORKER_ID=worker-2 node dist/worker.js

# Worker 3
WORKER_ID=worker-3 node dist/worker.js
```

Workers coordinate via PostgreSQL locks — no additional coordination needed.

### Vertical Scaling

Increase concurrency per worker:

```env
WORKER_CONCURRENCY=20
```

## Monitoring

### Health Checks

```ts
app.get('/health', async (req, res) => {
  try {
    await db.selectFrom('workflows').select('id').limit(1).execute()
    res.status(200).json({ status: 'healthy' })
  } catch (error) {
    res.status(500).json({ status: 'unhealthy', error: error.message })
  }
})
```

### Metrics Endpoint

```ts
import { register } from 'prom-client'

app.get('/metrics', async (req, res) => {
  res.set('Content-Type', register.contentType)
  res.end(await register.metrics())
})
```

## Production Checklist

- [ ] Run database migrations
- [ ] Set `LOG_FORMAT=json` for structured logging
- [ ] Enable LISTEN/NOTIFY for low latency
- [ ] Configure connection pooling
- [ ] Set up read replicas for queries
- [ ] Deploy multiple workers for HA
- [ ] Deploy single scheduler (or with leader election)
- [ ] Monitor metrics (Prometheus/Grafana)
- [ ] Set up alerts for errors and lag
- [ ] Configure backups (PostgreSQL)
- [ ] Test graceful shutdown

## Best Practices

1. **Run multiple workers** — For high availability
2. **Use connection pooling** — Avoid connection exhaustion
3. **Monitor projection lag** — Ensure projections stay current
4. **Set up alerts** — For errors, timeouts, dead letters
5. **Test graceful shutdown** — Ensure clean restarts
6. **Use read replicas** — Offload queries from primary
7. **Backup PostgreSQL** — Regular snapshots

## Next Steps

- [Observability](/guide/observability) — Monitor production workflows
- [API Reference](/api/core) — Full API documentation
