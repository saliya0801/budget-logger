# Deployment checklist

This is a single-process service. Do not deploy until you have chosen a license and reviewed the costs.

1. Build using the root Dockerfile. The service uses the platform-injected PORT when provided.
2. Attach a persistent volume at /data before running with real data. DATA_DIR must point to that mounted directory. Use one replica.
3. Set a unique random BUDGET_TOKEN as a secret service variable. Never commit it. The container defaults to BIND=0.0.0.0 and COOKIE_SECURE=1. Use a TLS-terminating proxy; check that cookies carry Secure in HTTPS.
4. Configure /healthz as an HTTP process health check. It is deliberately not a disk durability guarantee.
5. With synthetic data, verify login, rejected unauthorized access, sample readback, and persistence after a service restart. Verify the mounted path and permissions before real use.
6. Keep the volume private; export and back up your data separately. Never add data, configuration, evidence logs, tokens, or test receipts to the repository.

Railway docs:
- https://docs.railway.com/builds/dockerfiles
- https://docs.railway.com/volumes
- https://docs.railway.com/deployments/healthchecks

For local-only trial, run the Python file without a token using its default loopback bind. Do not use a public domain with that local mode.
