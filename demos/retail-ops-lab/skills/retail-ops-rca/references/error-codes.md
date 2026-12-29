# Synthetic Retail POS Error Codes Reference

| Error Code | Meaning | Typical Metrics Signature | Recommended Verification |
| :--- | :--- | :--- | :--- |
| `POS_SYNC_TIMEOUT` | Terminal batch order sync exceeded 5,000 ms upstream timeout | `checkoutP99Ms > 1000`, `errorRatePct > 1.0%` | Check retry recovery log (`POS_RETRY_OK`); only request terminal restart if errors persist |
| `SETTLEMENT_LAG` | Delayed settlement confirmation from card gateway | Normal latency, delayed batch rows | Reconcile `posOrders` vs `settlements` in `run_sandbox_python`; report missing `orderId`s and cent diffs |
| `POS_HEALTHY` | Normal checkout heartbeat | `checkoutP99Ms < 300`, `errorRatePct < 0.2%` | No action required |
