# Only requests, with the time in seconds.
select(.type == "request")
| {id, service, duration_seconds: (.duration_ms / 1000)}
