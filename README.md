# LoadBot — Advanced Load Testing Tool

Professional load testing for authorized testing of personal projects. Includes detailed analytics, response time percentiles, rate limiting, ramp-up patterns, and configuration file support.

## Installation

```bash
python -m pip install -r requirements.txt
```

## Basic Usage

### Simple GET test (10 requests):

```bash
python loadbot.py -t http://localhost:8000 -i 10
```

### POST with JSON payload:

```bash
python loadbot.py -t http://localhost:8000/api -m POST -d '{"key":"value"}' -H 'Content-Type: application/json' -i 50 -c 10
```

### Stress test with large payloads:

```bash
python loadbot.py -t http://localhost:8000/api -m POST --payload-preset large --payload-size 500000 -i 100 -c 5 -o results.csv
```

## Features

### 1. Response Time Analytics
- **Percentiles**: P50, P95, P99 latency breakdowns
- **Min/Max/Mean** response times
- **Standard deviation** for variance analysis
- Displayed in real-time progress and final summary

### 2. Advanced Statistics Summary
- Total requests and success rate %
- Throughput (requests/sec)
- Data transfer (bytes sent/received)
- Detailed status code distribution
- Error breakdown

### 3. Rate Limiting (RPS)
```bash
python loadbot.py -t http://localhost:8000 -i 1000 --rate 100
```
Limit to 100 requests/second for realistic testing.

### 4. Configuration Files
Load entire test configs from YAML/JSON to avoid long CLI commands.

**config.yaml example:**
```yaml
target: http://localhost:8000/api
instances: 5000
concurrency: 500
timeout: 30
method: POST
payload_preset: json
payload_size: 10000
rate: 100
ramp_duration: 30
log: results.csv
headers:
  - Content-Type: application/json
  - User-Agent: LoadBot/1.0
```

Run with config:
```bash
python loadbot.py -C config.yaml
```

### 5. Ramp-Up/Ramp-Down Pattern
Gradually increase load over time for realistic testing:
```bash
python loadbot.py -t http://localhost:8000 -i 10000 -c 1000 --ramp-duration 60
```

### 6. Request Distribution (Multiple Endpoints)
Round-robin requests across multiple endpoints:
```bash
python loadbot.py -i 1000 -c 100 --endpoints http://localhost:8000/api/v1 http://localhost:8000/api/v2 http://localhost:8000/api/v3
```

### 7. Real-Time Terminal Output
Each request logged with method, endpoint, status, response time, and bytes sent/received.
Live P50/P95 latency displayed in progress.

### 8. Connection Management
**Reuse connections (default - faster):**
```bash
python loadbot.py -t http://localhost:8000 -i 1000
```

**New connection per request (stress test):**
```bash
python loadbot.py -t http://localhost:8000 -i 1000 --no-reuse-conn
```

## Command Reference

| Flag | Short | Type | Description |
|------|-------|------|-------------|
| `--target` | `-t` | URL | Target URL (required unless config provided) |
| `--config` | `-C` | file | Load config from YAML/JSON |
| `--instances` | `-i` | int | Number of requests (1-100000, default 1) |
| `--concurrency` | `-c` | int | Max concurrent requests (1-10000, default 100) |
| `--timeout` | `-T` | float | Per-request timeout in seconds (default 10) |
| `--method` | `-m` | GET\|POST | HTTP method (default GET) |
| `--data` | `-d` | string | POST data or @filename |
| `--payload-preset` | | json\|xml\|binary\|large | Aggressive payload generator |
| `--payload-size` | | int | Payload size in bytes (default 1000) |
| `--header` | `-H` | string | Custom header (can repeat) |
| `--rate` | | float | Rate limit (requests/sec) |
| `--ramp-duration` | | float | Ramp-up duration in seconds |
| `--endpoints` | | URLs | Multiple endpoints to distribute |
| `--log` | `-o` | file | CSV log file path |
| `--no-reuse-conn` | | flag | Force new connection per request |
| `--confirm` | | flag | Skip safety prompt for non-local targets |

## Payload Presets

Generate aggressive payloads for stress testing:

- `json`: JSON string with padding
- `xml`: XML data with padding
- `binary`: Binary data (\x00\x01 repeated)
- `large`: Large ASCII payload

Customize size with `--payload-size BYTES`.

## Output Files

### CSV Log Format
```
timestamp,idx,endpoint,status,elapsed_seconds,bytes_sent,bytes_recv
1714634400,1,http://localhost:8000,200,0.045200,1000,5234
1714634401,2,http://localhost:8000,200,0.041100,1000,5234
...
```

### Summary Report
Displayed in terminal after test completion with:
- Success rate & throughput
- Response time statistics (min/max/mean/p50/p95/p99/stdev)
- Total data transferred
- Status code breakdown
- Error summary

## Examples

### Test 1: Quick health check
```bash
python loadbot.py -t http://localhost:8000 -i 5 --confirm
```

### Test 2: 5K concurrent stress with 30s ramp-up
```bash
python loadbot.py -t http://localhost:8000 -i 5000 -c 1000 --ramp-duration 30 -o stress_test.csv --confirm
```

### Test 3: Rate-limited load test (100 req/sec)
```bash
python loadbot.py -t http://localhost:8000 -i 10000 --rate 100 -o rate_limited.csv --confirm
```

### Test 4: API POST test with JSON and custom headers
```bash
python loadbot.py -t http://localhost:8000/api/data -m POST -d '{"user":"test"}' -H 'Authorization: Bearer token' -H 'Content-Type: application/json' -i 500 -c 50 -o api_test.csv --confirm
```

### Test 5: Multi-endpoint distribution
```bash
python loadbot.py -i 1000 -c 200 --endpoints http://server1:8000 http://server2:8000 http://server3:8000 -o distributed.csv --confirm
```

## Safety & Authorization

- **Requires explicit confirmation** before testing non-localhost targets (use `--confirm` flag or type `YES` at prompt)
- **Only test systems you own or are explicitly authorized to test**
- Respect rate limiting and use realistic concurrency
- Test on staging/personal systems first

## Files

- `loadbot.py` — Main script
- `requirements.txt` — Dependencies (aiohttp, pyyaml, numpy)
- `README.md` — This documentation

## Disclaimer

This software is provided "as-is", without any express or implied warranty. The author and contributors are not liable for any direct, indirect, incidental, special, exemplary, or consequential damages arising from the use of this software. You are solely responsible for ensuring you have explicit permission to test the target systems. Do not use this tool for unauthorized or malicious activity.
