

Kill port

pid=$(lsof -t -iTCP:8089 -sTCP:LISTEN 2>/dev/null || true) && [ -n "$pid" ] && kill "$pid" && sleep 1 && kill -0 "$pid" 2>/dev/null && kill -9 "$pid"
 

 Run test
 python3 -m locust -f locustfile.py


 Usr ID
 215927
 215444
 215429