import redis
import json

# Connect to Redis (adjust host/port if using Docker or a remote server)
r = redis.Redis(host='127.0.0.1', port=6379, decode_responses=True)
stream_name = 'top50:stream'
last_id = '$'  # Start reading from the end of the stream

print(f"Listening for new entries on {stream_name}...")

while True:
    # Block for up to 1000ms waiting for a new entry
    streams = r.xread({stream_name: last_id}, block=1000)

    for stream, messages in streams:
        for message_id, message_data in messages:
            last_id = message_id

            # Extract fields written by the Rust app
            ts = message_data.get('ts', 'N/A')
            prev_date = message_data.get('prev_date', 'N/A')

            # Parse the JSON string back into a Python list of dictionaries
            rows = json.loads(message_data.get('data', '[]'))

            print(
                f"\n[{message_id}] Market Time: {ts} | Prev Date: {prev_date} | Total Tracked: {len(rows)}")

            # Print just the top 3 to keep the console output clean
            for row in rows[:3]:
                print(
                    f"  #{row['rank']} {row['sym']:<5} | Close: {row['close']:<7} | Day Vol: {row['day_volume']}")
